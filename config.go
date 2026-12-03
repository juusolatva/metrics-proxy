package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"unicode"

	"go.yaml.in/yaml/v4"
)

// Config holds the proxy configuration
type Config struct {
	ProxyPort    int          `yaml:"proxy_port"`
	Server       ServerConfig `yaml:"server"`
	APIEndpoints []string     `yaml:"api_endpoints"`
	// ForwardUnmatched forwards paths outside APIEndpoints without metering
	// them instead of answering 404. Unset means true (forwardsUnmatched).
	ForwardUnmatched *bool `yaml:"forward_unmatched"`
	// ForwardManagement forwards requests that manage the upstream instead of
	// querying it (managementEndpoints) and protocol upgrades such as
	// WebSocket. Off by default: they are answered with 403 (refuseManagement).
	ForwardManagement bool `yaml:"forward_management"`
	// AllowedHosts lists further names clients may give in the Host header,
	// besides those allowedHost always accepts. "*.example" matches the
	// subdomains of example, "*" any host.
	AllowedHosts []string      `yaml:"allowed_hosts"`
	Metrics      MetricsConfig `yaml:"metrics"`
	Logging      LoggingConfig `yaml:"logging"`
}

// forwardsUnmatched reports whether paths outside APIEndpoints are forwarded.
func (c Config) forwardsUnmatched() bool {
	return c.ForwardUnmatched == nil || *c.ForwardUnmatched
}

type ServerConfig struct {
	Host string `yaml:"host"`
	Port int    `yaml:"port"`
}

type MetricsConfig struct {
	HistoryPoints int `yaml:"history_points"`
}

type LoggingConfig struct {
	Debug bool `yaml:"debug"`
}

// flagUsage prints the flags in the GNU style (--name). The flag package
// accepts both -name and --name, but its default help shows -name.
func flagUsage(fs *flag.FlagSet) {
	w := fs.Output()
	fmt.Fprintf(w, "Usage: %s [options]\n\nOptions:\n", filepath.Base(os.Args[0]))
	fs.VisitAll(func(f *flag.Flag) {
		arg, usage := flag.UnquoteUsage(f)
		if f.DefValue != "" {
			usage += fmt.Sprintf(" (default %q)", f.DefValue)
		}
		fmt.Fprintf(w, "  --%s %s\n    \t%s\n", f.Name, arg, usage)
	})
}

// options holds the command-line flags.
type options struct {
	configPath string
	csvPath    string
	version    bool
}

// parseFlags parses the command-line arguments (without the program name).
// Errors, and the usage for --help, are printed to output; --help returns
// flag.ErrHelp. Relative paths are resolved against the working directory.
func parseFlags(args []string, output io.Writer) (options, error) {
	var o options
	fs := flag.NewFlagSet("metrics_proxy", flag.ContinueOnError)
	fs.SetOutput(output)
	fs.Usage = func() { flagUsage(fs) }
	fs.StringVar(&o.configPath, "config", "config.yaml", "read the configuration from `file`")
	fs.StringVar(&o.csvPath, "csv", "", "append per-query statistics to this CSV `file`")
	fs.BoolVar(&o.version, "version", false, "print the version and exit")

	if err := fs.Parse(args); err != nil {
		return o, err
	}
	// Positional arguments are not used; reject them rather than silently
	// ignoring e.g. "metrics_proxy my.yaml".
	if fs.NArg() > 0 {
		err := fmt.Errorf("unexpected argument %q", fs.Arg(0))
		fmt.Fprintln(output, err)
		fs.Usage()
		return o, err
	}
	if o.configPath == "" {
		err := errors.New("--config: file path must not be empty")
		fmt.Fprintln(output, err)
		return o, err
	}
	return o, nil
}

// loadConfig reads and parses the configuration file at path into cfg.
func loadConfig(path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("failed to read config file: %w", err)
	}

	c, err := parseConfig(data)
	if err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	cfg = c
	return nil
}

// parseConfig unmarshals YAML configuration and fills in defaults for unset
// fields. Unknown keys (typos, removed settings), duplicate keys and a second
// YAML document are errors.
func parseConfig(data []byte) (Config, error) {
	c, err := decodeConfig(data)
	if err != nil {
		return c, fmt.Errorf("failed to parse config file: %w", err)
	}

	if c.ProxyPort == 0 {
		c.ProxyPort = 11436 // clear of 8080 (llama.cpp and many others) and Ollama's 11434/11435
	}
	if c.Server.Host == "" {
		c.Server.Host = "localhost"
	}
	if c.Server.Port == 0 {
		c.Server.Port = 1234
	}
	if len(c.APIEndpoints) == 0 {
		c.APIEndpoints = []string{"/api/v1/*", "/v1/*"} // LM Studio native + OpenAI-compatible
	}
	if c.Metrics.HistoryPoints == 0 {
		c.Metrics.HistoryPoints = 10
	}
	return c, c.validate()
}

// validate rejects settings the defaults don't replace and that can't work.
func (c Config) validate() error {
	for _, p := range []struct {
		key  string
		port int
	}{{"proxy_port", c.ProxyPort}, {"server.port", c.Server.Port}} {
		if p.port < 1 || p.port > 65535 {
			return fmt.Errorf("%s: %d is not a port number (1-65535)", p.key, p.port)
		}
	}
	if err := checkServerHost(c.Server.Host); err != nil {
		return err
	}
	for _, e := range c.APIEndpoints {
		if err := checkAPIEndpoint(e); err != nil {
			return err
		}
	}
	for _, h := range c.AllowedHosts {
		if err := checkAllowedHost(h); err != nil {
			return err
		}
	}
	if c.Metrics.HistoryPoints < 1 {
		return fmt.Errorf("metrics.history_points: %d must be at least 1", c.Metrics.HistoryPoints)
	}
	return nil
}

// checkAPIEndpoint rejects api_endpoints patterns that can't match:
// isAPIEndpoint only strips one trailing "*" and matches cleaned paths.
func checkAPIEndpoint(e string) error {
	if !strings.HasPrefix(e, "/") {
		return fmt.Errorf(`api_endpoints: %q is not a path; patterns start with "/" ("/*" meters every path)`, e)
	}
	prefix := strings.TrimSuffix(e, "*")
	if strings.Contains(prefix, "*") {
		return fmt.Errorf(`api_endpoints: %q: "*" works only at the end; patterns are path prefixes`, e)
	}
	clean := cleanPath(prefix)
	if clean != "/" && strings.HasSuffix(prefix, "/") {
		clean += "/"
	}
	if clean != prefix {
		return fmt.Errorf(`api_endpoints: %q never matches, since request paths are cleaned first; write %q`, e, clean+e[len(prefix):])
	}
	return nil
}

// checkAllowedHost rejects allowed_hosts entries that can't match: hostName
// strips the port, brackets and trailing dot from the Host header and
// lowercases it, and allowsHost knows only "*" and a leading "*.".
func checkAllowedHost(h string) error {
	bad := func(why string) error { return fmt.Errorf("allowed_hosts: %q: %s", h, why) }
	switch {
	case h == "*":
		return nil
	case h == "":
		return bad("empty entry")
	case strings.Contains(h, "://"):
		return bad("give the host name without a scheme")
	case strings.Contains(strings.TrimPrefix(h, "*."), "*"), h == "*.":
		return bad(`"*" works only alone or as "*.example"`)
	case strings.HasSuffix(h, "."):
		return bad("give the name without a trailing dot")
	}
	if _, _, err := net.SplitHostPort(h); err == nil {
		return bad("give the name without a port; any port is accepted")
	}
	notInName := func(r rune) bool {
		return strings.ContainsRune("/?#@[]", r) || unicode.IsSpace(r) || unicode.IsControl(r)
	}
	if strings.ContainsFunc(h, notInName) {
		return bad("not a host name")
	}
	return nil
}

// checkServerHost checks that h is a bare host name or IP address, as
// upstreamURL expects: net.JoinHostPort would turn "http://localhost" into
// "[http://localhost]:1234".
func checkServerHost(h string) error {
	if strings.Contains(h, "://") {
		return fmt.Errorf("server.host: %q: give the host name or IP address without a scheme (the upstream is always http)", h)
	}
	if _, _, err := net.SplitHostPort(h); err == nil {
		return fmt.Errorf("server.host: %q: give the port in server.port, not in the host", h)
	}
	if strings.ContainsAny(h, "[]") {
		return fmt.Errorf("server.host: %q: write IPv6 addresses without brackets", h)
	}
	notInHost := func(r rune) bool {
		return strings.ContainsRune("/?#@", r) || unicode.IsSpace(r) || unicode.IsControl(r)
	}
	if strings.ContainsFunc(h, notInHost) {
		return fmt.Errorf("server.host: %q is not a host name or IP address", h)
	}
	return nil
}

// decodeConfig decodes the YAML document in data; an empty file gives the zero
// Config. Settings after a "---" separator are rejected rather than ignored.
func decodeConfig(data []byte) (Config, error) {
	var c Config
	l, err := yaml.NewLoader(bytes.NewReader(data),
		yaml.WithKnownFields(), // reject misspelled and unsupported keys
		yaml.WithUniqueKeys(),  // reject duplicate keys (the v4 default, pinned here)
	)
	if err != nil {
		return c, err
	}
	if err := l.Load(&c); err != nil && !errors.Is(err, io.EOF) { // EOF: empty file
		return c, err
	}
	var next yaml.Node
	if err := l.Load(&next); !errors.Is(err, io.EOF) {
		if err != nil {
			return c, err // a syntax error in the second document
		}
		return c, fmt.Errorf("line %d: a second YAML document starts here; a config file holds one", next.Line)
	}
	return c, nil
}

// upstreamURL returns the base URL of the configured upstream server.
func upstreamURL() *url.URL {
	return &url.URL{
		Scheme: "http",
		Host:   net.JoinHostPort(cfg.Server.Host, strconv.Itoa(cfg.Server.Port)),
	}
}

// allowsHost reports whether host (lowercase, without port) matches an
// allowed_hosts entry.
func (c Config) allowsHost(host string) bool {
	for _, entry := range c.AllowedHosts {
		entry = strings.ToLower(entry)
		if entry == "*" || entry == host || strings.HasPrefix(entry, "*.") && strings.HasSuffix(host, entry[1:]) {
			return true
		}
	}
	return false
}
