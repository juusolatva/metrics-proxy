package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestParseConfigDefaults(t *testing.T) {
	defaults := Config{
		ProxyPort:    11436,
		Server:       ServerConfig{Host: "localhost", Port: 1234},
		APIEndpoints: []string{"/api/v1/*", "/v1/*"},
		Metrics:      MetricsConfig{HistoryPoints: 10},
	}
	for _, data := range []string{"", "# only a comment\n", "proxy_port: 0\napi_endpoints: []\n"} {
		c, err := parseConfig([]byte(data))
		if err != nil {
			t.Fatalf("%q: %v", data, err)
		}
		if !reflect.DeepEqual(c, defaults) {
			t.Errorf("%q: got %+v, want the defaults %+v", data, c, defaults)
		}
		if !c.forwardsUnmatched() {
			t.Errorf("%q: forward_unmatched unset, want it on", data)
		}
	}
}

// Configured lists replace the defaults rather than add to them, and a set
// forward_unmatched is kept.
func TestParseConfigOverridesDefaults(t *testing.T) {
	c, err := parseConfig([]byte("api_endpoints: [\"/api/*\"]\n"))
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(c.APIEndpoints) != "[/api/*]" {
		t.Errorf("APIEndpoints = %q, want the configured list only", c.APIEndpoints)
	}

	for data, want := range map[string]bool{"forward_unmatched: false\n": false, "forward_unmatched: true\n": true} {
		c, err := parseConfig([]byte(data))
		if err != nil {
			t.Fatal(err)
		}
		if c.forwardsUnmatched() != want {
			t.Errorf("%q: forwardsUnmatched() = %t, want %t", data, !want, want)
		}
	}
}

func TestParseConfigValidates(t *testing.T) {
	for _, tt := range []struct{ data, want string }{
		{"proxy_port: -1\n", "proxy_port: -1 is not a port number"},
		{"proxy_port: 70000\n", "proxy_port: 70000 is not a port number"},
		{"server:\n  port: 65536\n", "server.port: 65536 is not a port number"},
		{"proxy_host: \"http://127.0.0.1\"\n", "proxy_host: \"http://127.0.0.1\": give the host name or IP address without a scheme"},
		{"proxy_host: \"127.0.0.1:11436\"\n", "give the port in proxy_port"},
		{"proxy_host: \"[::1]\"\n", "without brackets"},
		{"server:\n  host: \"http://localhost\"\n", "without a scheme"},
		{"server:\n  host: \"localhost:1234\"\n", "give the port in server.port"},
		{"server:\n  host: \"[::1]:1234\"\n", "give the port in server.port"},
		{"server:\n  host: \"[::1]\"\n", "without brackets"},
		{"server:\n  host: \"localhost/v1\"\n", "is not a host name or IP address"},
		{"server:\n  host: \"user@host\"\n", "is not a host name or IP address"},
		{"server:\n  host: \"local host\"\n", "is not a host name or IP address"},
		{"api_endpoints: [\"\"]\n", `api_endpoints: "" is not a path`},
		{"api_endpoints: [\"*\"]\n", `"/*" meters every path`},
		{"api_endpoints: [\"v1/*\"]\n", `api_endpoints: "v1/*" is not a path`},
		{"api_endpoints: [\"/v1/**\"]\n", `"*" works only at the end`},
		{"api_endpoints: [\"/v1/*/chat\"]\n", `"*" works only at the end`},
		{"api_endpoints: [\"/v1/./chat\"]\n", `never matches, since request paths are cleaned first; write "/v1/chat"`},
		{"api_endpoints: [\"//v1/*\"]\n", `write "/v1/*"`},
		{"api_endpoints: [\"/v1/../api/*\"]\n", `write "/api/*"`},
		{"api_endpoints: [\"/v1//*\"]\n", `write "/v1/*"`},
		{"api_endpoints: ['/v1\\chat']\n", `write "/v1/chat"`},
		{"allowed_hosts: [\"llm.example.com:11436\"]\n", "without a port"},
		{"allowed_hosts: [\"http://llm.example.com\"]\n", "without a scheme"},
		{"allowed_hosts: [\"llm.example.com.\"]\n", "without a trailing dot"},
		{"allowed_hosts: [\"*.lan.\"]\n", "without a trailing dot"},
		{"allowed_hosts: [\"\"]\n", "empty entry"},
		{"allowed_hosts: [\"*.\"]\n", `"*" works only alone or as "*.example"`},
		{"allowed_hosts: [\"*lan\"]\n", `"*" works only alone or as "*.example"`},
		{"allowed_hosts: [\"a.*.lan\"]\n", `"*" works only alone or as "*.example"`},
		{"allowed_hosts: [\"*.*.lan\"]\n", `"*" works only alone or as "*.example"`},
		{"allowed_hosts: [\"llm example\"]\n", "not a host name"},
		{"allowed_hosts: [\"llm.example.com/v1\"]\n", "not a host name"},
		{"allowed_hosts: [\"[::1]\"]\n", "not a host name"},
		{"metrics:\n  history_points: -1\n", "metrics.history_points: -1 must be at least 1"},
	} {
		if _, err := parseConfig([]byte(tt.data)); err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%q: err = %v, want it to contain %q", tt.data, err, tt.want)
		}
	}
	for _, data := range []string{
		"proxy_port: 65535\nserver:\n  port: 1\n",
		"proxy_host: \"\"\n", "proxy_host: 127.0.0.1\n", "proxy_host: \"::1\"\n", "proxy_host: localhost\n",
		"server:\n  host: \"::1\"\n", "server:\n  host: \"192.168.1.20\"\n", "server:\n  host: \"gpu-box.lan\"\n",
		"api_endpoints: [\"/\", \"/*\"]\n",
		"api_endpoints: [\"/api/v1/*\", \"/v1\", \"/api/\", \"/V1/Chat\"]\n",
		"allowed_hosts: [\"*\", \"*.lan\", \"LLM.Example.com\", \"gpu-box\", \"xn--bcher-kva.example\"]\n",
		"metrics:\n  history_points: 1\n",
	} {
		if _, err := parseConfig([]byte(data)); err != nil {
			t.Errorf("%q: %v, want it accepted", data, err)
		}
	}
}

func TestParseConfigForwardManagement(t *testing.T) {
	if c, err := parseConfig(nil); err != nil || c.ForwardManagement {
		t.Errorf("empty config: ForwardManagement = %t, %v; want false by default", c.ForwardManagement, err)
	}
	if c, err := parseConfig([]byte("forward_management: true\n")); err != nil || !c.ForwardManagement {
		t.Errorf("forward_management: true: ForwardManagement = %t, %v; want true", c.ForwardManagement, err)
	}
}

func TestParseConfigFile(t *testing.T) {
	data, err := os.ReadFile("config.yaml")
	if err != nil {
		t.Fatal(err)
	}
	c, err := parseConfig(data)
	if err != nil {
		t.Fatal(err)
	}
	if len(c.APIEndpoints) == 0 {
		t.Error("config.yaml defines no api_endpoints")
	}
}

func TestParseConfigRejectsUnknownKeys(t *testing.T) {
	for _, tt := range []struct{ data, want string }{
		{"metrics:\n  histroy_points: 5\n", "line 2: field histroy_points not found"},
		{"proxy_port: 8080\nproxyport: 9090\n", "line 2: field proxyport not found"},
		{"metrics:\n  mode: \"periodic\"\n", "field mode not found"}, // removed setting
		{"upstream:\n  host: x\n", "field upstream not found"},
		{"lm_studio:\n  host: x\n", "field lm_studio not found"}, // renamed to server
	} {
		if _, err := parseConfig([]byte(tt.data)); err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%q: err = %v, want it to contain %q", tt.data, err, tt.want)
		}
	}
}

// TestParseConfigYAMLRules pins the YAML behavior parseConfig relies on from
// go.yaml.in/yaml/v4, error wording included, so that a dependency bump
// changing it fails here instead of changing how config files load.
func TestParseConfigYAMLRules(t *testing.T) {
	// YAML 1.1 booleans; explicit document start and end markers.
	for data, want := range map[string]bool{
		"forward_unmatched: no\n": false, "forward_unmatched: off\n": false,
		"forward_unmatched: yes\n": true, "---\nforward_unmatched: on\n...\n": true,
	} {
		c, err := parseConfig([]byte(data))
		if err != nil {
			t.Fatalf("%q: %v", data, err)
		}
		if c.forwardsUnmatched() != want {
			t.Errorf("%q: forwardsUnmatched() = %t, want %t", data, !want, want)
		}
	}

	for _, tt := range []struct{ data, want string }{
		{"proxy_port: 1\nproxy_port: 2\n", `line 2: mapping key "proxy_port" already defined at line 1`},
		{"server:\n  port: 1\n  port: 2\n", `line 3: mapping key "port" already defined at line 2`},
		{"proxy_port: 11436\n---\nserver:\n  port: 11434\n", "line 2: a second YAML document starts here"},
		{"proxy_port: 11436\n...\nserver: {}\n", "line 3: a second YAML document starts here"}, // content after the end marker (a syntax error before rc.7)
		{"server:\n\thost: x\n", "L2.C1"}, // tab indentation: syntax errors give L<line>.C<column>
		{"proxy_port: x\nlogging:\n  debug: maybe\n", "line 1: cannot construct !!str `x` into int; line 3:"},
	} {
		if _, err := parseConfig([]byte(tt.data)); err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%q: err = %v, want it to contain %q", tt.data, err, tt.want)
		}
	}
}

func TestParseFlags(t *testing.T) {
	for _, tt := range []struct {
		args []string
		want options
	}{
		{nil, options{configPath: "config.yaml"}},
		{[]string{"--config", "/etc/metrics_proxy.yaml"}, options{configPath: "/etc/metrics_proxy.yaml"}},
		{[]string{"--config=conf/ollama.yaml", "--csv", "stats.csv"}, options{configPath: "conf/ollama.yaml", csvPath: "stats.csv"}},
		{[]string{"-config", "x.yaml"}, options{configPath: "x.yaml"}},
		{[]string{"--version"}, options{configPath: "config.yaml", version: true}},
	} {
		o, err := parseFlags(tt.args, io.Discard)
		if err != nil || o != tt.want {
			t.Errorf("%q: got %+v, %v; want %+v", tt.args, o, err, tt.want)
		}
	}
}

func TestParseFlagsErrors(t *testing.T) {
	for _, tt := range []struct {
		args []string
		want string // in the printed output
	}{
		{[]string{"--config"}, "flag needs an argument"},
		{[]string{"--config="}, "must not be empty"},
		{[]string{"ollama.yaml"}, `unexpected argument "ollama.yaml"`},
		{[]string{"--conf", "x.yaml"}, "flag provided but not defined"},
	} {
		var output bytes.Buffer
		if _, err := parseFlags(tt.args, &output); err == nil {
			t.Errorf("%q: no error", tt.args)
		}
		if !strings.Contains(output.String(), tt.want) {
			t.Errorf("%q: output %q, want it to mention %q", tt.args, output.String(), tt.want)
		}
	}
}

func TestParseFlagsHelp(t *testing.T) {
	var output bytes.Buffer
	if _, err := parseFlags([]string{"--help"}, &output); !errors.Is(err, flag.ErrHelp) {
		t.Errorf("--help: err = %v, want flag.ErrHelp", err)
	}
	checkContains(t, output.String(), "--config file", `(default "config.yaml")`, "--csv file", "--version")
}

func TestLoadConfigFromPath(t *testing.T) {
	dir := t.TempDir()
	good := filepath.Join(dir, "ollama.yaml")
	bad := filepath.Join(dir, "bad.yaml")
	os.WriteFile(good, []byte("server:\n  host: \"192.0.2.10\"\n  port: 11434\napi_endpoints: [\"/api/*\"]\n"), 0o644)
	os.WriteFile(bad, []byte("proxy_port: [not, a, port]\n"), 0o644)
	t.Cleanup(func() { cfg = Config{} })

	if err := loadConfig(good); err != nil {
		t.Fatal(err)
	}
	if cfg.Server != (ServerConfig{Host: "192.0.2.10", Port: 11434}) || cfg.ProxyPort != 11436 {
		t.Errorf("cfg = %+v, want upstream 192.0.2.10:11434 and default port", cfg)
	}

	for _, path := range []string{filepath.Join(dir, "missing.yaml"), bad, dir} {
		if err := loadConfig(path); err == nil || !strings.Contains(err.Error(), path) {
			t.Errorf("loadConfig(%q) = %v, want an error naming the file", path, err)
		}
	}
}

func TestUpstreamURL(t *testing.T) {
	for host, want := range map[string]string{
		"localhost": "http://localhost:1234", "192.0.2.1": "http://192.0.2.1:1234", "::1": "http://[::1]:1234",
	} {
		cfg.Server = ServerConfig{Host: host, Port: 1234}
		if got := upstreamURL().String(); got != want {
			t.Errorf("upstreamURL() for host %q = %q, want %q", host, got, want)
		}
	}
}

func TestParseConfigAllowedHosts(t *testing.T) {
	c, err := parseConfig([]byte("allowed_hosts: [\"llm.example.com\", \"*.lan\"]\n"))
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(c.AllowedHosts) != "[llm.example.com *.lan]" {
		t.Errorf("AllowedHosts = %q", c.AllowedHosts)
	}
	if c, err := parseConfig(nil); err != nil || len(c.AllowedHosts) != 0 {
		t.Errorf("default AllowedHosts = %q, %v; want none", c.AllowedHosts, err)
	}
}

// Without proxy_host the proxy listens on all interfaces.
func TestListenAddr(t *testing.T) {
	for host, want := range map[string]struct{ addr, text string }{
		"":          {":11436", "port 11436 (all interfaces)"},
		"127.0.0.1": {"127.0.0.1:11436", "127.0.0.1:11436"},
		"::1":       {"[::1]:11436", "[::1]:11436"},
	} {
		c := Config{ProxyHost: host, ProxyPort: 11436}
		if addr, text := c.listenAddr(), c.listenText(); addr != want.addr || text != want.text {
			t.Errorf("proxy_host %q: listenAddr() = %q, listenText() = %q, want %+v", host, addr, text, want)
		}
	}
}
