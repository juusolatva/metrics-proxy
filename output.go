package main

import (
	"fmt"
	"log"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// debugf prints a [DEBUG] status line when logging.debug is enabled.
func debugf(format string, args ...any) {
	if cfg.Logging.Debug {
		fmt.Fprintf(out, "[DEBUG] "+format+"\n", args...)
	}
}

// escapeControls makes text from clients or the upstream (paths, URLs, model
// names, errors) safe to print to the terminal or log, so it can't send escape
// sequences or start fake lines. Control characters (C0, DEL, C1), the Unicode
// line and paragraph separators and the bidirectional text controls (which
// can reorder how the rest of a line is displayed) are written as Go escapes
// (\n, \x1b, \u009b, \u2028, \u202e), and bytes that aren't valid UTF-8 as
// \xNN. Everything else is kept as is: backslashes, printable non-ASCII text
// and other invisible format characters such as the zero-width joiner in
// emoji. Text with nothing to escape is returned without copying.
func escapeControls(s string) string {
	var b []byte // nil until something needs escaping
	done := 0    // s[:done] has been written to b
	for i := 0; i < len(s); {
		if c := s[i]; c >= ' ' && c < 0x7f {
			i++ // printable ASCII, the common case
			continue
		}
		n, escape := escapeAt(s, i)
		if escape {
			if b == nil {
				b = make([]byte, 0, len(s)+16)
			}
			b = appendGoEscape(append(b, s[done:i]...), s[i:i+n])
			done = i + n
		}
		i += n
	}
	if b == nil {
		return s
	}
	return string(append(b, s[done:]...))
}

// escapeAt returns the length of the rune (or invalid UTF-8 byte) at s[i] and
// whether escapeControls escapes it.
func escapeAt(s string, i int) (int, bool) {
	if c := s[i]; c < utf8.RuneSelf {
		return 1, c < ' ' || c == 0x7f
	}
	r, n := utf8.DecodeRuneInString(s[i:])
	if r == utf8.RuneError && n == 1 {
		return 1, true
	}
	return n, unicode.IsControl(r) || unicode.In(r, unicode.Bidi_Control, unicode.Zl, unicode.Zp)
}

// appendGoEscape appends the Go escape of c, a single rune or invalid UTF-8
// byte, as strconv.QuoteToASCII writes it but without the quotes.
func appendGoEscape(b []byte, c string) []byte {
	start := len(b)
	b = strconv.AppendQuoteToASCII(b, c)
	return append(b[:start], b[start+1:len(b)-1]...)
}

// errorLog receives the errors net/http and ReverseProxy log themselves
// (such as an upstream read error in the middle of a body, or a client's
// failed TLS handshake), which would otherwise go to stderr unescaped.
var errorLog = log.New(errorLogWriter{}, "", 0)

// errorLogWriter prints each message written to it to out as an [ERROR]
// line, escaped since it can hold text from clients or the upstream.
// log.Logger writes each message in one call.
type errorLogWriter struct{}

func (errorLogWriter) Write(p []byte) (int, error) {
	msg := strings.TrimSuffix(string(p), "\n")
	fmt.Fprintf(out, "[ERROR] %s\n", escapeControls(msg))
	return len(p), nil
}

// escapeTruncated escapes s as escapeControls does and shortens the result
// to at most maxLen runes, ending in "..." if it was cut. It cuts between the
// runes (or invalid bytes) of s, so escapes are kept whole and count with
// their full length, and invalid bytes are escaped rather than replaced by
// U+FFFD. maxLen must be at least 3.
//
// It reads s only until it knows the result needs cutting, so the work is
// bounded by maxLen, not by len(s): every status line shows the model name,
// which comes from the upstream and may be up to maxCaptureBytes long.
func escapeTruncated(s string, maxLen int) string {
	width := 0 // runes of the escaped s[:i]
	cut := -1  // bytes of s whose escape fits in maxLen-3 runes, once known
	var esc [16]byte
	for i := 0; i < len(s); {
		n, escape := escapeAt(s, i)
		w := 1
		if escape {
			w = len(appendGoEscape(esc[:0], s[i:i+n])) // escapes are ASCII
		}
		if cut < 0 && width+w > maxLen-3 {
			cut = i
		}
		if width += w; width > maxLen {
			return escapeControls(s[:cut]) + "..."
		}
		i += n
	}
	return escapeControls(s)
}
