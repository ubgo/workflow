package cli

import (
	"fmt"
	"io"
	"strings"
	"unicode"
	"unicode/utf16"
	"unicode/utf8"
)

// stickyWriter wraps the command output and keeps the first write error.
// Run checks it once the command ends, so a broken pipe or a full disk
// turns a command that otherwise succeeded into ExitError instead of a
// silent partial output. After the first failure every write fails fast.
type stickyWriter struct {
	w   io.Writer
	err error
}

// Write implements io.Writer, recording the first error.
func (s *stickyWriter) Write(p []byte) (int, error) {
	if s.err != nil {
		return 0, s.err
	}
	n, err := s.w.Write(p)
	if err != nil {
		s.err = err
	}
	return n, err
}

// fprintf and fprintln print to an output that Run wrapped in a
// stickyWriter (or to stderr, where a failed write has nowhere left to be
// reported). The stickyWriter keeps a write error and Run reports it once,
// so the call sites do not check each print.
//
// Every string, []string, error and fmt.Stringer argument goes through
// escapeText first, because those carry text the server sent (run errors,
// advice, labels, keys) and a terminal acts on the control characters
// in them. The format string is ours and is printed as written.
func fprintf(w io.Writer, format string, a ...any) { _, _ = fmt.Fprintf(w, format, escapeArgs(a)...) }

// fprintln is fmt.Fprintln for stickyWriter outputs, arguments escaped;
// see fprintf.
func fprintln(w io.Writer, a ...any) { _, _ = fmt.Fprintln(w, escapeArgs(a)...) }

// writeRaw writes s and a newline unchanged. Its callers escape s first:
// table.row each cell, and printAnswer the --json output.
func writeRaw(w io.Writer, s string) { _, _ = io.WriteString(w, s+"\n") }

// escapeJSON makes valid JSON safe to print on a terminal and keeps it the
// same JSON: JSON forbids C0 controls inside strings and allows them
// between tokens only as space, tab, CR and LF, but it lets DEL and the C1
// controls (U+0080 to U+009F) through raw, and a terminal acts on them.
// Those become \u00XX escapes, which a JSON reader decodes to the same
// characters. Format characters (bidi overrides, zero-width marks; see
// isFormatCharacter) are escaped the same way, as a surrogate pair above U+FFFF.
// A byte that is not UTF-8 becomes \ufffd, the character a JSON reader
// decodes it to. Outside a string none of them is valid JSON,
// so the caller checks json.Valid first.
func escapeJSON(raw string) string {
	var b strings.Builder
	for i := 0; i < len(raw); {
		r, size := utf8.DecodeRuneInString(raw[i:])
		switch {
		case r == utf8.RuneError && size == 1:
			b.WriteString(`\ufffd`)
		case r == 0x7f || (r >= 0x80 && r <= 0x9f):
			fmt.Fprintf(&b, `\u%04x`, r)
		case isFormatCharacter(r) && r > 0xffff:
			hi, lo := utf16.EncodeRune(r)
			fmt.Fprintf(&b, `\u%04x\u%04x`, hi, lo)
		case isFormatCharacter(r):
			fmt.Fprintf(&b, `\u%04x`, r)
		default:
			b.WriteString(raw[i : i+size])
		}
		i += size
	}
	return b.String()
}

// escapeArgs returns a with every text argument escaped.
func escapeArgs(a []any) []any {
	out := make([]any, len(a))
	for i, v := range a {
		switch v := v.(type) {
		case string:
			out[i] = escapeText(v)
		case []string:
			c := make([]string, len(v))
			for j, s := range v {
				c[j] = escapeText(s)
			}
			out[i] = c
		case error:
			out[i] = escapeText(v.Error())
		case fmt.Stringer:
			out[i] = escapeText(v.String())
		default:
			out[i] = v
		}
	}
	return out
}

// escapeText makes s safe to print on a terminal: C0 control characters
// (tab, newline and ESC included), DEL, C1 control characters
// (U+0080 to U+009F), format characters (isFormatCharacter) and bytes that are
// not UTF-8 are shown as Go
// escapes (\t, \n, \r, \x1b, \u009b) instead of being sent to the
// terminal, which would act on them (move the cursor, clear the screen,
// set the clipboard).
func escapeText(s string) string {
	if !needsEscape(s) {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		switch {
		case r == utf8.RuneError && size == 1:
			fmt.Fprintf(&b, "\\x%02x", s[i])
		case r == '\t':
			b.WriteString("\\t")
		case r == '\n':
			b.WriteString("\\n")
		case r == '\r':
			b.WriteString("\\r")
		case r < 0x20 || r == 0x7f:
			fmt.Fprintf(&b, "\\x%02x", r)
		case r >= 0x80 && r <= 0x9f:
			fmt.Fprintf(&b, "\\u%04x", r)
		case isFormatCharacter(r) && r > 0xffff:
			fmt.Fprintf(&b, "\\U%08x", r)
		case isFormatCharacter(r):
			fmt.Fprintf(&b, "\\u%04x", r)
		default:
			b.WriteString(s[i : i+size])
		}
		i += size
	}
	return b.String()
}

// needsEscape reports whether s holds anything escapeText would change.
func needsEscape(s string) bool {
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		if (r == utf8.RuneError && size == 1) || r < 0x20 || r == 0x7f || (r >= 0x80 && r <= 0x9f) || isFormatCharacter(r) {
			return true
		}
		i += size
	}
	return false
}

// isFormatCharacter reports whether r is a Unicode format character (category Cf):
// the bidi embeddings, overrides and isolates (U+202A to U+202E, U+2066 to
// U+2069), the zero-width characters (U+200B to U+200F, U+2060, U+FEFF)
// and the rest of the category. A terminal prints none of them visibly,
// yet a bidi override reorders the text after it, so a run name could
// show as something else; they are escaped like control characters.
func isFormatCharacter(r rune) bool { return unicode.Is(unicode.Cf, r) }
