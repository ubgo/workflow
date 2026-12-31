// Package storable makes text one that every database keeps as it is, so what
// a recorder.Store reads back is what was written.
package storable

import "strings"

// Text is s with its invalid UTF-8 and its NUL bytes made U+FFFD. It is for
// text that is shown, never for keys: two texts may come to the same one.
func Text(s string) string {
	s = strings.ToValidUTF8(s, "\uFFFD")
	return strings.ReplaceAll(s, "\x00", "\uFFFD")
}
