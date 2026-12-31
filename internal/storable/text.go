// Package storable makes a text that somebody else made, such as the text of an app's
// error, one that every database keeps as it is. Postgres refuses the whole statement
// for one bad byte. The recorder and the outbox use it.
package storable

import "strings"

// Text is s with its invalid UTF-8 and its NUL bytes made U+FFFD. It is for
// text that is shown, never for keys: two texts may come to the same one.
func Text(s string) string {
	s = strings.ToValidUTF8(s, "\uFFFD")
	return strings.ReplaceAll(s, "\x00", "\uFFFD")
}
