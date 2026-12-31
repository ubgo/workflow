// Package storable makes values that an app gives ones that every database keeps: a text,
// such as that of an app's error, since Postgres refuses the whole statement for one bad
// byte, and a time. The stores, the recorder and the outbox use it.
package storable

import "strings"

// Text is s with its invalid UTF-8 and its NUL bytes made U+FFFD. It is for
// text that is shown, never for keys: two texts may come to the same one.
func Text(s string) string {
	s = strings.ToValidUTF8(s, "\uFFFD")
	return strings.ReplaceAll(s, "\x00", "\uFFFD")
}
