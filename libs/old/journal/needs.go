package journal

import "strings"

// NeedCodec, NeedHash and NeedSeal name one thing a host must have to open a
// run, as in MissingKeyError.Need and KeyHolder.Holds: "codec:<name>" is a
// codec.
func NeedCodec(name string) string { return "codec:" + name }

// NeedHash names the key that a run's keys and fingerprints are made with:
// "hash:<key id>".
func NeedHash(id string) string { return "hash:" + id }

// NeedSeal names the key that a payload is sealed with: "seal:<key id>".
func NeedSeal(id string) string { return "seal:" + id }

// HashKeyID is the id of the key in a hash scheme "hmac-sha256/<key id>", and
// false for a scheme that uses no key.
func HashKeyID(scheme string) (string, bool) { return strings.CutPrefix(scheme, "hmac-sha256/") }
