package bus

import "testing"

func TestNewMessageID(t *testing.T) {
	seen := make(map[string]bool)
	for i := 0; i < 1000; i++ {
		id := NewMessageID()
		if !IsCanonicalUUID(id) {
			t.Fatalf("NewMessageID() = %q is not a canonical UUID", id)
		}
		if seen[id] {
			t.Fatalf("NewMessageID() produced a duplicate: %q", id)
		}
		seen[id] = true

		// Version nibble must be "4" (RFC 9562 UUIDv4).
		if id[14] != '4' {
			t.Fatalf("NewMessageID() = %q does not have version nibble 4", id)
		}
		// Variant bits: the first hex digit of the variant group must be
		// one of 8, 9, a, b (RFC 9562/4122 variant).
		switch id[19] {
		case '8', '9', 'a', 'b':
		default:
			t.Fatalf("NewMessageID() = %q does not have a valid RFC 9562 variant nibble", id)
		}
	}
}
