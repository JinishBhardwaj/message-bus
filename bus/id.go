package bus

import (
	"crypto/rand"
	"fmt"
	"regexp"
)

// uuidPattern validates the canonical, lowercase, hyphenated 36-character
// UUID string form required by the envelope contract's `id` field (bare
// format unchanged from cycle-1's docs/envelope.md Section 3). UUID version
// is deliberately unconstrained, per that section.
var uuidPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// IsCanonicalUUID reports whether s is a syntactically valid canonical UUID
// string, in the exact form required by Message.ID / the envelope
// contract's `id` field (lowercase, hyphenated, 36 chars).
func IsCanonicalUUID(s string) bool {
	return uuidPattern.MatchString(s)
}

// NewMessageID generates a new random (version 4, RFC 9562) UUID in the
// canonical lowercase-hyphenated form required by Message.ID / the
// envelope contract's `id` field, suitable for use as Message.ID. It is
// provided so Publisher implementations (or callers) never need to reach
// for a broker-specific or third-party UUID library just to satisfy the
// wire contract's `id` requirement.
//
// The envelope contract explicitly allows any UUID version, including the
// time-sortable UUIDv7, but does not require it; NewMessageID uses v4
// (fully random) to keep the core package free of any dependency beyond the
// standard library.
func NewMessageID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		// crypto/rand.Read on supported platforms only fails if the OS
		// entropy source is unavailable, which is an unrecoverable
		// environment failure, not a condition callers can meaningfully
		// handle inline. Panic rather than silently return a low-quality
		// or malformed ID.
		panic(fmt.Sprintf("bus: crypto/rand unavailable: %v", err))
	}

	// Set version (4) and variant (RFC 9562/4122) bits.
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80

	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}
