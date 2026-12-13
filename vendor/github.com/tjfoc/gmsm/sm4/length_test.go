package sm4

import (
	"bytes"
	"encoding/hex"
	"testing"
)

func TestGHASHLengthCompatibility(t *testing.T) {
	// Capture the existing byte-count convention on a non-block-aligned input.
	// This is a compatibility vector, not a standard GCM test vector.
	h := bytes.Repeat([]byte{0x2d}, 16)
	a := bytes.Repeat([]byte{0x3c}, 17)
	c := bytes.Repeat([]byte{0x5a}, 17)
	if got := hex.EncodeToString(GHASH(h, a, c)); got != "e4600e0092a353ea795cac160d5cac15" {
		t.Fatalf("GHASH length encoding changed: %s", got)
	}
}
