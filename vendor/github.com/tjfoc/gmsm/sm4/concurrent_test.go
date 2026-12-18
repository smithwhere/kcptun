package sm4

import (
	"bytes"
	"encoding/hex"
	"sync"
	"testing"
)

// Exercise the same shared key in both directions, including overlapping
// source and destination. Distinct inputs also catch cross-call contamination.
func TestSharedCipherRoundTrips(t *testing.T) {
	key, _ := hex.DecodeString("0123456789abcdeffedcba9876543210")
	block, err := NewCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, BlockSize)
	block.Encrypt(got, key)
	if hex.EncodeToString(got) != "681edf34d206965e86b3e94f536e4246" {
		t.Fatalf("known vector: %x", got)
	}
	var wg sync.WaitGroup
	for worker := 0; worker < 8; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			var dst [BlockSize]byte
			src := bytes.Repeat([]byte{byte(worker)}, BlockSize)
			for i := 0; i < 512; i++ {
				block.Encrypt(dst[:], src)
				block.Decrypt(dst[:], dst[:])
				if !bytes.Equal(dst[:], src) {
					t.Errorf("worker %d: %x != %x", worker, dst, src)
					return
				}
			}
		}(worker)
	}
	wg.Wait()
}
