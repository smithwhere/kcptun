package sm4

import (
	"sync"
	"testing"
)

func TestSharedCipherConcurrentInPlace(t *testing.T) {
	c, err := NewCipher(make([]byte, BlockSize))
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for id := byte(0); id < 8; id++ {
		var input, want [BlockSize]byte
		input[0] = id
		c.Encrypt(want[:], input[:])
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 512; i++ {
				got := input
				c.Encrypt(got[:], got[:])
				if got != want {
					t.Error("concurrent block mismatch")
					return
				}
				c.Decrypt(got[:], got[:])
				if got != input {
					t.Error("concurrent round trip mismatch")
					return
				}
			}
		}()
	}
	wg.Wait()
}
