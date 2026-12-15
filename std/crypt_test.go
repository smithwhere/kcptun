package std

import (
	"bytes"
	"sync"
	"testing"
)

// The same cipher instance serves all sessions, including simultaneous reads
// and writes. Compare both directions against the single-threaded wire data.
func TestSM4FullDuplex(t *testing.T) {
	block, err := SelectBlockCrypt("sm4", []byte("0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	plain := bytes.Repeat([]byte("0123456789abcdef"), 80)
	encrypted := make([]byte, len(plain))
	block.Encrypt(encrypted, plain)
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Go(func() {
			buf := make([]byte, len(plain))
			for range 128 {
				if i%2 == 0 {
					block.Encrypt(buf, plain)
					if !bytes.Equal(buf, encrypted) {
						t.Error("concurrent SM4 encryption changed wire data")
						return
					}
				} else {
					block.Decrypt(buf, encrypted)
					if !bytes.Equal(buf, plain) {
						t.Error("concurrent SM4 decryption corrupted plaintext")
						return
					}
				}
			}
		})
	}
	wg.Wait()
}
