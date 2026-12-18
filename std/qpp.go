// The MIT License (MIT)
//
// # Copyright (c) 2016 xtaci
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in all
// copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

package std

import (
	"fmt"
	"io"
	"math/big"
	"sync"

	"github.com/xtaci/qpp"
)

// qppPower defines the permutation dimension used throughout the project.
const qppPower = 8

// ValidateQPPParams inspects the caller provided QPP settings and returns a
// fatal error when the configuration is invalid. Non-fatal issues are reported
// via warnings so the caller can keep running while still alerting the user.
func ValidateQPPParams(count int, key string) ([]string, error) {
	if count <= 0 || count > 65535 {
		return nil, fmt.Errorf("QPPCount must be between 1 and 65535 when QPP is enabled")
	}

	var warnings []string

	minSeedLength := qpp.QPPMinimumSeedLength(qppPower)
	if len(key) < minSeedLength {
		warnings = append(warnings, fmt.Sprintf("QPP Warning: 'key' has size of %d bytes, required %d bytes at least", len(key), minSeedLength))
	}

	minPads := qpp.QPPMinimumPads(qppPower)
	if count < minPads {
		warnings = append(warnings, fmt.Sprintf("QPP Warning: QPPCount %d, required %d at least", count, minPads))
	}

	if new(big.Int).GCD(nil, nil, big.NewInt(int64(count)), big.NewInt(qppPower)).Int64() != 1 {
		warnings = append(warnings, fmt.Sprintf("QPP Warning: QPPCount %d, choose a prime number for security", count))
	}

	return warnings, nil
}

// QPPPort implements io.ReadWriteCloser interface for Quantum Permutation Pads
type QPPPort struct {
	underlying io.ReadWriteCloser // io.Writer is not enough, we need to close the underlying writer as well

	readMu  sync.Mutex
	writeMu sync.Mutex

	pad   *qpp.QuantumPermutationPad
	wprng *qpp.Rand
	rprng *qpp.Rand
}

func NewQPPPort(underlying io.ReadWriteCloser, pad *qpp.QuantumPermutationPad, seed []byte) *QPPPort {
	return &QPPPort{
		underlying: underlying,
		pad:        pad,
		wprng:      qpp.CreatePRNG(seed),
		rprng:      qpp.CreatePRNG(seed),
	}
}

func (r *QPPPort) Read(p []byte) (n int, err error) {
	r.readMu.Lock()
	defer r.readMu.Unlock()
	n, err = r.underlying.Read(p)
	r.pad.DecryptWithPRNG(p[:n], r.rprng)
	return
}

func (r *QPPPort) Write(p []byte) (n int, err error) {
	r.writeMu.Lock()
	defer r.writeMu.Unlock()
	// Commit the PRNG state only for bytes accepted by the underlying writer.
	// This keeps a retry of a partial write aligned with the peer.
	ciphertext := append([]byte(nil), p...)
	next := *r.wprng
	r.pad.EncryptWithPRNG(ciphertext, &next)
	n, err = r.underlying.Write(ciphertext)
	if n < 0 || n > len(p) {
		return 0, fmt.Errorf("invalid underlying write count: %d", n)
	}
	if n == len(p) {
		*r.wprng = next
	} else {
		// Encrypting the prefix advances the original state by exactly n bytes.
		prefix := append([]byte(nil), p[:n]...)
		r.pad.EncryptWithPRNG(prefix, r.wprng)
		if err == nil {
			err = io.ErrShortWrite
		}
	}
	return n, err
}

func (r *QPPPort) Close() error {
	return r.underlying.Close()
}

// CloseWrite forwards half-close without discarding the reverse direction.
func (r *QPPPort) CloseWrite() error {
	if cw, ok := r.underlying.(closeWriter); ok {
		return cw.CloseWrite()
	}
	return r.underlying.Close()
}

// GetDieCh preserves the underlying stream's full-close notification.
func (r *QPPPort) GetDieCh() <-chan struct{} { return streamDone(r.underlying) }
