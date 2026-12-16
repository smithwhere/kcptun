package smux

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

// Start exactly one frame before 4 GiB. The second frame can only be
// sent if the first generates a valid UPD with consumed == 0.
func TestWindowUpdateAtWrap(t *testing.T) {
	for _, size := range []int{8192, 32768} {
		for _, method := range []string{"Read", "WriteTo"} {
			t.Run(fmt.Sprintf("%s/%d", method, size), func(t *testing.T) {
				cfg := DefaultConfig()
				cfg.Version, cfg.MaxFrameSize, cfg.MaxStreamBuffer = 2, size, size
				a, b := net.Pipe()
				tx, err := Client(a, cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Close()
				rx, err := Server(b, cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer rx.Close()
				out, err := tx.OpenStream()
				if err != nil {
					t.Fatal(err)
				}
				in, err := rx.AcceptStream()
				if err != nil {
					t.Fatal(err)
				}
				until := time.Now().Add(3 * time.Second)
				in.SetDeadline(until)
				out.SetDeadline(until)
				base := -uint32(size)
				atomic.StoreUint32(&out.numWritten, base)
				out.update(base, uint32(size))
				in.numRead = base
				payload := append(bytes.Repeat([]byte{1}, size), bytes.Repeat([]byte{2}, size)...)
				done := make(chan error, 1)
				go func() {
					_, err := out.Write(payload)
					if err == nil {
						err = out.CloseWrite()
					}
					done <- err
				}()
				var got bytes.Buffer
				if method == "Read" {
					buf := make([]byte, len(payload))
					var n int
					n, err = io.ReadFull(in, buf)
					got.Write(buf[:n])
				} else {
					_, err = in.WriteTo(&got)
					if err == io.EOF {
						err = nil
					}
				}
				if err != nil || !bytes.Equal(got.Bytes(), payload) {
					t.Fatalf("read %d bytes across wrap: %v", got.Len(), err)
				}
				if err := <-done; err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}
