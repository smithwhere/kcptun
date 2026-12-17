//go:build integration

package tests

import (
	"bytes"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"
	"time"
)

// Build and run both executables with the guest's native Go toolchain.
// Clients can tune either option. Servers keep fixed values even on small sockets.
func TestUDPEndpoints(t *testing.T) {
	dir := t.TempDir()
	build := exec.CommandContext(t.Context(), "go", "build", "-mod=vendor", "-o", dir+string(os.PathSeparator), "./client", "./server")
	build.Dir = ".."
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	t.Logf("executing on %s/%s", runtime.GOOS, runtime.GOARCH)
	for _, tc := range []struct {
		name, config             string
		flags                    []string
		clientSend               string
		serverWindow, serverRate int
	}{
		{"defaults", "{}", nil, "auto_window=true auto_pacing=true", 1024, 0},
		{"smux-v2-small-window", `{"smuxver":2,"streambuf":8192,"framesize":8192}`, nil, "auto_window=true auto_pacing=true", 1024, 0},
		{"cli-window", "{}", []string{"--sndwnd", "128"}, "initial_sndwnd=128 initial_bytes_per_sec=16777216 auto_window=false auto_pacing=true", 128, 0},
		{"explicit-rate", `{"RateLimit":1048576,"SnDwNd":37}`, []string{"--quiet=false"}, "initial_sndwnd=37 initial_bytes_per_sec=1048576 auto_window=false auto_pacing=false", 37, 1048576},
		{"json-rate", `{"ratelimit":0}`, nil, "initial_bytes_per_sec=0 auto_window=true auto_pacing=false", 1024, 0},
		{"cli-rate", "{}", []string{"--ratelimit", "1048576"}, "initial_bytes_per_sec=1048576 auto_window=true auto_pacing=false", 1024, 1048576},
		{"mixed", `{"sndwnd":37}`, []string{"--sndwnd", "51", "--ratelimit", "0"}, "initial_sndwnd=37 initial_bytes_per_sec=0 auto_window=false auto_pacing=false", 37, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := filepath.Join(t.TempDir(), "shared.json")
			if err := os.WriteFile(cfg, []byte(tc.config), 0600); err != nil {
				t.Fatal(err)
			}
			target, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
			if err != nil {
				t.Fatal(err)
			}
			defer target.Close()
			udp, err := net.ListenPacket("udp4", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			remote := udp.LocalAddr().String()
			udp.Close()
			start := func(role string, args ...string) (string, string) {
				t.Helper()
				args = append(args, "--key", "local-udp-integration-test-only", "--mtu", "1350", "--sockbuf", "131072", "-c", cfg)
				exe := role
				if runtime.GOOS == "windows" {
					exe += ".exe"
				}
				cmd := exec.CommandContext(t.Context(), filepath.Join(dir, exe), append(args, tc.flags...)...)
				log, err := os.CreateTemp(t.TempDir(), role)
				if err != nil {
					t.Fatal(err)
				}
				defer log.Close()
				cmd.Stdout, cmd.Stderr = log, log
				if err := cmd.Start(); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { cmd.Process.Kill(); cmd.Wait() })
				ready := regexp.MustCompile(`listening on: (127\.0\.0\.1:[0-9]+)`)
				for until := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
					data, err := os.ReadFile(log.Name())
					if err != nil {
						t.Fatal(err)
					}
					if match := ready.FindSubmatch(data); match != nil {
						return string(match[1]), log.Name()
					}
					if time.Now().After(until) {
						t.Fatalf("%s did not start: %s", role, data)
					}
				}
			}
			_, serverLog := start("server", "--listen", remote, "--target", target.Addr().String())
			addr, clientLog := start("client", "--localaddr", "127.0.0.1:0", "--remoteaddr", remote)
			deadline := time.Now().Add(15 * time.Second)
			target.SetDeadline(deadline)
			client, err := net.DialTimeout("tcp4", addr, 3*time.Second)
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			client.SetDeadline(deadline)
			// Some mux implementations wait for the first data byte before dialing.
			if _, err := client.Write([]byte{1}); err != nil {
				t.Fatal(err)
			}
			server, err := target.Accept()
			if err != nil {
				t.Fatal(err)
			}
			defer server.Close()
			server.SetDeadline(deadline)
			var first [1]byte
			if _, err := io.ReadFull(server, first[:]); err != nil || first[0] != 1 {
				t.Fatalf("first byte: %v %v", first, err)
			}
			for _, path := range []string{clientLog, serverLog} {
				data, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Contains(data, []byte("effective_rcv=131072 effective_snd=131072")) {
					t.Fatalf("wrong socket buffers: %s", data)
				}
				log := string(data)
				if path == clientLog {
					if !strings.Contains(log, tc.clientSend) {
						t.Fatalf("wrong client send settings: %s", log)
					}
					continue
				}
				if strings.Contains(log, "UDP send budget=") ||
					!strings.Contains(log, fmt.Sprintf("configured sndwnd: %d rcvwnd:", tc.serverWindow)) ||
					!strings.Contains(log, fmt.Sprintf("configured ratelimit: %d\n", tc.serverRate)) {
					t.Fatalf("expected fixed server send settings: %s", log)
				}
			}
			// Concurrent, incompressible bursts catch datagram truncation and reordering.
			a, b := make([]byte, 512<<10), make([]byte, 512<<10)
			rng := rand.NewChaCha8([32]byte{1})
			rng.Read(a)
			rng.Read(b)
			errs := make(chan error, 2)
			go func() { _, err := client.Write(a); errs <- err }()
			go func() { _, err := server.Write(b); errs <- err }()
			got := make([]byte, len(a))
			for conn, want := range map[net.Conn][]byte{client: b, server: a} {
				if _, err := io.ReadFull(conn, got); err != nil || !bytes.Equal(got, want) {
					t.Fatalf("burst mismatch or read failure: %v", err)
				}
			}
			for range 2 {
				if err := <-errs; err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
