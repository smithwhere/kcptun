package std

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestEndpointNetwork(t *testing.T) {
	for _, a := range []string{"/var/run/service.sock", "./127.0.0.1", "path/with:colon", "target.sock", "@local", "./::1"} {
		if n, err := EndpointNetwork(a, false); n != "unix" || err != nil {
			t.Errorf("Unix %q: %s, %v", a, n, err)
		}
	}
	for _, a := range []string{"[::1]:443", "[fe80::1%eth0]:29900", "new-host.invalid:80", ":443", "localhost:8080"} {
		if n, err := EndpointNetwork(a, false); n != "tcp" || err != nil {
			t.Errorf("TCP %q: %s, %v", a, n, err)
		}
	}
	for _, a := range []string{"", "127.0.0.1", "::1", "[::1]", "localhost", "127.0.0.1:", "127.0.0.1:0", "[]:80", "bad host:80", "[::1]:65536"} {
		if _, err := EndpointNetwork(a, false); err == nil {
			t.Errorf("invalid target accepted: %q", a)
		}
	}
	if n, err := EndpointNetwork("127.0.0.1:0", true); n != "tcp" || err != nil {
		t.Fatalf("ephemeral listen: %s, %v", n, err)
	}
}

func TestStartupWarningsInFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "service.log")
	restore, err := RedirectLog(path)
	if err != nil {
		t.Fatal(err)
	}
	defer restore()
	c := BaseConfig{Key: strings.Repeat("local-key", 25), Crypt: "aes", Mode: "manual", Interval: 33, MTU: 1350, RateLimit: -1, QPP: true, QPPCount: 9}
	if _, err := c.PrepareTransport(""); err != nil {
		t.Fatal(err)
	}
	if c.Interval != 33 || c.RateLimit != 0 {
		t.Fatalf("manual mode or rate fallback changed")
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(b, []byte("falling back to 0")) || !bytes.Contains(b, []byte("QPPCount 9")) || bytes.Contains(b, []byte(c.Key)) {
		t.Fatal("missing warning or key disclosed")
	}
}

func TestQPPPrimeRecommendation(t *testing.T) {
	for _, count := range []int{8, 9, 11, 61, 65535} {
		warnings, err := ValidateQPPParams(count, strings.Repeat("a", 220))
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(strings.Join(warnings, " "), "prime") != (count == 8 || count == 9 || count == 65535) {
			t.Errorf("count=%d: %v", count, warnings)
		}
	}
}

func TestManualTuningMatchesKCP(t *testing.T) {
	for _, tc := range []struct{ requested, effective int }{
		{-1, 100}, {0, 10}, {1, 10}, {10, 10}, {33, 33}, {5000, 5000}, {5001, 5000},
	} {
		cfg := BaseConfig{Mode: "manual", Interval: tc.requested, NoDelay: -1, Resend: -1, NoCongestion: -1, Crypt: "aes", Key: "ephemeral-test-key", MTU: 1350}
		if _, err := cfg.PrepareTransport(""); err != nil {
			t.Fatal(err)
		}
		if cfg.Interval != tc.effective || cfg.NoDelay != 0 || cfg.Resend != 0 || cfg.NoCongestion != 0 {
			t.Fatalf("interval request %d gave %d, nodelay/resend/nc = %d/%d/%d", tc.requested, cfg.Interval, cfg.NoDelay, cfg.Resend, cfg.NoCongestion)
		}
	}
}
