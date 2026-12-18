package std

import (
	"bytes"
	"encoding/json"
	"errors"
	"log"
	"os"
	"strings"
	"testing"
)

func TestStreamNetwork(t *testing.T) {
	for _, addr := range []string{"127.0.0.1", "::1", "fe80::1%lo", "[::1]", "localhost", "127.0.0.1:", "localhost:65536", "bad host:1234", "", "127.0.0.1:-1"} {
		if kind, err := StreamNetwork(addr); err == nil {
			t.Errorf("accepted %q as %s", addr, kind)
		}
	}
	for network, addrs := range map[string][]string{"unix": {"./127.0.0.1", "@named", "/tmp/test:1", "plain.sock", "relative"}, "tcp": {":0", "[::1]:443", "host:80", "localhost:http"}} {
		for _, addr := range addrs {
			if n, err := StreamNetwork(addr); err != nil || n != network {
				t.Errorf("address %q -> %s %v", addr, n, err)
			}
		}
	}
}

func TestTransportChoices(t *testing.T) {
	for _, cfg := range []BaseConfig{
		{Mode: "fast33", Crypt: "aes"},
		{Mode: "fast", Crypt: "aes-typo"},
		{Mode: "manual", Crypt: "aes", NoDelay: 2},
		{Mode: "manual", Crypt: "sm4", Resend: -1},
		{Mode: "manual", Crypt: "sm4", NoCongestion: 3},
		{Mode: "manual", Crypt: "sm4", Interval: -1},
		{Mode: "normal", Crypt: "aes", ReorderWait: 21},
		{Mode: "fast3", Crypt: "sm4", SmuxVer: 2, V1Window: true},
	} {
		if err := cfg.ResolveTransport(); err == nil {
			t.Errorf("accepted invalid %+v", cfg)
		}
	}
	for input, want := range map[int]int{0: 10, 1: 10, 23: 23, 6000: 5000} {
		cfg := BaseConfig{Mode: "manual", Crypt: "sm4", Interval: input}
		if err := cfg.ResolveTransport(); err != nil || cfg.Interval != want {
			t.Errorf("interval %d -> %d, %v", input, cfg.Interval, err)
		}
	}
}

func TestConfigTyposAndSurrogates(t *testing.T) {
	var logbuf bytes.Buffer
	saved := log.Writer()
	defer log.SetOutput(saved)
	log.SetOutput(&logbuf)
	var dst BaseConfig
	for _, s := range []string{`{"key":"\ud800"}`, `{"key":"\udc00"}`, `{"key":"\ud800\u3000"}`, `{"sndwn":77,"sndwnd":"bad"}`} {
		if err := json.Unmarshal([]byte(s), &configObject{&dst}); err == nil {
			t.Errorf("accepted %s", s)
		}
	}
	logbuf.Reset()
	if err := json.Unmarshal([]byte(`{"key":"\ud83d\udd11\\ud800","sndwn":8192,"sndwnd":128}`), &configObject{&dst}); err != nil {
		t.Fatal(err)
	}
	if dst.Key != "🔑\\ud800" || dst.SndWnd != 128 || !strings.Contains(logbuf.String(), "sndwn") || strings.Contains(logbuf.String(), "8192") {
		t.Fatalf("invalid parse or warning %q", logbuf.String())
	}
}

func TestOpenLogRetainsReturnedFailure(t *testing.T) {
	file := t.TempDir() + "/startup.log"
	previous := log.Writer()
	finish, err := OpenLog(file)
	if err != nil {
		t.Fatal(err)
	}
	err = errors.New("test bind error")
	finish(&err)
	data, err := os.ReadFile(file)
	if err != nil || !bytes.Contains(data, []byte("test bind error")) || log.Writer() != previous {
		t.Fatalf("startup log %q: %v", data, err)
	}
}
