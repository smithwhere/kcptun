package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestParseJSONConfigSuccess(t *testing.T) {
	path := writeTempConfig(t, `{"listen":"0.0.0.0:29900","target":"127.0.0.1:4000","key":"secret","mtu":1350,"acknodelay":true,"closewait":17}`)

	var cfg Config
	if err := parseJSONConfig(&cfg, path); err != nil {
		t.Fatalf("parseJSONConfig returned error: %v", err)
	}

	if cfg.Listen != "0.0.0.0:29900" || cfg.Target != "127.0.0.1:4000" {
		t.Fatalf("unexpected addresses: %+v", cfg)
	}

	if cfg.Key != "secret" {
		t.Fatalf("expected key to be populated")
	}

	if cfg.MTU != 1350 || !cfg.AckNodelay || cfg.CloseWait != 17 {
		t.Fatalf("unexpected numeric or boolean fields: %+v", cfg)
	}
}

func TestParseJSONConfigLegacyConn(t *testing.T) {
	path := writeTempConfig(t, `{"listen":":29900-29902","conn":10}`)
	var cfg Config
	if err := parseJSONConfig(&cfg, path); err != nil {
		t.Fatal(err)
	}
	if cfg.Conn != 10 || cfg.Listen != ":29900-29902" {
		t.Fatalf("got conn=%d listen=%q", cfg.Conn, cfg.Listen)
	}

	for _, data := range []string{
		`{"conn":10,"con":1}`,
		`{"conn":10,"Conn":2}`,
		`{"conn":"10"}`,
	} {
		if err := parseJSONConfig(&Config{}, writeTempConfig(t, data)); err == nil {
			t.Errorf("accepted invalid server config %s", data)
		}
	}
}

func TestParseJSONConfigMissingFile(t *testing.T) {
	var cfg Config
	missing := filepath.Join(t.TempDir(), "missing.json")
	if err := parseJSONConfig(&cfg, missing); err == nil {
		t.Fatalf("parseJSONConfig expected error for missing file")
	}
}

func writeTempConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("failed to write temp config: %v", err)
	}
	return path
}

func TestServerExamplePreservesSendSettings(t *testing.T) {
	var cfg Config
	cfg.SndWnd, cfg.RateLimit = 256, 1<<20
	if err := parseJSONConfig(&cfg, "../dist/server.json.example"); err != nil {
		t.Fatal(err)
	}
	if cfg.SndWnd != 256 || cfg.RateLimit != 1<<20 {
		t.Fatal("server example overrides the configured window or rate")
	}
}
