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
	"encoding/json"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestBaseConfigApplyMode(t *testing.T) {
	tests := []struct {
		mode         string
		wantNoDelay  int
		wantInterval int
		wantResend   int
		wantNC       int
		wantFound    bool
	}{
		{"normal", 0, 40, 2, 1, true},
		{"fast", 0, 30, 2, 1, true},
		{"fast2", 1, 20, 2, 1, true},
		{"fast3", 1, 10, 2, 1, true},
		{"manual", 0, 0, 0, 0, false},  // unknown mode
		{"invalid", 0, 0, 0, 0, false}, // unknown mode
	}

	for _, tt := range tests {
		t.Run(tt.mode, func(t *testing.T) {
			cfg := &BaseConfig{Mode: tt.mode}
			found := cfg.ApplyMode()

			if found != tt.wantFound {
				t.Errorf("ApplyMode() returned %v, want %v", found, tt.wantFound)
			}

			if tt.wantFound {
				if cfg.NoDelay != tt.wantNoDelay {
					t.Errorf("NoDelay = %v, want %v", cfg.NoDelay, tt.wantNoDelay)
				}
				if cfg.Interval != tt.wantInterval {
					t.Errorf("Interval = %v, want %v", cfg.Interval, tt.wantInterval)
				}
				if cfg.Resend != tt.wantResend {
					t.Errorf("Resend = %v, want %v", cfg.Resend, tt.wantResend)
				}
				if cfg.NoCongestion != tt.wantNC {
					t.Errorf("NoCongestion = %v, want %v", cfg.NoCongestion, tt.wantNC)
				}
			}
		})
	}
}

func TestParseJSONConfig(t *testing.T) {
	// Create temp config file
	tmpfile, err := os.CreateTemp("", "config*.json")
	if err != nil {
		t.Fatal(err)
	}
	defer os.Remove(tmpfile.Name())

	testConfig := &BaseConfig{
		Key:       "testkey",
		Crypt:     "aes",
		Mode:      "fast",
		MTU:       1350,
		SndWnd:    128,
		RcvWnd:    512,
		KeepAlive: 10,
	}

	encoder := json.NewEncoder(tmpfile)
	if err := encoder.Encode(testConfig); err != nil {
		t.Fatal(err)
	}
	tmpfile.Close()

	// Test parsing
	loadedConfig := &BaseConfig{}
	if err := ParseJSONConfig(loadedConfig, tmpfile.Name()); err != nil {
		t.Fatalf("ParseJSONConfig failed: %v", err)
	}

	if loadedConfig.Key != testConfig.Key {
		t.Errorf("Key = %v, want %v", loadedConfig.Key, testConfig.Key)
	}
	if loadedConfig.Crypt != testConfig.Crypt {
		t.Errorf("Crypt = %v, want %v", loadedConfig.Crypt, testConfig.Crypt)
	}
	if loadedConfig.MTU != testConfig.MTU {
		t.Errorf("MTU = %v, want %v", loadedConfig.MTU, testConfig.MTU)
	}
}

func TestParseJSONConfigMissingFile(t *testing.T) {
	cfg := &BaseConfig{}
	err := ParseJSONConfig(cfg, "/nonexistent/path/config.json")
	if err == nil {
		t.Error("ParseJSONConfig should fail for missing file")
	}
}

func TestParseJSONConfigRequiresObject(t *testing.T) {
	for _, input := range []string{" \tnull\r\n", "[]", `"example-secret"`, "true", "42"} {
		path := t.TempDir() + "/config.json"
		if err := os.WriteFile(path, []byte(input), 0600); err != nil {
			t.Fatal(err)
		}
		config := BaseConfig{MTU: 1350}
		err := ParseJSONConfig(&config, path)
		if err == nil || !strings.Contains(err.Error(), "expected an object") || strings.Contains(err.Error(), "example-secret") {
			t.Fatalf("unexpected error for non-object config: %v", err)
		}
		if config.MTU != 1350 {
			t.Fatal("non-object config changed defaults")
		}
	}
}

func TestParseJSONConfigRejectsInvalidUTF8(t *testing.T) {
	for _, input := range []string{
		"{\"mtu\":1400,\"key\":\"example-secret\xff\"}",
		"{\"key\":\"example-secret\",\"unknown\":\"\xe2\x82\"}",
		"{\"key\":\"example-secret\",\"\x80\":true}",
	} {
		path := t.TempDir() + "/config.json"
		if err := os.WriteFile(path, []byte(input), 0600); err != nil {
			t.Fatal(err)
		}
		config := BaseConfig{MTU: 1350}
		err := ParseJSONConfig(&config, path)
		if err == nil || !strings.Contains(err.Error(), "invalid UTF-8") || strings.Contains(err.Error(), "example-secret") {
			t.Fatalf("unexpected error for invalid UTF-8: %v", err)
		}
		if config.MTU != 1350 || config.Key != "" {
			t.Fatal("invalid UTF-8 config partially applied")
		}
	}
}

func TestConfigUnicodeEscapes(t *testing.T) {
	path := t.TempDir() + "/config.json"
	for _, parse := range []func(any, string) error{ParseJSONConfig, ParseStartupConfig} {
		for _, input := range []string{
			`{"mtu":1400,"key":"private\ud800"}`,
			`{"key":"private\uDFFF"}`,
			`{"key":"\ud800\ud800"}`,
			`{"key":"\ud800\\udc00"}`,
			`{"key":"\\\ud800"}`,
			`{"\ud800":"\udc00"}`,
			`{"key":"\uD800\uDC00\uDC00"}`,
		} {
			if err := os.WriteFile(path, []byte(input), 0600); err != nil {
				t.Fatal(err)
			}
			cfg := BaseConfig{MTU: 1350}
			err := parse(&cfg, path)
			if err == nil || !strings.Contains(err.Error(), "unpaired UTF-16 surrogate") ||
				strings.Contains(err.Error(), "private") || cfg != (BaseConfig{MTU: 1350}) {
				t.Fatalf("bad escape handled incorrectly: %s, error %v", input, err)
			}
		}
		const valid = `{"\u006bey":"\\ud800\uD800\udc00\udbff\uDFFF\uFFFD\u4E2D"}`
		if err := os.WriteFile(path, []byte(valid), 0600); err != nil {
			t.Fatal(err)
		}
		var cfg BaseConfig
		if err := parse(&cfg, path); err != nil || cfg.Key != "\\ud800\U00010000\U0010ffff\ufffd中" {
			t.Fatalf("valid escape sequence changed: %q, %v", cfg.Key, err)
		}
	}
}

func TestParseJSONConfigPreservesUnicodeAndDefaults(t *testing.T) {
	path := t.TempDir() + "/config.json"
	key := strings.Repeat("测试🔑", 1024) + "\ufffd"
	input := " \n\t" + `{"unknown":{"future":true},"key":"` + key + `","mtu":1400}` + "\r\n"
	if err := os.WriteFile(path, []byte(input), 0600); err != nil {
		t.Fatal(err)
	}
	config := BaseConfig{Mode: "fast", MTU: 1350}
	if err := ParseJSONConfig(&config, path); err != nil {
		t.Fatal(err)
	}
	if config.Key != key || config.Mode != "fast" || config.MTU != 1400 {
		t.Fatal("valid Unicode or configuration overrides did not round-trip")
	}
}

func TestParseJSONConfigUTF8BOM(t *testing.T) {
	path := t.TempDir() + "/config.json"
	const bom = "\xef\xbb\xbf"
	const doc = `{"key":"` + bom + `测试"}`
	for _, prefix := range []string{bom, bom + bom, " " + bom} {
		if err := os.WriteFile(path, []byte(prefix+doc), 0600); err != nil {
			t.Fatal(err)
		}
		var cfg BaseConfig
		err := ParseJSONConfig(&cfg, path)
		if prefix == bom {
			if err != nil || cfg.Key != bom+"测试" {
				t.Fatalf("failed to strip only the initial BOM: %v", err)
			}
		} else if err == nil {
			t.Fatal("accepted duplicate or misplaced BOM")
		}
	}
}

func TestParseJSONConfigRejectsTrailingContent(t *testing.T) {
	for _, content := range []string{
		"{\"mtu\":1350} {\"key\":\"ignored\"}",
		"{\"mtu\":1350} trailing garbage",
	} {
		t.Run(content, func(t *testing.T) {
			path := t.TempDir() + "/config.json"
			if err := os.WriteFile(path, []byte(content), 0600); err != nil {
				t.Fatal(err)
			}
			if err := ParseJSONConfig(&BaseConfig{}, path); err == nil {
				t.Fatal("expected trailing JSON to be rejected")
			}
		})
	}
}

func TestParseJSONConfigAllowsTrailingWhitespace(t *testing.T) {
	path := t.TempDir() + "/config.json"
	if err := os.WriteFile(path, []byte("{\"mtu\":1350}  \n\t"), 0600); err != nil {
		t.Fatal(err)
	}
	var config BaseConfig
	if err := ParseJSONConfig(&config, path); err != nil {
		t.Fatal(err)
	}
	if config.MTU != 1350 {
		t.Fatalf("unexpected MTU %d", config.MTU)
	}
}

func TestValidateCloseWaitBounds(t *testing.T) {
	for _, seconds := range []int{0, 1, 30} {
		if err := ValidateCloseWait(seconds); err != nil {
			t.Fatalf("%d: %v", seconds, err)
		}
	}
	if err := ValidateCloseWait(-1); err == nil {
		t.Fatal("negative closewait accepted")
	}
	if strconv.IntSize == 64 {
		max := int64((1<<63 - 1) / time.Second)
		if err := ValidateCloseWait(int(max)); err != nil {
			t.Fatal(err)
		}
		if err := ValidateCloseWait(int(max + 1)); err == nil {
			t.Fatal("overflowing closewait accepted")
		}
	}
}

func TestStartupConfigAmbiguousFields(t *testing.T) {
	path := t.TempDir() + "/config.json"
	for _, input := range []string{
		`{"ratelimit":1048576,"ratelimit":null}`,
		`{"RateLimit":123,"RATELIMIT":0}`,
		`{"sndwnd":37,"SndWnd":null}`,
		`{"sndwnd":37,"\u0073ndwnd":44}`,
		`{"sndwnd":37,"\u017fndwnd":44}`,
		`{"key":"private","KEY":"secret"}`,
		`{"ratelimit":null}`, `{"sndwnd":null}`,
	} {
		if err := os.WriteFile(path, []byte(input), 0600); err != nil {
			t.Fatal(err)
		}
		var cfg BaseConfig
		err := ParseStartupConfig(&cfg, path)
		if err == nil || strings.Contains(err.Error(), "private") || strings.Contains(err.Error(), "secret") {
			t.Fatalf("ambiguous config was accepted or disclosed a value: %v", err)
		}
	}
}

func TestStartupConfigSendOverrides(t *testing.T) {
	path := t.TempDir() + "/config.json"
	for _, tc := range []struct {
		input     string
		pre, want BaseConfig
	}{
		{`{}`, BaseConfig{SndWnd: 128}, BaseConfig{SndWnd: 128}},
		{`{"SnDwNd":128}`, BaseConfig{SndWnd: 128}, BaseConfig{SndWnd: 128, ManualWindow: true}},
		{`{"rateLimit":0}`, BaseConfig{ManualWindow: true, RateLimit: 42}, BaseConfig{ManualRate: true, ManualWindow: true}},
		{`{"sndwnd":0}`, BaseConfig{ManualRate: true, RateLimit: 37}, BaseConfig{ManualRate: true, ManualWindow: true, RateLimit: 37}},
		{`{"sndwnd":37,"ratelimit":1048576}`, BaseConfig{}, BaseConfig{SndWnd: 37, RateLimit: 1048576, ManualWindow: true, ManualRate: true}},
	} {
		if err := os.WriteFile(path, []byte(tc.input), 0600); err != nil {
			t.Fatal(err)
		}
		cfg := tc.pre
		if err := ParseStartupConfig(&cfg, path); err != nil || cfg != tc.want {
			t.Errorf("%s: %+v, %v", tc.input, cfg, err)
		}
	}
}
