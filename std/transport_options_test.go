package std

import (
	"encoding/json"
	"testing"
)

func TestConfigSurrogatePairs(t *testing.T) {
	for _, test := range []struct {
		input string
		ok    bool
	}{
		{`{"key":"\uD800"}`, false},
		{`{"key":"\uDC00"}`, false},
		{`{"key":"\uD800\u0041"}`, false},
		{`{"key":"\uD83D\uDE03"}`, true},
		{`{"key":"\\uD800"}`, true},
		{`{"key":"\ufffd"}`, true},
	} {
		var cfg BaseConfig
		err := json.Unmarshal([]byte(test.input), &configObject{dst: &cfg})
		if (err == nil) != test.ok {
			t.Errorf("%s: %v", test.input, err)
		}
	}
}

func TestManualOptionsMatchEffectiveKCP(t *testing.T) {
	for _, pair := range [][2]int{{1, 10}, {10, 10}, {25, 25}, {6000, 5000}} {
		cfg := BaseConfig{Crypt: "aes", Mode: "manual", Interval: pair[0]}
		if err := cfg.ResolveTransport(); err != nil || cfg.Interval != pair[1] {
			t.Fatalf("interval %d: got %d (%v)", pair[0], cfg.Interval, err)
		}
	}
	for _, cfg := range []BaseConfig{
		{Crypt: "aes", Mode: "fast33"},
		{Crypt: "aes-typo", Mode: "fast3"},
		{Crypt: "aes", Mode: "manual", Resend: -1},
	} {
		if cfg.ResolveTransport() == nil {
			t.Fatal("accepted unknown transport setting")
		}
	}
}
