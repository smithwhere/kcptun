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
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"
	"unicode/utf8"
)

// BaseConfig contains shared configuration fields between client and server.
// Embedding this struct reduces code duplication and ensures consistency.
type BaseConfig struct {
	// Explicit zeroes (including --ratelimit 0) must survive JSON overlays.
	ManualWindow bool   `json:"-"`
	ManualRate   bool   `json:"-"`
	Key          string `json:"key"`
	Crypt        string `json:"crypt"`
	Mode         string `json:"mode"`
	MTU          int    `json:"mtu"`
	RateLimit    int64  `json:"ratelimit"`
	SndWnd       int    `json:"sndwnd"`
	RcvWnd       int    `json:"rcvwnd"`
	DataShard    int    `json:"datashard"`
	ParityShard  int    `json:"parityshard"`
	DSCP         int    `json:"dscp"`
	NoComp       bool   `json:"nocomp"`
	AckNodelay   bool   `json:"acknodelay"`
	NoDelay      int    `json:"nodelay"`
	Interval     int    `json:"interval"`
	Resend       int    `json:"resend"`
	NoCongestion int    `json:"nc"`
	SockBuf      int    `json:"sockbuf"`
	SmuxVer      int    `json:"smuxver"`
	SmuxBuf      int    `json:"smuxbuf"`
	FrameSize    int    `json:"framesize"`
	StreamBuf    int    `json:"streambuf"`
	KeepAlive    int    `json:"keepalive"`
	Log          string `json:"log"`
	SnmpLog      string `json:"snmplog"`
	SnmpPeriod   int    `json:"snmpperiod"`
	Quiet        bool   `json:"quiet"`
	TCP          bool   `json:"tcp"`
	Pprof        bool   `json:"pprof"`
	QPP          bool   `json:"qpp"`
	QPPCount     int    `json:"qpp-count"`
	CloseWait    int    `json:"closewait"`
}

// ModeParams contains the KCP parameters for different transmission modes.
type ModeParams struct {
	NoDelay      int
	Interval     int
	Resend       int
	NoCongestion int
}

// PredefinedModes maps mode names to their KCP parameters.
// Using a map simplifies mode selection and makes adding new modes easier.
var PredefinedModes = map[string]ModeParams{
	"normal": {0, 40, 2, 1},
	"fast":   {0, 30, 2, 1},
	"fast2":  {1, 20, 2, 1},
	"fast3":  {1, 10, 2, 1},
}

// ApplyMode sets the KCP parameters based on the mode name.
// Returns true if the mode was found and applied.
func (c *BaseConfig) ApplyMode() bool {
	if params, ok := PredefinedModes[c.Mode]; ok {
		c.NoDelay = params.NoDelay
		c.Interval = params.Interval
		c.Resend = params.Resend
		c.NoCongestion = params.NoCongestion
		return true
	}
	return false
}

// Decode into the typed configuration first so unknown names and type errors
// retain their usual diagnostics. A successful strict decode bounds the list
// of distinct names. Use the same case folding as encoding/json, including
// escaped names and Unicode equivalents, without exposing any values.
func startupFields(data []byte) (window, rate bool, err error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	if _, err = dec.Token(); err != nil { // opening brace
		return false, false, err
	}
	var seen []string
	var value json.RawMessage
	for dec.More() {
		token, err := dec.Token()
		if err != nil {
			return false, false, err
		}
		name := token.(string) // already decoded as a JSON object
		for _, prev := range seen {
			if strings.EqualFold(prev, name) {
				return false, false, fmt.Errorf("duplicate JSON field %q", name)
			}
		}
		seen = append(seen, name)
		if err := dec.Decode(&value); err != nil {
			return false, false, err
		}
		switch {
		case strings.EqualFold(name, "sndwnd"):
			window = true
		case strings.EqualFold(name, "ratelimit"):
			rate = true
		default:
			continue
		}
		if bytes.Equal(value, []byte("null")) {
			return false, false, fmt.Errorf("JSON field %q cannot be null, omit it to keep the existing setting", name)
		}
	}
	return window, rate, nil
}

func (c *BaseConfig) recordSendOptions(window, rate bool) {
	c.ManualWindow = c.ManualWindow || window
	c.ManualRate = c.ManualRate || rate
}

// encoding/json checks escape syntax before calling UnmarshalJSON, but it
// replaces unpaired UTF-16 escapes. Check them before decoding any fields.
func validateSurrogates(data []byte) error {
	unit := func(i int) rune {
		if i+6 > len(data) || data[i] != '\\' || data[i+1] != 'u' {
			return -1
		}
		n, _ := strconv.ParseUint(string(data[i+2:i+6]), 16, 16)
		return rune(n)
	}
	for i := 0; i < len(data); i++ {
		if data[i] != '\\' {
			continue
		}
		high := unit(i)
		if !utf16.IsSurrogate(high) {
			i++ // Skip the escaped byte, including a literal backslash.
			continue
		}
		if utf16.DecodeRune(high, unit(i+6)) == utf8.RuneError {
			return fmt.Errorf("invalid JSON config: unpaired UTF-16 surrogate at byte %d", i+1)
		}
		i += 11 // Skip both six-byte escapes.
	}
	return nil
}

// Check the decoder's raw value before encoding/json can silently replace
// invalid bytes in a key or accept null while leaving all defaults in place.
type configObject struct {
	dst    any
	strict bool
}

func (c configObject) UnmarshalJSON(data []byte) error {
	if len(data) == 0 || data[0] != '{' {
		return fmt.Errorf("invalid JSON config: expected an object")
	}
	if !utf8.Valid(data) {
		return fmt.Errorf("invalid JSON config: invalid UTF-8")
	}
	if err := validateSurrogates(data); err != nil {
		return err
	}
	if c.strict {
		decoder := json.NewDecoder(bytes.NewReader(data))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(c.dst); err != nil {
			return err
		}
		window, rate, err := startupFields(data)
		if err != nil {
			return err
		}
		if target, ok := c.dst.(interface{ recordSendOptions(bool, bool) }); ok {
			target.recordSendOptions(window, rate)
		}
		return nil
	}
	return json.Unmarshal(data, c.dst)
}

// ParseJSONConfig loads one UTF-8 JSON object, optionally prefixed by a BOM.
func ParseJSONConfig(config interface{}, path string) error {
	return parseJSONConfig(config, path, false)
}

// ParseStartupConfig rejects misspelled fields in executable configuration.
// ParseJSONConfig remains permissive for callers reading extended objects.
func ParseStartupConfig(config any, path string) error {
	return parseJSONConfig(config, path, true)
}

func parseJSONConfig(config any, path string, strict bool) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()

	reader := bufio.NewReader(file)
	const bom = "\xef\xbb\xbf"
	if prefix, _ := reader.Peek(len(bom)); string(prefix) == bom {
		reader.Discard(len(bom))
	}
	decoder := json.NewDecoder(reader)
	if err := decoder.Decode(&configObject{dst: config, strict: strict}); err != nil {
		return err
	}

	// Reject concatenated JSON values and trailing garbage rather than
	// silently starting the tunnel with only the first value applied.
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return fmt.Errorf("invalid JSON config: multiple JSON values")
		}
		return err
	}
	return nil
}

// ValidateCloseWait prevents negative delays and duration overflow.
func ValidateCloseWait(seconds int) error {
	const maxSeconds = int64((1<<63 - 1) / time.Second)
	if seconds < 0 || int64(seconds) > maxSeconds {
		return fmt.Errorf("closewait must be between 0 and %d seconds", maxSeconds)
	}
	return nil
}
