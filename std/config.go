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
	"log"
	"net"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// BaseConfig contains shared configuration fields between client and server.
// Embedding this struct reduces code duplication and ensures consistency.
type BaseConfig struct {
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
	V1Window     bool   `json:"v1window"`
	ReorderWait  int    `json:"reorderwait"`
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

// ResolveTransport validates the user's choices before starting either endpoint.
// Keep ApplyMode available for callers that only want a preset lookup.
func (c *BaseConfig) ResolveTransport() error {
	if c.ReorderWait < 0 || c.ReorderWait > 20 {
		return fmt.Errorf("reorderwait must be between 0 and 20 ms")
	}
	if c.V1Window && c.SmuxVer != 1 {
		return fmt.Errorf("v1window requires smuxver 1")
	}
	if _, ok := cryptMethods[c.Crypt]; !ok && c.Crypt != "aes" {
		return fmt.Errorf("unknown crypt %q", c.Crypt)
	}
	if c.ApplyMode() {
		return nil
	}
	if c.Mode != "manual" {
		return fmt.Errorf("unknown mode %q", c.Mode)
	}
	if c.NoDelay < 0 || c.NoDelay > 1 || c.NoCongestion < 0 || c.NoCongestion > 1 {
		return fmt.Errorf("manual nodelay and nc must be 0 or 1")
	}
	if c.Resend < 0 || c.Resend > 1<<31-1 {
		return fmt.Errorf("manual resend must be between 0 and 2147483647")
	}
	if c.Interval < 0 {
		return fmt.Errorf("manual interval must be nonnegative")
	}
	if effective := max(10, min(5000, c.Interval)); effective != c.Interval {
		log.Printf("manual interval adjusted from %d to %d ms", c.Interval, effective)
		c.Interval = effective
	}
	return nil
}

// The decoder already checked JSON syntax. Reject isolated UTF-16 code
// units before decoding, without rejecting a literal replacement character
// or treating an escaped backslash as the start of a Unicode escape.
func validateSurrogates(data []byte) error {
	for i := 0; i < len(data); i++ {
		if data[i] != '\\' {
			continue
		}
		i++
		if i >= len(data) || data[i] != 'u' {
			continue
		}
		if i+5 > len(data) {
			return fmt.Errorf("incomplete Unicode escape")
		}
		v, err := strconv.ParseUint(string(data[i+1:i+5]), 16, 16)
		if err != nil {
			return fmt.Errorf("invalid Unicode escape")
		}
		i += 4
		if v < 0xd800 || v > 0xdfff {
			continue
		}
		if v >= 0xdc00 || i+7 > len(data) || data[i+1] != '\\' || data[i+2] != 'u' {
			return fmt.Errorf("unpaired Unicode surrogate at byte %d", i-4)
		}
		lo, err := strconv.ParseUint(string(data[i+3:i+7]), 16, 16)
		if err != nil || lo < 0xdc00 || lo > 0xdfff {
			return fmt.Errorf("unpaired Unicode surrogate at byte %d", i-4)
		}
		i += 6
	}
	return nil
}

// Check the decoder's raw value before encoding/json can silently replace
// invalid bytes in a key or accept null while leaving all defaults in place.
type configObject struct{ dst any }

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
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	err := decoder.Decode(c.dst)
	if err != nil && strings.HasPrefix(err.Error(), "json: unknown field ") {
		// Forward-compatible configuration files may include options for a
		// newer peer. Diagnose the mismatch and still check all field types.
		log.Printf("warning: %v", err)
		return json.Unmarshal(data, c.dst)
	}
	return err
}

// ParseJSONConfig loads one UTF-8 JSON object, optionally prefixed by a BOM.
func ParseJSONConfig(config interface{}, path string) error {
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
	if err := decoder.Decode(&configObject{dst: config}); err != nil {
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

// StreamNetwork validates local TCP listeners and forwarding targets without
// resolving hostnames. Explicit paths can contain colons or look like IPs.
func StreamNetwork(addr string) (string, error) {
	if strings.TrimSpace(addr) == "" {
		return "", fmt.Errorf("empty address")
	}
	if strings.ContainsAny(addr, "/\\") || strings.HasPrefix(addr, "@") {
		return "unix", nil
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		_, ipErr := netip.ParseAddr(addr)
		if ipErr == nil || strings.ContainsAny(addr, "[]:") || strings.EqualFold(addr, "localhost") {
			return "", fmt.Errorf("expected host:port or Unix socket path: %w", err)
		}
		// Preserve bare relative Unix socket names.
		return "unix", nil
	}
	if port == "" || strings.ContainsAny(host, " \t\r\n") {
		return "", fmt.Errorf("invalid TCP address %q", addr)
	}
	// Keep named services valid, but reject out-of-range numeric ports.
	if port[0] >= '0' && port[0] <= '9' || port[0] == '-' || port[0] == '+' {
		if _, err := strconv.ParseUint(port, 10, 16); err != nil {
			return "", fmt.Errorf("invalid TCP port %q", port)
		}
	}
	return "tcp", nil
}

// OpenLog keeps errors returned by the CLI action in the requested file
// before restoring the process logger for the outer error handler.
func OpenLog(path string) (func(*error), error) {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0666)
	if err != nil {
		return nil, err
	}
	previous := log.Writer()
	log.SetOutput(f)
	return func(runErr *error) {
		if *runErr != nil {
			log.Printf("%+v", *runErr)
		}
		log.SetOutput(previous)
		f.Close()
	}, nil
}
