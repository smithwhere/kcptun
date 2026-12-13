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
	"net"
	"strconv"
	"strings"
	"unicode"

	"github.com/pkg/errors"
)

type MultiPort struct {
	Host    string
	MinPort uint64
	MaxPort uint64
}

// ParseMultiPort parses a multiport listener or dialer address.
func ParseMultiPort(addr string) (*MultiPort, error) {
	bareHost, portSpec, err := net.SplitHostPort(addr)
	if err != nil || portSpec == "" || strings.IndexFunc(bareHost, unicode.IsSpace) >= 0 {
		return nil, errors.Errorf("malformed address:%v", addr)
	}

	// Callers append a selected port directly, so retain IPv6 brackets and zones.
	host := addr[:len(addr)-len(portSpec)-1]
	if host == "[]" {
		return nil, errors.Errorf("malformed address:%v", addr)
	}

	parts := strings.Split(portSpec, "-")
	if len(parts) < 1 || len(parts) > 2 || parts[0] == "" || (len(parts) == 2 && parts[1] == "") {
		return nil, errors.Errorf("malformed address:%v", addr)
	}

	parsePort := func(value string) (uint64, error) {
		port, err := strconv.ParseUint(value, 10, 16)
		if err != nil || port == 0 {
			return 0, errors.Errorf("invalid port range specified: %v", addr)
		}
		return port, nil
	}

	minPort, err := parsePort(parts[0])
	if err != nil {
		return nil, err
	}
	maxPort := minPort
	if len(parts) == 2 {
		maxPort, err = parsePort(parts[1])
		if err != nil {
			return nil, err
		}
	}

	if minPort > maxPort {
		return nil, errors.Errorf("invalid port range specified: minport:%v -> maxport %v", minPort, maxPort)
	}

	return &MultiPort{Host: host, MinPort: minPort, MaxPort: maxPort}, nil

}
