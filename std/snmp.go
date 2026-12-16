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
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"time"

	kcp "github.com/smithwhere/kcptun/internal/kcp"
)

func SnmpLogger(path string, interval int) {
	if path == "" || interval <= 0 {
		return
	}
	if err := ValidateSnmpPeriod(path, interval); err != nil {
		log.Println(err)
		return
	}
	ticker := time.NewTicker(time.Duration(interval) * time.Second)
	defer ticker.Stop()
	for range ticker.C {
		if err := writeSnmpRecord(path); err != nil {
			log.Println("snmp logger:", err)
			// Continue logging even if one write fails
		}
	}
}

var errSnmpHeader = errors.New("incompatible SNMP CSV header")

func writeSnmpRecord(path string) error {
	now := time.Now()
	logdir, logfile := filepath.Split(path)
	name := logdir + now.Format(logfile)
	header := append([]string{"Unix"}, kcp.DefaultSnmp.Header()...)
	row := append([]string{strconv.FormatInt(now.Unix(), 10)}, kcp.DefaultSnmp.ToSlice()...)
	// A second upgrade may already have both historical CSV headers.
	for _, suffix := range []string{"", ".v2", ".v3"} {
		if err := appendSnmpRecord(name+suffix, header, row); !errors.Is(err, errSnmpHeader) {
			return err
		}
	}
	return errSnmpHeader
}

func appendSnmpRecord(name string, header, row []string) error {
	f, err := os.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0666)
	if err != nil {
		return err
	}
	defer f.Close()

	stat, err := f.Stat()
	if err != nil {
		return err
	}
	w := csv.NewWriter(f)
	if stat.Size() == 0 {
		if err := w.Write(header); err != nil {
			return err
		}
	} else {
		existing, err := csv.NewReader(io.LimitReader(f, 4096)).Read()
		if err != nil {
			return fmt.Errorf("read SNMP header %s: %w", name, err)
		}
		if !slices.Equal(existing, header) {
			return fmt.Errorf("%s: %w", name, errSnmpHeader)
		}

		// A valid CSV may end without a newline. Check only the final byte
		// after validating the header so legacy files remain untouched.
		var last [1]byte
		if _, err := f.ReadAt(last[:], stat.Size()-1); err != nil {
			return fmt.Errorf("read SNMP file tail %s: %w", name, err)
		}
		if last[0] != '\n' {
			// A zero-field record buffers just the missing line terminator.
			if err := w.Write(nil); err != nil {
				return err
			}
		}
	}
	if err := w.Write(row); err != nil {
		return err
	}
	w.Flush()
	return w.Error()
}

// ValidateSnmpPeriod checks the conversion to nanoseconds before starting a ticker.
// Empty paths and nonpositive intervals retain the existing disabled behavior.
func ValidateSnmpPeriod(path string, interval int) error {
	if path != "" && int64(interval) > int64((1<<63-1)/time.Second) {
		return fmt.Errorf("snmpperiod exceeds duration range")
	}
	return nil
}
