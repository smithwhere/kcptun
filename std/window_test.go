package std

import (
	"math"
	"strings"
	"testing"
)

func TestValidateWindows(t *testing.T) {
	for _, tt := range []struct {
		send, receive int64
		badField      string
	}{
		{0, 0, ""},
		{128, 512, ""},
		{0, math.MaxUint16, ""},
		{math.MaxInt32, 0, ""},
		{math.MaxUint32, math.MaxUint16, ""},
		{-1, 512, "sndwnd"},
		{128, -1, "rcvwnd"},
		{128, math.MaxUint16 + 1, "rcvwnd"},
		{math.MaxUint32 + 1, 512, "sndwnd"},
		{math.MaxInt64, 512, "sndwnd"},
	} {
		if tt.send > math.MaxInt {
			continue // Values outside int range fail during flag or JSON parsing.
		}
		err := ValidateWindows(int(tt.send), int(tt.receive))
		if tt.badField == "" {
			if err != nil {
				t.Errorf("ValidateWindows(%d, %d): %v", tt.send, tt.receive, err)
			}
		} else if err == nil || !strings.Contains(err.Error(), tt.badField) {
			t.Errorf("ValidateWindows(%d, %d) = %v, want error for %s", tt.send, tt.receive, err, tt.badField)
		}
	}
}
