package std

import (
	"fmt"
	"math"
)

// ValidateWindows keeps KCP's zero-value defaults. The send window is stored
// as uint32 and compared with int queue lengths. The available receive window
// is advertised as uint16, so 65536 would signal a closed window when empty.
func ValidateWindows(sndWnd, rcvWnd int) error {
	const maxSend = min(math.MaxInt, math.MaxUint32)
	if sndWnd < 0 || sndWnd > maxSend {
		return fmt.Errorf("sndwnd must be between 0 and %d", maxSend)
	}
	if rcvWnd < 0 || rcvWnd > math.MaxUint16 {
		return fmt.Errorf("rcvwnd must be between 0 and %d", math.MaxUint16)
	}
	return nil
}
