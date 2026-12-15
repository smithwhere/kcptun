//go:build !linux && !darwin && !freebsd && !windows

package std

// Socket buffer accounting differs across platforms.
func reportSocketBuffers(socketBufferTarget, int) int { return 0 }
