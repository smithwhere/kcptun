//go:build !linux

package std

// Socket buffer accounting differs across platforms.
func reportSocketBuffers(socketBufferTarget, int) {}
