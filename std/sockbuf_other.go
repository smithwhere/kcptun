//go:build !linux

package std

// Socket buffer accounting differs across platforms.
func reportSocketBuffers(socketBufferTarget, int) {}

// ClientSocketDefault keeps the usual request on non-Linux systems.
func ClientSocketDefault() int { return DefaultClientSockBuf }
