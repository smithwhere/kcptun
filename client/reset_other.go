//go:build !linux && !darwin && !freebsd && !windows

package main

import "net"

// Platforms without a supported socket probe retain the original timeout.
func callerReset(net.Conn) bool { return false }
