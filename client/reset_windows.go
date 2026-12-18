package main

import (
	"net"
	"syscall"
	"unsafe"

	"golang.org/x/sys/windows"
)

var wsaPoll = windows.NewLazySystemDLL("ws2_32.dll").NewProc("WSAPoll")

// WSAPOLLFD in winsock2.h. SOCKET is pointer-sized on Windows.
type wsaPollFD struct {
	fd              windows.Handle
	events, revents int16
}

// SO_ERROR can stay zero after a reset with unread request data. A zero-time
// poll leaves that data intact. POLLHUP alone also occurs on a clean FIN.
func callerReset(c net.Conn) bool {
	sc, ok := c.(syscall.Conn)
	if !ok || wsaPoll.Find() != nil {
		return false
	}
	raw, err := sc.SyscallConn()
	if err != nil {
		return false
	}
	reset := false
	err = raw.Control(func(fd uintptr) {
		const (
			pollReadNormal = 0x0100 // POLLRDNORM
			pollError      = 0x0001 // POLLERR
		)
		p := wsaPollFD{fd: windows.Handle(fd), events: pollReadNormal}
		n, _, _ := wsaPoll.Call(uintptr(unsafe.Pointer(&p)), 1, 0)
		reset = n == 1 && p.revents&pollError != 0
	})
	return err == nil && reset
}
