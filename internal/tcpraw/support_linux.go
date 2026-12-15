package tcpraw

import (
	"fmt"
	"net/netip"
	"os/exec"

	"golang.org/x/sys/unix"
)

// CheckSupport checks local prerequisites only. DNS resolution and connection
// attempts stay in the cancellable dial path.
func CheckSupport(host string) error {
	if err := checkCommands(host, exec.LookPath); err != nil {
		return err
	}
	hdr := unix.CapUserHeader{Version: unix.LINUX_CAPABILITY_VERSION_3}
	var data [2]unix.CapUserData
	if err := unix.Capget(&hdr, &data[0]); err != nil {
		return fmt.Errorf("check network capabilities: %w", err)
	}
	const required = 1<<unix.CAP_NET_RAW | 1<<unix.CAP_NET_ADMIN
	if data[0].Effective&required != required {
		return fmt.Errorf("requires CAP_NET_RAW and CAP_NET_ADMIN on Linux")
	}
	return nil
}

func checkCommands(host string, lookup func(string) (string, error)) error {
	if ip, err := netip.ParseAddr(host); err == nil && !ip.IsUnspecified() {
		name := "iptables"
		if ip.Unmap().Is6() {
			name = "ip6tables"
		}
		if _, err := lookup(name); err != nil {
			return fmt.Errorf("required command %s: %w", name, err)
		}
		return nil
	}
	// For hostnames or wildcard listeners the family is known only at runtime.
	// The actual dial/listen code checks each family it uses.
	if _, err := lookup("iptables"); err != nil {
		if _, err := lookup("ip6tables"); err != nil {
			return fmt.Errorf("cannot find iptables or ip6tables in PATH")
		}
	}
	return nil
}
