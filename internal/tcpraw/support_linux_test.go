package tcpraw

import (
	"os/exec"
	"testing"
)

func TestCommandFamily(t *testing.T) {
	only := func(name string) (string, error) {
		if name == "iptables" {
			return "/sbin/iptables", nil
		}
		return "", exec.ErrNotFound
	}
	for _, host := range []string{"127.0.0.1", "::ffff:127.0.0.1", "localhost", ""} {
		if err := checkCommands(host, only); err != nil {
			t.Errorf("%s: %v", host, err)
		}
	}
	if err := checkCommands("fe80::1%eth0", only); err == nil {
		t.Fatal("missing ip6tables accepted")
	}
}
