package std

import (
	"fmt"
	"log"
	"net"
	"net/netip"
	"os"
	"strings"
	"unicode"

	kcp "github.com/smithwhere/kcptun/internal/kcp"
	"github.com/smithwhere/kcptun/internal/tcpraw"
)

// RedirectLog installs the configured destination before validation warnings.
// Restore the original writer before returning control to the CLI.
func RedirectLog(path string) (func(), error) {
	if path == "" {
		return func() {}, nil
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0600)
	if err != nil {
		return nil, err
	}
	prev := log.Writer()
	log.SetOutput(f)
	return func() { log.SetOutput(prev); f.Close() }, nil
}

// PrepareTransport validates shared settings before either endpoint listens.
// The caller supplies the tunnel host, without brackets, for TCP prerequisites.
func (c *BaseConfig) PrepareTransport(host string) (kcp.BlockCrypt, error) {
	if !c.ApplyMode() && c.Mode != "manual" {
		return nil, fmt.Errorf("unknown mode %q (normal, fast, fast2, fast3 or manual)", c.Mode)
	}
	if c.RateLimit < 0 {
		log.Printf("ratelimit %d is negative, falling back to 0", c.RateLimit)
		c.RateLimit = 0
	}
	if err := ValidateRateLimit(c.RateLimit); err != nil {
		return nil, err
	}
	if err := ValidateSnmpPeriod(c.SnmpLog, c.SnmpPeriod); err != nil {
		return nil, err
	}
	block, err := c.DeriveBlock()
	if err != nil {
		return nil, err
	}
	if err := ValidateMTU(c.MTU, block, c.DataShard, c.ParityShard); err != nil {
		return nil, err
	}
	if c.QPP {
		warnings, err := ValidateQPPParams(c.QPPCount, c.Key)
		if err != nil {
			return nil, err
		}
		for _, msg := range warnings {
			log.Print(msg)
		}
	}
	if c.TCP {
		if err := tcpraw.CheckSupport(host); err != nil {
			return nil, fmt.Errorf("--tcp: %w", err)
		}
	}
	return block, nil
}

// EndpointNetwork distinguishes a TCP endpoint from a Unix socket path without
// resolving the hostname. Prefix an ambiguous Unix filename with "./".
func EndpointNetwork(address string, listen bool) (string, error) {
	if strings.TrimSpace(address) == "" {
		return "", fmt.Errorf("empty address")
	}
	if strings.ContainsAny(address, "/\\") || strings.HasPrefix(address, "@") {
		return "unix", nil
	}
	if !strings.ContainsAny(address, ":[]") {
		if _, err := netip.ParseAddr(address); err == nil || strings.EqualFold(address, "localhost") {
			return "", fmt.Errorf("missing port in address %q", address)
		}
		return "unix", nil
	}
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return "", err
	}
	if strings.IndexFunc(host, unicode.IsSpace) >= 0 || strings.HasPrefix(address, "[]") || port == "" {
		return "", fmt.Errorf("invalid TCP address %q", address)
	}
	if n, err := net.LookupPort("tcp", port); err != nil || n == 0 && !listen {
		return "", fmt.Errorf("invalid TCP port in %q", address)
	}
	return "tcp", nil
}
