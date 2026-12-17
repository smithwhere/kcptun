package std

import (
	"errors"
	"fmt"
	"log"
	"math"
	"net"
	"net/netip"
	"os"
	"strings"
	"unicode"

	kcp "github.com/smithwhere/kcptun/internal/kcp"
	"github.com/smithwhere/kcptun/internal/tcpraw"
)

// CLIUsage documents how to pass booleans without terminating flag parsing.
const CLIUsage = "Flags only. Use --quiet or --quiet=false for boolean options."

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

// LogConfigError copies a parse failure to the explicit CLI log only.
// The partially decoded JSON log path cannot be trusted. Return the error
// to the caller so the usual stderr diagnostic is still available.
func LogConfigError(cliLog string, parseErr error) error {
	if cliLog == "" {
		return parseErr
	}
	restore, err := RedirectLog(cliLog)
	if err != nil {
		return errors.Join(parseErr, err)
	}
	defer restore()
	log.Printf("%+v", parseErr)
	return parseErr
}

// PrepareTransport validates shared settings before either endpoint listens.
// The caller supplies the tunnel host, without brackets, for TCP prerequisites.
func (c *BaseConfig) PrepareTransport(host string) (kcp.BlockCrypt, error) {
	if c.Mode == "manual" {
		// Negative KCP settings leave the value of a fresh session unchanged.
		// Resolve them here so startup reports the values actually passed to KCP.
		if c.NoDelay > math.MaxInt32 || c.Resend > math.MaxInt32 || c.NoCongestion > math.MaxInt32 {
			return nil, fmt.Errorf("manual nodelay, resend and nc must fit a signed 32-bit integer")
		}
		requested := c.Interval
		if requested < 0 {
			c.Interval = kcp.IKCP_INTERVAL
		} else {
			c.Interval = kcp.ClampInterval(requested)
		}
		if requested != c.Interval {
			log.Printf("manual interval requested=%d effective=%d ms", requested, c.Interval)
		}
		c.NoDelay = max(0, c.NoDelay)
		c.Resend = max(0, c.Resend)
		c.NoCongestion = max(0, c.NoCongestion)
	} else if !c.ApplyMode() {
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
