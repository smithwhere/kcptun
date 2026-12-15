package std

import (
	"log"

	kcp "github.com/smithwhere/kcptun/internal/kcp"
)

// ConfigureSend applies independently specified options. A zero budget is
// used for tcpraw, which retains the original fixed settings even on servers
// that have both UDP and tcpraw listeners enabled.
func (c *BaseConfig) ConfigureSend(s *kcp.UDPSession, budget int) {
	s.SetWindowSize(c.SndWnd, c.RcvWnd)
	if budget == 0 || c.ManualRate {
		s.SetRateLimit(uint32(c.RateLimit))
	}
	if budget == 0 {
		return
	}
	w, r := s.EnableAdaptiveSend(budget, c.MTU, !c.ManualWindow, !c.ManualRate)
	if c.ManualRate {
		r = uint32(c.RateLimit)
	}
	log.Printf("UDP send budget=%d initial_sndwnd=%d initial_bytes_per_sec=%d auto_window=%t auto_pacing=%t", budget, w, r, !c.ManualWindow, !c.ManualRate)
}
