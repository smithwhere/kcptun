package std

import (
	"log"

	kcp "github.com/smithwhere/kcptun/internal/kcp"
)

// ConfigureSend applies the client's send options. A zero budget keeps
// tcpraw on fixed settings. The server configures accepted sessions directly.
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
