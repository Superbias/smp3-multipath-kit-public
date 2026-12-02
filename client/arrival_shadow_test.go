package client

import (
	"context"
	smp3core "github.com/Superbias/smp3-multipath-kit-public/smp3core"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

type arrivalHandshakeCarrier struct {
	mode  string
	opens atomic.Int32
	caps  atomic.Uint32
}

func (p *arrivalHandshakeCarrier) Open(_ context.Context, _ smp3core.SessionID, _ uint8) (net.Conn, error) {
	p.opens.Add(1)
	a, b := net.Pipe()
	go func() {
		defer b.Close()
		h, err := smp3core.ReadHelloAt(b, []byte(streamPathTestPassword), time.Now())
		if err != nil {
			return
		}
		p.caps.Store(h.Capabilities)
		if p.mode == "interrupt" {
			return
		}
		selected := smp3core.StreamCapabilityCoordinatedDrain | smp3core.StreamCapabilityPathRTT
		if p.mode == "all" {
			selected |= smp3core.StreamCapabilityArrivalFeedback
		}
		if p.mode == "bad-mac" {
			wire, _ := smp3core.EncodeStreamReadyV2(h, selected, [16]byte{1}, []byte(streamPathTestPassword))
			wire[len(wire)-1] ^= 1
			b.Write(wire)
			return
		}
		if _, err = smp3core.WriteStreamReadyV2(b, h, selected, []byte(streamPathTestPassword)); err != nil {
			return
		}
		io.Copy(io.Discard, b)
	}()
	return a, nil
}

func TestArrivalHostClientNegotiationAndNoDowngrade(t *testing.T) {
	for _, mode := range []string{"all", "subset", "interrupt", "bad-mac"} {
		t.Run(mode, func(t *testing.T) {
			carrier := &arrivalHandshakeCarrier{mode: mode}
			s := newHandshakeTestSession(carrier, true)
			s.client.cfg.SMP3.Stream.ExperimentalArrivalFeedback = true
			s.client.cfg.SMP3.Stream.ExperimentalPathAware = false
			s.client.cfg.SMP3.Stream.AllowV7LegacyFallback = true
			conn, auth, err := s.dialLeg(0)
			if conn != nil {
				defer conn.Close()
			}
			if carrier.opens.Load() != 1 {
				t.Fatal("shadow silently reopened an older protocol")
			}
			if carrier.caps.Load() != 7 {
				t.Fatalf("offer=%d", carrier.caps.Load())
			}
			if mode == "interrupt" || mode == "bad-mac" {
				if err == nil {
					t.Fatal("handshake failure accepted")
				}
				return
			}
			if err != nil || auth == nil {
				t.Fatalf("negotiation %v", err)
			}
			if auth.ArrivalFeedbackEnabled() != (mode == "all") {
				t.Fatal("selection not honored")
			}
			cfg := s.client.cfg.SMP3.streamConfig(nil, nil)
			if !cfg.ExperimentalArrivalFeedback || cfg.ExperimentalPathAware {
				t.Fatal("shadow enabled DATA policy")
			}
			core, _ := smp3core.NewStreamEngine(cfg)
			defer core.Close()
			if err = core.AttachLegWithProtocolAuth(0, conn, nil, *auth); err != nil {
				t.Fatal(err)
			}
		})
	}
	if DefaultConfig().SMP3.Stream.ExperimentalArrivalFeedback {
		t.Fatal("shadow default on")
	}
}
