package server

import (
	smp3core "github.com/Superbias/smp3-multipath-kit-public/smp3core"
	"net"
	"testing"
	"time"
)

func TestArrivalHostServerCapabilitySelection(t *testing.T) {
	if DefaultConfig().Stream.ExperimentalArrivalFeedback {
		t.Fatal("shadow default on")
	}
	for _, enabled := range []bool{false, true} {
		cfg := testConfig()
		cfg.Stream.ExperimentalArrivalFeedback = enabled
		cfg.Stream.ExperimentalPathAware = false
		instance := startTestServer(t, cfg)
		conn, err := net.DialTimeout("tcp", instance.String(), time.Second)
		if err != nil {
			t.Fatal(err)
		}
		conn.SetDeadline(time.Now().Add(time.Second))
		h := smp3core.Hello{Version: smp3core.Version7, Mode: smp3core.ModeStream, Capabilities: 7, SessionID: smp3core.SessionID{1, 2}, Timestamp: time.Now().Unix(), Nonce: [16]byte{1}, Destination: "127.0.0.1:1"}
		header, dest, mac, err := smp3core.EncodeHelloParts(h, []byte(cfg.Password))
		if err != nil {
			t.Fatal(err)
		}
		for _, part := range [][]byte{header, dest, mac} {
			writeAll(t, conn, part)
		}
		_, auth, err := smp3core.ReadStreamReadyV2(conn, h, []byte(cfg.Password))
		if err != nil {
			t.Fatal(err)
		}
		if auth.ArrivalFeedbackEnabled() != enabled || auth.PathRTTEnabled() != enabled || !auth.CoordinatedDrainEnabled() {
			t.Fatal("server selected wrong capabilities")
		}
		conn.Close()
	}
}
