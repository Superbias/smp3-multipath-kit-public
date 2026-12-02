package server

import (
	"encoding/json"
	smp3core "github.com/Superbias/smp3-multipath-kit-public/smp3core"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func arrivalServerFeedback(e *smp3core.StreamEngine) map[string]any {
	result := map[string]any{}
	for id := 0; id < 2; id++ {
		if s, ok := e.ShadowArrivalFeedback(smp3core.LegID(id)); ok {
			result[string(rune('0'+id))] = s
		}
	}
	return result
}

// Invoked only by the external lab runner. This runs the real standalone
// Server in its own process; no network namespace or production service is used.
func TestArrivalHostProcessServer(t *testing.T) {
	dir := os.Getenv("SMP3_ARRIVAL_LAB_DIR")
	if dir == "" {
		t.Skip("external-process lab helper")
	}
	target, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	go func() {
		for {
			conn, err := target.Accept()
			if err != nil {
				return
			}
			go func() { defer conn.Close(); io.Copy(conn, conn) }()
		}
	}()
	cfg := testConfig()
	cfg.Password = "arrival-host-lab"
	cfg.Telemetry.Enabled = false
	cfg.UDP.Enabled = false
	cfg.Stream.ExperimentalArrivalFeedback = os.Getenv("SMP3_ARRIVAL_LAB_ENABLED") == "1"
	cfg.Stream.ExperimentalPathAware = false
	cfg.Stream.CapacityMode = "fixed"
	cfg.Stream.ActivationMode = "legacy"
	cfg.Stream.HOLMode = "legacy"
	cfg.Stream.BoundedRescueMode = "disabled"
	cfg.Stream.ActivationThresholdMbps = 1
	cfg.Stream.ActivationWindow = Duration(20 * time.Millisecond)
	cfg.Stream.BandwidthMbps = []uint32{100, 100}
	instance, err := New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	if err = instance.Start(); err != nil {
		t.Fatal(err)
	}
	defer instance.Close()
	ready, _ := json.Marshal(map[string]any{"address": instance.String(), "target": target.Addr().String(), "pid": os.Getpid()})
	if err = os.WriteFile(filepath.Join(dir, "server-ready.json"), ready, 0600); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(35 * time.Second)
	var engine *smp3core.StreamEngine
	result := map[string]any{"pid": os.Getpid(), "feedback": map[string]any{}}
	for time.Now().Before(deadline) {
		instance.access.Lock()
		for _, session := range instance.sessions {
			if session.stream != nil {
				engine = session.stream
				break
			}
		}
		instance.access.Unlock()
		if engine != nil {
			if feedback := arrivalServerFeedback(engine); len(feedback) == 2 {
				result["feedback"] = feedback
				wire, _ := json.Marshal(feedback)
				os.WriteFile(filepath.Join(dir, "server-feedback-ready.json"), wire, 0600)
			}
		}
		if _, err := os.Stat(filepath.Join(dir, "stop-server")); err == nil {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if _, err := os.Stat(filepath.Join(dir, "stop-server")); err != nil {
		t.Fatal("lab runner did not stop server before deadline")
	}
	if engine != nil {
		until := time.Now().Add(3 * time.Second)
		for engine.Snapshot().OutstandingFrames > 0 && time.Now().Before(until) {
			time.Sleep(5 * time.Millisecond)
		}
		stats := engine.Snapshot()
		result["outstanding"] = stats.OutstandingFrames
		result["rx_pending_frames"] = stats.RxPendingFrames
		result["rx_pending_bytes"] = stats.RxPendingBytes
	} else {
		result["no_session"] = true
	}
	wire, _ := json.Marshal(result)
	if err = os.WriteFile(filepath.Join(dir, "server-result.json"), wire, 0600); err != nil {
		t.Fatal(err)
	}
}
