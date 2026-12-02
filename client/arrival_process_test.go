package client

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	smp3core "github.com/Superbias/smp3-multipath-kit-public/smp3core"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func arrivalHostFeedback(e *smp3core.StreamEngine) map[string]any {
	result := map[string]any{}
	for id := 0; id < 2; id++ {
		if s, ok := e.ShadowArrivalFeedback(smp3core.LegID(id)); ok {
			result[fmt.Sprint(id)] = s
		}
	}
	return result
}
func arrivalHostExercise(t *testing.T, e *smp3core.StreamEngine, app net.Conn) map[string]any {
	t.Helper()
	app.SetDeadline(time.Now().Add(15 * time.Second))
	payload := make([]byte, 8<<20)
	for i := range payload {
		payload[i] = byte(i * 37)
	}
	writer := make(chan error, 1)
	go func() {
		for i := 0; i < len(payload); i += 65536 {
			if _, err := app.Write(payload[i : i+65536]); err != nil {
				writer <- err
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		writer <- nil
	}()
	received := make([]byte, len(payload))
	if _, err := io.ReadFull(app, received); err != nil {
		t.Fatal(err)
	}
	if err := <-writer; err != nil {
		t.Fatal(err)
	}
	if sha256.Sum256(payload) != sha256.Sum256(received) {
		t.Fatal("SHA mismatch")
	}
	expected := os.Getenv("SMP3_ARRIVAL_EXPECT_FEEDBACK") == "1"
	deadline := time.Now().Add(3 * time.Second)
	feedback := arrivalHostFeedback(e)
	for expected && len(feedback) != 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
		feedback = arrivalHostFeedback(e)
	}
	if (len(feedback) == 2) != expected {
		t.Fatalf("feedback=%v expected=%v", feedback, expected)
	}
	if !e.HasLeg(0) || !e.HasLeg(1) {
		t.Fatal("two actual carriers not attached")
	}
	result := map[string]any{"pid": os.Getpid(), "feedback": feedback, "sha256": fmt.Sprintf("%x", sha256.Sum256(received)), "bytes": len(received)}
	if expected {
		until := time.Now().Add(4 * time.Second)
		for {
			if _, err := os.Stat(filepath.Join(os.Getenv("SMP3_ARRIVAL_LAB_DIR"), "server-feedback-ready.json")); err == nil {
				break
			}
			if time.Now().After(until) {
				t.Fatal("peer feedback not ready before teardown")
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	e.StartGracefulClose(io.EOF)
	var one [1]byte
	if n, err := app.Read(one[:]); n != 0 || err != io.EOF {
		t.Fatalf("strict application EOF %d %v", n, err)
	}
	select {
	case <-e.Done():
	case <-time.After(4 * time.Second):
		t.Fatal("Core did not finish")
	}
	stats := e.Snapshot()
	if stats.OutstandingFrames != 0 || stats.RxPendingFrames != 0 || stats.RxPendingBytes != 0 {
		t.Fatal("Core ledger not drained")
	}
	result["strict_eof"], result["tx_rx_drained"] = true, true
	return result
}

func TestArrivalHostProcessClient(t *testing.T) {
	dir := os.Getenv("SMP3_ARRIVAL_LAB_DIR")
	if dir == "" {
		t.Skip("external-process lab helper")
	}
	cfg := validTestConfig()
	cfg.SMP3.Password = "arrival-host-lab"
	forward := newSOCKSForwarder(t)
	defer forward.Close()
	cfg.UpstreamSocks.Address = forward.Addr().String()
	address := os.Getenv("SMP3_ARRIVAL_LAB_SERVER")
	cfg.SMP3.Routes = RouteOptions{Leg0: address, Leg1: address}
	cfg.SMP3.Stream.ExperimentalArrivalFeedback = os.Getenv("SMP3_ARRIVAL_LAB_ENABLED") == "1"
	cfg.SMP3.Stream.ExperimentalPathAware = false
	cfg.SMP3.Stream.CapacityMode = "fixed"
	cfg.SMP3.Stream.ActivationMode = "legacy"
	cfg.SMP3.Stream.HOLMode = "legacy"
	cfg.SMP3.Stream.BoundedRescueMode = "disabled"
	cfg.SMP3.Stream.ActivationThresholdMbps = 1
	cfg.SMP3.Stream.ActivationWindow = Duration(20 * time.Millisecond)
	cfg.SMP3.Stream.StartupPolicy = "preferred"
	cfg.SMP3.Stream.StartupGrace = NonNegativeDuration(20 * time.Millisecond)
	cfg.SMP3.Stream.BandwidthMbps = []uint32{100, 100}
	instance, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err = instance.Start(); err != nil {
		t.Fatal(err)
	}
	defer instance.Close()
	app, err := net.Dial("tcp", instance.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	app.SetDeadline(time.Now().Add(8 * time.Second))
	err = socksConnect(app, os.Getenv("SMP3_ARRIVAL_LAB_TARGET"))
	if os.Getenv("SMP3_ARRIVAL_EXPECT_REJECTION") == "1" {
		if err == nil {
			t.Fatal("old peer unexpectedly accepted shadow HELLO")
		}
		wire, _ := json.Marshal(map[string]any{"pid": os.Getpid(), "expected_rejection": true, "error": err.Error()})
		os.WriteFile(filepath.Join(dir, "client-result.json"), wire, 0600)
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	var engine *smp3core.StreamEngine
	instance.sessionsMu.RLock()
	for session := range instance.sessions {
		engine = session.engine
		break
	}
	instance.sessionsMu.RUnlock()
	if engine == nil {
		t.Fatal("real client session missing")
	}
	result := arrivalHostExercise(t, engine, app)
	wire, _ := json.Marshal(result)
	if err = os.WriteFile(filepath.Join(dir, "client-result.json"), wire, 0600); err != nil {
		t.Fatal(err)
	}
}
