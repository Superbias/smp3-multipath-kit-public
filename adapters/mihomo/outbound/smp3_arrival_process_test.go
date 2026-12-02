package outbound

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	smp3core "github.com/Superbias/smp3-multipath-kit-public/smp3core"
	C "github.com/metacubex/mihomo/constant"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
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

type arrivalHostTCPProxy struct {
	C.Proxy
	address, name string
}

func (p *arrivalHostTCPProxy) Name() string           { return p.name }
func (p *arrivalHostTCPProxy) Type() C.AdapterType    { return C.Socks5 }
func (p *arrivalHostTCPProxy) Addr() string           { return p.address }
func (p *arrivalHostTCPProxy) ProxyInfo() C.ProxyInfo { return C.ProxyInfo{} }
func (p *arrivalHostTCPProxy) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string]string{"name": p.name})
}
func (p *arrivalHostTCPProxy) DialContext(ctx context.Context, m *C.Metadata) (C.Conn, error) {
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", p.address)
	if err != nil {
		return nil, err
	}
	return NewConn(conn, p), nil
}
func TestArrivalHostProcessNative(t *testing.T) {
	dir := os.Getenv("SMP3_ARRIVAL_LAB_DIR")
	if dir == "" {
		t.Skip("external-process lab helper")
	}
	host, port, err := net.SplitHostPort(os.Getenv("SMP3_ARRIVAL_LAB_SERVER"))
	if err != nil {
		t.Fatal(err)
	}
	n, _ := strconv.Atoi(port)
	adapter, err := NewSMP3(SMP3Option{Name: "arrival-shadow-lab", Server: host, Port: n, Password: "arrival-host-lab", Legs: []SMP3LegOption{{Proxy: "lab0"}, {Proxy: "lab1"}}, ExperimentalArrivalFeedback: os.Getenv("SMP3_ARRIVAL_LAB_ENABLED") == "1", PathAwareMode: "disabled", CapacityMode: "fixed", ActivationMode: "legacy", ActivationWindow: "20ms", ActivationThresholdMbps: 1, BoundedRescueMode: "disabled", HOLMode: "legacy", StartupPolicy: "preferred", StartupGrace: "20ms", BandwidthMbps: []uint32{100, 100}})
	if err != nil {
		t.Fatal(err)
	}
	defer adapter.Close()
	adapter.lookup = func(name string) (C.Proxy, bool) {
		return &arrivalHostTCPProxy{address: os.Getenv("SMP3_ARRIVAL_LAB_SERVER"), name: name}, true
	}
	metadata := &C.Metadata{NetWork: C.TCP}
	if err = metadata.SetRemoteAddress(os.Getenv("SMP3_ARRIVAL_LAB_TARGET")); err != nil {
		t.Fatal(err)
	}
	app, err := adapter.DialContext(context.Background(), metadata)
	if os.Getenv("SMP3_ARRIVAL_EXPECT_REJECTION") == "1" {
		if err == nil {
			app.Close()
			t.Fatal("old peer unexpectedly accepted shadow HELLO")
		}
		wire, _ := json.Marshal(map[string]any{"pid": os.Getpid(), "expected_rejection": true, "error": err.Error()})
		os.WriteFile(filepath.Join(dir, "client-result.json"), wire, 0600)
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	var engine *smp3core.StreamEngine
	adapter.sessions.Range(func(key, _ any) bool { engine = key.(*smp3Session).engine; return false })
	if engine == nil {
		t.Fatal("real Native session missing")
	}
	result := arrivalHostExercise(t, engine, app)
	wire, _ := json.Marshal(result)
	if err = os.WriteFile(filepath.Join(dir, "client-result.json"), wire, 0600); err != nil {
		t.Fatal(err)
	}
}
