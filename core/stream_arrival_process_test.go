package smp3core

import (
	"bufio"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const arrivalProcessBytes = 8 << 20

var arrivalLabPassword = []byte("isolated-core-process-test-only")

func arrivalProcessEngine(role StreamPathRole) (*StreamEngine, net.Conn) {
	return NewStreamEngine(StreamConfig{ExperimentalArrivalFeedback: true, PathRole: role,
		SchedulerMode: StreamSchedulerAggregation, CapacityMode: StreamCapacityFixed,
		BandwidthMbps: []uint32{100, 100}, MaxActiveLegs: 2})
}

func waitArrivalShares(t *testing.T, c *StreamEngine) map[LegID]float64 {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if shares, ok := c.ShadowArrivalShares(); ok && len(shares) == 2 {
			return shares
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("two live positive arrival snapshots not obtained")
	return nil
}

func arrivalProcessResult(c *StreamEngine, shares map[LegID]float64, hash string) map[string]any {
	feedback := make(map[LegID]StreamArrivalFeedback)
	for i := 0; i < 2; i++ {
		if s, ok := c.ShadowArrivalFeedback(LegID(i)); ok {
			feedback[LegID(i)] = s
		}
	}
	return map[string]any{"pid": os.Getpid(), "sha256": hash, "shares": shares, "feedback": feedback,
		"scheduler_weights": []uint32{c.weightFor(0), c.weightFor(1)}, "path_aware": c.cfg.ExperimentalPathAware}
}

func checkArrivalProcessDrained(t *testing.T, c *StreamEngine) {
	t.Helper()
	select {
	case <-c.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("engine did not retire")
	}
	s := c.Snapshot()
	if s.OutstandingFrames != 0 || s.RxPendingFrames != 0 || s.RxPendingBytes != 0 {
		t.Fatalf("undrained ledger: %+v", s)
	}
}

// This is a distinct OS process running canonical Core over two real TCP
// sockets. It deliberately does not claim Native/Standalone host coverage.
func TestArrivalShadowProcessPeer(t *testing.T) {
	if os.Getenv("SMP3_ARRIVAL_PROCESS_CHILD") != "1" {
		t.Skip("subprocess helper")
	}
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	fmt.Println("ARRIVAL_LISTEN " + l.Addr().String())
	c, app := arrivalProcessEngine(StreamPathRoleServer)
	defer c.Close()
	for i := 0; i < 2; i++ {
		conn, err := l.Accept()
		if err != nil {
			t.Fatal(err)
		}
		conn.SetDeadline(time.Now().Add(8 * time.Second))
		h, err := ReadHelloAt(conn, arrivalLabPassword, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		auth, err := WriteStreamReadyV2(conn, h, h.Capabilities, arrivalLabPassword)
		if err != nil {
			t.Fatal(err)
		}
		conn.SetDeadline(time.Time{})
		if err = c.AttachLegWithProtocolAuth(h.LegID, conn, nil, auth); err != nil {
			t.Fatal(err)
		}
	}
	app.SetDeadline(time.Now().Add(15 * time.Second))
	h := sha256.New()
	if n, err := io.Copy(app, io.TeeReader(io.LimitReader(app, arrivalProcessBytes), h)); err != nil || n != arrivalProcessBytes {
		t.Fatalf("echo %d %v", n, err)
	}
	shares := waitArrivalShares(t, c)
	fmt.Println("ARRIVAL_FEEDBACK_READY")
	result := arrivalProcessResult(c, shares, hex.EncodeToString(h.Sum(nil)))
	var one [1]byte
	if n, err := app.Read(one[:]); n != 0 || err != io.EOF {
		t.Fatalf("child strict EOF %d %v", n, err)
	}
	checkArrivalProcessDrained(t, c)
	result["strict_eof"], result["tx_rx_drained"] = true, true
	wire, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(os.Getenv("SMP3_ARRIVAL_PROCESS_RESULT"), wire, 0600); err != nil {
		t.Fatal(err)
	}
}

func TestArrivalShadowIndependentTCPProcesses(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	resultPath := filepath.Join(t.TempDir(), "peer.json")
	cmd := exec.Command(exe, "-test.run=^TestArrivalShadowProcessPeer$", "-test.v", "-test.timeout=25s")
	cmd.Env = append(os.Environ(), "SMP3_ARRIVAL_PROCESS_CHILD=1", "SMP3_ARRIVAL_PROCESS_RESULT="+resultPath)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderr strings.Builder
	cmd.Stderr = &stderr
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cmd.ProcessState == nil {
			cmd.Process.Kill()
			cmd.Wait()
		}
	}()
	addresses := make(chan string, 1)
	peerFeedbackReady := make(chan struct{}, 1)
	logs := make(chan string, 1)
	go func() {
		var log strings.Builder
		s := bufio.NewScanner(stdout)
		for s.Scan() {
			line := s.Text()
			if line == "ARRIVAL_FEEDBACK_READY" {
				peerFeedbackReady <- struct{}{}
			}
			log.WriteString(line + "\n")
			if strings.HasPrefix(line, "ARRIVAL_LISTEN ") {
				addresses <- strings.TrimPrefix(line, "ARRIVAL_LISTEN ")
			}
		}
		logs <- log.String()
	}()
	var address string
	select {
	case address = <-addresses:
	case <-time.After(8 * time.Second):
		t.Fatal("child did not listen")
	}
	c, app := arrivalProcessEngine(StreamPathRoleClient)
	defer c.Close()
	session := SessionID{3, 9, 1}
	for i := 0; i < 2; i++ {
		conn, err := net.DialTimeout("tcp4", address, 3*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		conn.SetDeadline(time.Now().Add(8 * time.Second))
		h := testStreamV6Hello()
		h.Version = Version7
		h.SessionID = session
		h.LegID = LegID(i)
		h.Timestamp = time.Now().Unix()
		h.Capabilities = knownStreamCapabilities
		if _, err = rand.Read(h.Nonce[:]); err != nil {
			t.Fatal(err)
		}
		header, dest, mac, err := EncodeHelloParts(h, arrivalLabPassword)
		if err != nil {
			t.Fatal(err)
		}
		for _, part := range [][]byte{header, dest, mac} {
			if err = writeAll(conn, part); err != nil {
				t.Fatal(err)
			}
		}
		_, auth, err := ReadStreamReadyV2(conn, h, arrivalLabPassword)
		if err != nil {
			t.Fatal(err)
		}
		conn.SetDeadline(time.Time{})
		if err = c.AttachLegWithProtocolAuth(LegID(i), conn, nil, auth); err != nil {
			t.Fatal(err)
		}
	}
	app.SetDeadline(time.Now().Add(15 * time.Second))
	payload := make([]byte, arrivalProcessBytes)
	for i := range payload {
		payload[i] = byte(i * 37)
	}
	written := make(chan error, 1)
	go func() {
		for offset := 0; offset < len(payload); offset += 65536 {
			if err := writeAll(app, payload[offset:offset+65536]); err != nil {
				written <- err
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		written <- nil
	}()
	received := make([]byte, len(payload))
	if _, err = io.ReadFull(app, received); err != nil {
		t.Fatal(err)
	}
	if err = <-written; err != nil {
		t.Fatal(err)
	}
	if sha256.Sum256(payload) != sha256.Sum256(received) {
		t.Fatal("payload hash mismatch")
	}
	shares := waitArrivalShares(t, c)
	result := arrivalProcessResult(c, shares, fmt.Sprintf("%x", sha256.Sum256(received)))
	if c.cfg.ExperimentalPathAware || c.weightFor(0) != 100 || c.weightFor(1) != 100 {
		t.Fatal("shadow modified configured scheduler")
	}
	// Closing before the peer has sampled feedback destroys its measurement
	// opportunity. Data success is not proof that both feedback windows exist.
	select {
	case <-peerFeedbackReady:
	case <-time.After(5 * time.Second):
		t.Fatal("peer feedback was not ready before graceful close")
	}
	c.StartGracefulClose(io.EOF)
	var one [1]byte
	if n, err := app.Read(one[:]); n != 0 || err != io.EOF {
		t.Fatalf("parent strict EOF %d %v", n, err)
	}
	checkArrivalProcessDrained(t, c)
	if err = cmd.Wait(); err != nil {
		t.Fatalf("child %v stderr=%s stdout=%s", err, stderr.String(), <-logs)
	}
	child, err := os.ReadFile(resultPath)
	if err != nil {
		t.Fatal(err)
	}
	var peer map[string]any
	if err = json.Unmarshal(child, &peer); err != nil {
		t.Fatal(err)
	}
	if peer["sha256"] != result["sha256"] || peer["strict_eof"] != true || peer["tx_rx_drained"] != true {
		t.Fatalf("child result: %s", child)
	}
	result["peer"], result["strict_eof"], result["tx_rx_drained"] = peer, true, true
	wire, _ := json.Marshal(result)
	t.Logf("ARRIVAL_PROCESS_RESULT %s", wire)
}
