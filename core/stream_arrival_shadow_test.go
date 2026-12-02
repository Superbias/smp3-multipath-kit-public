package smp3core

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"
)

func arrivalAuthPair(t *testing.T, leg LegID, nonce byte) (StreamPathAuth, StreamPathAuth) {
	t.Helper()
	h := testStreamV6Hello()
	h.Version = Version7
	h.LegID = leg
	h.Nonce[0] = nonce
	h.Capabilities = StreamCapabilityPathRTT | StreamCapabilityCoordinatedDrain | StreamCapabilityArrivalFeedback
	var out bytes.Buffer
	server, err := writeStreamReadyV2WithNonce(&out, h, h.Capabilities, [16]byte{nonce, 9}, []byte("arrival-test"))
	if err != nil {
		t.Fatal(err)
	}
	_, client, err := ReadStreamReadyV2(&out, h, []byte("arrival-test"))
	if err != nil {
		t.Fatal(err)
	}
	return client, server
}

func arrivalTrackers(t *testing.T) (*streamArrivalTracker, *streamArrivalTracker, time.Time) {
	a, b := arrivalAuthPair(t, 0, 1)
	id := StreamPathIdentity{SessionID: a.sessionID, LegID: 0, CarrierID: "current", Generation: 1, Direction: StreamRTTClientToServer}
	x := newStreamArrivalTracker(id, a)
	id.Direction = StreamRTTServerToClient
	y := newStreamArrivalTracker(id, b)
	now := time.Now()
	x.started, y.started = now, now
	return x, y, now
}

func arrivalExchange(t *testing.T, x, y *streamArrivalTracker, token, total uint64, now time.Time) {
	t.Helper()
	y.bytes.Store(total)
	req := x.request(token, now)
	if req == nil {
		t.Fatal("request rejected")
	}
	reply, err := y.handle(req, now.Add(time.Millisecond))
	if err != nil || reply == nil {
		t.Fatalf("reply: %v", err)
	}
	if _, err = x.handle(reply, now.Add(2*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
}

func TestArrivalShadowCounterWindowReplayAndExpiry(t *testing.T) {
	x, y, now := arrivalTrackers(t)
	arrivalExchange(t, x, y, 1, 100, now.Add(time.Second))
	if _, ok := x.feedback(now.Add(time.Second)); ok {
		t.Fatal("first sample is not a rate")
	}
	arrivalExchange(t, x, y, 2, 1100, now.Add(2*time.Second))
	s, ok := x.feedback(now.Add(2*time.Second + 3*time.Millisecond))
	if !ok || s.DeltaBytes != 1000 || s.Window != time.Second || s.ObservedBytesPerSecond != 1000 {
		t.Fatalf("bad rate: %+v %v", s, ok)
	}
	if _, ok = x.feedback(now.Add(4 * time.Second)); ok {
		t.Fatal("expired sample survived")
	}
	// Authenticated old/replayed tokens cannot refresh a sample or its expiry.
	replay := y.encode(arrivalMessage{kind: 2, direction: x.identity.Direction, token: 2, arrivalCounter: arrivalCounter{uint64(9 * time.Second), 9999}})
	x.handle(replay, now.Add(3*time.Second))
	if x.snapshot.Load().TotalBytes != 1100 {
		t.Fatal("replay changed snapshot")
	}
	arrivalExchange(t, x, y, 3, 10, now.Add(3*time.Second))
	if x.snapshot.Load() != nil {
		t.Fatal("counter rollback retained rate")
	}
	arrivalExchange(t, x, y, 4, 20, now.Add(34*time.Second))
	if x.snapshot.Load() != nil {
		t.Fatal("long discontinuity retained rate")
	}
	arrivalExchange(t, x, y, 5, 20, now.Add(35*time.Second))
	if s := x.snapshot.Load(); s == nil || s.DeltaBytes != 0 {
		t.Fatal("idle interval was not explicit zero")
	}
}

func TestArrivalShadowPendingTimeoutCancellationAndAuthentication(t *testing.T) {
	x, y, now := arrivalTrackers(t)
	req := x.request(1, now)
	if x.request(2, now.Add(time.Second)) != nil {
		t.Fatal("multiple pending requests")
	}
	if x.request(3, now.Add(StreamRTTProbeTimeout)) == nil {
		t.Fatal("lost reply permanently starved probing")
	}
	x.cancel(1)
	if x.pending != 3 {
		t.Fatal("old cancellation cleared new pending")
	}
	x.cancel(3)
	if x.request(4, now.Add(3*time.Second)) == nil {
		t.Fatal("cancel did not release pending")
	}
	bad := append([]byte(nil), req...)
	bad[44] ^= 1
	if _, err := y.handle(bad, now); err == nil {
		t.Fatal("tampering accepted")
	}
	for _, offset := range []int{9, 10, 11, 12, 28, 36, 52} {
		bad = append([]byte(nil), req...)
		bad[offset] ^= 0x40
		if _, err := y.handle(bad, now); err == nil {
			t.Fatalf("tampering offset %d accepted", offset)
		}
	}
	if _, err := y.handle(req, now.Add(time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if reply, err := y.handle(req, now.Add(2*time.Millisecond)); err != nil || reply != nil {
		t.Fatal("request replay answered")
	}
	a, _ := arrivalAuthPair(t, 0, 2)
	replacement := newStreamArrivalTracker(x.identity, a)
	if _, err := replacement.handle(req, now); err == nil {
		t.Fatal("retired handshake MAC accepted")
	}
	if x.request(0, now) != nil {
		t.Fatal("zero token accepted")
	}
}

func TestArrivalShadowDefaultAndNegotiation(t *testing.T) {
	a, _ := arrivalAuthPair(t, 0, 1)
	c, _ := NewStreamEngine(StreamConfig{})
	defer c.Close()
	if c.cfg.ExperimentalArrivalFeedback {
		t.Fatal("default on")
	}
	if err := c.AttachLegWithProtocolAuth(0, nil, nil, a); err == nil {
		t.Fatal("negotiated feature accepted with local feature off")
	}
	h := testStreamV6Hello()
	h.Version = Version7
	h.Capabilities = knownStreamCapabilities
	for _, caps := range []uint32{StreamCapabilityArrivalFeedback, StreamCapabilityArrivalFeedback | StreamCapabilityPathRTT} {
		if _, err := EncodeStreamReadyV2(h, caps, [16]byte{1}, []byte("x")); err == nil {
			t.Fatal("dependencies not required")
		}
	}
	h.Version = Version6
	if _, _, _, err := EncodeHelloParts(h, []byte("x")); err == nil {
		t.Fatal("v6 accepted new capability")
	}
	var header [StreamFrameHeaderSize]byte
	if err := EncodeStreamFrameHeader(header[:], StreamFrameHeader{Type: StreamFrameArrival, Length: StreamArrivalMessageSize}); err != nil {
		t.Fatal(err)
	}
	binary.BigEndian.PutUint32(header[9:], StreamArrivalMessageSize+1)
	if _, err := ReadStreamFrameHeader(bytes.NewReader(header[:])); err == nil {
		t.Fatal("unbounded control payload accepted")
	}
}

func TestArrivalShadowGenerationCreditAndSchedulerIsolation(t *testing.T) {
	for _, legs := range []int{2, 8, 16} {
		t.Run(fmt.Sprint(legs), func(t *testing.T) {
			c, _ := NewStreamEngine(StreamConfig{MaxActiveLegs: legs, ExperimentalArrivalFeedback: true, PathRole: StreamPathRoleClient})
			defer c.Close()
			for i := 0; i < legs; i++ {
				a, _ := arrivalAuthPair(t, LegID(i), byte(i+1))
				conn, peer := net.Pipe()
				defer peer.Close()
				go io.Copy(io.Discard, peer)
				if err := c.AttachLegWithProtocolAuth(LegID(i), conn, nil, a); err != nil {
					t.Fatal(err)
				}
				leg := c.getLeg(uint8(i))
				before := c.effectiveSchedulerWeight(leg)
				c.creditUniqueArrival(dataFrame{leg: uint8(i), generation: leg.generation - 1, data: make([]byte, 7)})
				if leg.arrival.bytes.Load() != 0 {
					t.Fatal("old generation credited")
				}
				c.creditUniqueArrival(dataFrame{leg: uint8(i), generation: leg.generation, data: make([]byte, 11)})
				if leg.arrival.bytes.Load() != 11 {
					t.Fatal("current generation not credited")
				}
				leg.arrival.snapshot.Store(&StreamArrivalFeedback{Identity: leg.pathIdentity, DeltaBytes: 100, ObservedBytesPerSecond: float64(i + 1), ObservedAt: time.Now(), ValidUntil: time.Now().Add(time.Second)})
				if c.effectiveSchedulerWeight(leg) != before || c.txAckedNext.Load() != 0 || c.Snapshot().OutstandingFrames != 0 {
					t.Fatal("shadow changed scheduling/ACK/ledger")
				}
			}
			shares, ok := c.ShadowArrivalShares()
			if !ok || len(shares) != legs {
				t.Fatal("missing N-leg snapshot")
			}
			if c.cfg.ExperimentalPathAware {
				t.Fatal("arrival implicitly enabled path-aware")
			}
			old := c.getLeg(0)
			if !c.ReplaceLeg(0, net.ErrClosed) {
				t.Fatal("replace failed")
			}
			if _, ok := c.ShadowArrivalFeedback(0); ok {
				t.Fatal("retired feedback visible")
			}
			if old.arrival.bytes.Load() != 11 {
				t.Fatal("old state mutated")
			}
			a, _ := arrivalAuthPair(t, 0, 99)
			conn, peer := net.Pipe()
			defer peer.Close()
			go io.Copy(io.Discard, peer)
			if err := c.AttachLegWithProtocolAuth(0, conn, nil, a); err != nil {
				t.Fatal(err)
			}
			current := c.getLeg(0)
			if current.generation <= old.generation {
				t.Fatal("generation regressed")
			}
			c.creditUniqueArrival(dataFrame{leg: 0, generation: old.generation, data: []byte{1}})
			if current.arrival.bytes.Load() != 0 {
				t.Fatal("old queued DATA contaminated replacement")
			}
			if _, ok := c.ShadowArrivalFeedback(0); ok {
				t.Fatal("replacement inherited old snapshot")
			}
		})
	}
}

func TestArrivalShadowConcurrentSnapshot(t *testing.T) {
	x, y, now := arrivalTrackers(t)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 10000; i++ {
			x.feedback(time.Now())
		}
	}()
	for i := 1; i <= 1000; i++ {
		arrivalExchange(t, x, y, uint64(i), uint64(i*100), now.Add(time.Duration(i)*time.Millisecond))
	}
	wg.Wait()
}

func TestArrivalShadowUniqueReceiveDoesNotACKBuffered(t *testing.T) {
	c, app := NewStreamEngine(StreamConfig{ExperimentalArrivalFeedback: true, PathRole: StreamPathRoleClient})
	defer c.Close()
	a, _ := arrivalAuthPair(t, 0, 1)
	local, peer := net.Pipe()
	defer peer.Close()
	go io.Copy(io.Discard, peer)
	if err := c.AttachLegWithProtocolAuth(0, local, nil, a); err != nil {
		t.Fatal(err)
	}
	leg := c.getLeg(0)
	// Two arrivals for one buffered sequence are only one unique byte.
	for i := 0; i < 2; i++ {
		if err := p0eWriteFrame(peer, StreamFrameData, 1, []byte{2}); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.Now().Add(time.Second)
	for c.Snapshot().RxPendingFrames != 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if leg.arrival.bytes.Load() != 1 || c.ackNext.Load() != 0 {
		t.Fatal("buffered arrival became ACK or duplicate credit")
	}
	if err := p0eWriteFrame(peer, StreamFrameData, 0, []byte{1}); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, 2)
	app.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := io.ReadFull(app, data); err != nil || !bytes.Equal(data, []byte{1, 2}) {
		t.Fatalf("delivery %v %v", data, err)
	}
	if leg.arrival.bytes.Load() != 2 {
		t.Fatal("buffered release credited twice")
	}
}

func TestArrivalShadowNoCapabilityNoNewFrames(t *testing.T) {
	c, _ := NewStreamEngine(StreamConfig{ExperimentalArrivalFeedback: true, PathRole: StreamPathRoleClient})
	defer c.Close()
	local, peer := net.Pipe()
	defer peer.Close()
	if err := c.AttachLeg(0, local, nil); err != nil {
		t.Fatal(err)
	}
	if c.getLeg(0).arrival != nil {
		t.Fatal("legacy leg acquired arrival tracker")
	}
	peer.SetReadDeadline(time.Now().Add(30 * time.Millisecond))
	var wire [StreamFrameHeaderSize]byte
	if n, _ := peer.Read(wire[:]); n != 0 {
		t.Fatalf("unnegotiated control emitted: %x", wire[:n])
	}
	if _, ok := c.ShadowArrivalShares(); ok {
		t.Fatal("legacy leg had shadow rate")
	}
}

func TestArrivalShadowMissingLegCannotBecomeFullShare(t *testing.T) {
	c, _ := NewStreamEngine(StreamConfig{ExperimentalArrivalFeedback: true, PathRole: StreamPathRoleClient})
	defer c.Close()
	for i := 0; i < 2; i++ {
		conn, peer := net.Pipe()
		defer peer.Close()
		go io.Copy(io.Discard, peer)
		if i == 0 {
			a, _ := arrivalAuthPair(t, 0, 1)
			if err := c.AttachLegWithProtocolAuth(0, conn, nil, a); err != nil {
				t.Fatal(err)
			}
			c.getLeg(0).arrival.snapshot.Store(&StreamArrivalFeedback{DeltaBytes: 100, ObservedBytesPerSecond: 100, ObservedAt: time.Now(), ValidUntil: time.Now().Add(time.Second)})
		} else if err := c.AttachLeg(1, conn, nil); err != nil {
			t.Fatal(err)
		}
	}
	if _, ok := c.ShadowArrivalShares(); ok {
		t.Fatal("partial feedback presented as complete capacity")
	}
}
