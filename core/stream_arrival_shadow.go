package smp3core

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// Arrival feedback is experimental diagnostic traffic, never an ACK or a
// capacity estimate. It measures unique receive-window acceptance under the
// offered load, including reordering and receiver backpressure.
const StreamCapabilityArrivalFeedback uint32 = 1 << 2
const StreamArrivalMessageSize = 84

var errArrivalMessage = errors.New("invalid or unnegotiated arrival feedback")

func (a StreamPathAuth) ArrivalFeedbackEnabled() bool {
	return a.authenticated && a.capabilities&StreamCapabilityArrivalFeedback != 0 &&
		a.PathRTTEnabled() && a.CoordinatedDrainEnabled()
}

// StreamArrivalFeedback describes one peer-monotonic counter interval. Local
// observation expiry includes request latency; it is not renewed by a late reply.
type StreamArrivalFeedback struct {
	Identity                 StreamPathIdentity
	TotalBytes, DeltaBytes   uint64
	Window, RequestRoundtrip time.Duration
	ObservedBytesPerSecond   float64
	ObservedAt, ValidUntil   time.Time
}

type arrivalCounter struct{ elapsed, total uint64 }
type arrivalMessage struct {
	kind      byte
	direction StreamRTTDirection
	token     uint64
	arrivalCounter
}

// One tracker belongs to exactly one streamLeg object. Replacement creates a
// fresh tracker/key; the engine's generation high-water and getLeg guard reject
// retired references. Only immutable published snapshots are read by observers.
type streamArrivalTracker struct {
	identity      StreamPathIdentity
	key           [32]byte
	started       time.Time
	bytes         atomic.Uint64
	snapshot      atomic.Pointer[StreamArrivalFeedback]
	mu            sync.Mutex
	pending       uint64
	pendingAt     time.Time
	lastPeerToken uint64
	baseline      arrivalCounter
	haveBaseline  bool
}

func newStreamArrivalTracker(id StreamPathIdentity, auth StreamPathAuth) *streamArrivalTracker {
	mac := hmac.New(sha256.New, auth.probeKey[:])
	mac.Write([]byte("SMP3-ARRIVAL-CONTROL-KEY-V1"))
	t := &streamArrivalTracker{identity: id, started: time.Now()}
	copy(t.key[:], mac.Sum(nil))
	return t
}

func (t *streamArrivalTracker) encode(m arrivalMessage) []byte {
	w := make([]byte, StreamArrivalMessageSize)
	copy(w, "SMP3ARV1")
	w[8], w[9], w[10], w[11] = 1, m.kind, byte(m.direction), byte(t.identity.LegID)
	copy(w[12:28], t.identity.SessionID[:])
	binary.BigEndian.PutUint64(w[28:36], m.token)
	binary.BigEndian.PutUint64(w[36:44], m.elapsed)
	binary.BigEndian.PutUint64(w[44:52], m.total)
	mac := hmac.New(sha256.New, t.key[:])
	mac.Write([]byte("SMP3-ARRIVAL-MESSAGE-V1"))
	mac.Write(w[:52])
	copy(w[52:], mac.Sum(nil))
	return w
}

func (t *streamArrivalTracker) decode(w []byte) (arrivalMessage, error) {
	if len(w) != StreamArrivalMessageSize || string(w[:8]) != "SMP3ARV1" || w[8] != 1 ||
		(w[9] != 1 && w[9] != 2) || (w[10] != 1 && w[10] != 2) ||
		LegID(w[11]) != t.identity.LegID || !hmac.Equal(w[12:28], t.identity.SessionID[:]) {
		return arrivalMessage{}, errArrivalMessage
	}
	mac := hmac.New(sha256.New, t.key[:])
	mac.Write([]byte("SMP3-ARRIVAL-MESSAGE-V1"))
	mac.Write(w[:52])
	if !hmac.Equal(w[52:], mac.Sum(nil)) {
		return arrivalMessage{}, errArrivalMessage
	}
	m := arrivalMessage{kind: w[9], direction: StreamRTTDirection(w[10]), token: binary.BigEndian.Uint64(w[28:36]),
		arrivalCounter: arrivalCounter{binary.BigEndian.Uint64(w[36:44]), binary.BigEndian.Uint64(w[44:52])}}
	if m.token == 0 || (m.kind == 1 && (m.elapsed != 0 || m.total != 0)) {
		return arrivalMessage{}, errArrivalMessage
	}
	return m, nil
}

func (t *streamArrivalTracker) request(token uint64, now time.Time) []byte {
	t.mu.Lock()
	defer t.mu.Unlock()
	if token == 0 || (t.pending != 0 && now.Sub(t.pendingAt) < StreamRTTProbeTimeout) {
		return nil
	}
	t.pending, t.pendingAt = token, now
	return t.encode(arrivalMessage{kind: 1, direction: t.identity.Direction, token: token})
}

func (t *streamArrivalTracker) cancel(token uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.pending == token {
		t.pending = 0
	}
}

// handle never retires ledger entries or advances a cumulative ACK frontier.
func (t *streamArrivalTracker) handle(w []byte, now time.Time) ([]byte, error) {
	m, err := t.decode(w)
	if err != nil {
		return nil, err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if m.kind == 1 {
		if m.direction == t.identity.Direction {
			return nil, errArrivalMessage
		}
		if m.token <= t.lastPeerToken {
			return nil, nil
		}
		t.lastPeerToken = m.token
		elapsed := now.Sub(t.started)
		if elapsed <= 0 {
			return nil, nil
		}
		return t.encode(arrivalMessage{kind: 2, direction: m.direction, token: m.token,
			arrivalCounter: arrivalCounter{uint64(elapsed), t.bytes.Load()}}), nil
	}
	if m.direction != t.identity.Direction {
		return nil, errArrivalMessage
	}
	if m.token != t.pending || t.pending == 0 {
		return nil, nil
	}
	t.pending = 0
	latency := now.Sub(t.pendingAt)
	if latency < 0 || latency >= StreamRTTProbeTimeout {
		return nil, nil
	}
	previous := t.baseline
	if t.haveBaseline && m.elapsed <= previous.elapsed {
		return nil, nil
	}
	t.baseline, t.haveBaseline = m.arrivalCounter, true
	if previous.elapsed == 0 || m.total < previous.total || m.elapsed-previous.elapsed > uint64(30*time.Second) {
		t.snapshot.Store(nil)
		return nil, nil
	}
	window := time.Duration(m.elapsed - previous.elapsed)
	delta := m.total - previous.total
	t.snapshot.Store(&StreamArrivalFeedback{Identity: t.identity, TotalBytes: m.total, DeltaBytes: delta,
		Window: window, RequestRoundtrip: latency, ObservedBytesPerSecond: float64(delta) / window.Seconds(),
		ObservedAt: now, ValidUntil: t.pendingAt.Add(StreamRTTProbeTimeout)})
	return nil, nil
}

func (t *streamArrivalTracker) feedback(now time.Time) (StreamArrivalFeedback, bool) {
	s := t.snapshot.Load()
	if s == nil || now.Before(s.ObservedAt) || !now.Before(s.ValidUntil) {
		return StreamArrivalFeedback{}, false
	}
	return *s, true
}

// ShadowArrivalFeedback is a nonblocking snapshot read. Retired generations
// cannot be selected by observers, even if their worker still holds a reference.
func (c *StreamEngine) ShadowArrivalFeedback(id LegID) (StreamArrivalFeedback, bool) {
	if int(id) >= len(c.arrivalViews) {
		return StreamArrivalFeedback{}, false
	}
	select {
	case <-c.done:
		return StreamArrivalFeedback{}, false
	default:
	}
	leg := c.arrivalViews[id].Load()
	if leg == nil || leg.closed.Load() || leg.arrival == nil {
		return StreamArrivalFeedback{}, false
	}
	feedback, ok := leg.arrival.feedback(time.Now())
	return feedback, ok && c.arrivalViews[id].Load() == leg && !leg.closed.Load()
}

// ShadowArrivalShares reports diagnostic proportions, NOT scheduler weights.
// Empty/idle/expired legs make the set unavailable rather than guessing capacity.
func (c *StreamEngine) ShadowArrivalShares() (map[LegID]float64, bool) {
	shares := make(map[LegID]float64)
	var views [MaxStreamLegIDCount]*streamLeg
	total := float64(0)
	for id := 0; id < c.maxActiveLegs; id++ {
		leg := c.arrivalViews[id].Load()
		views[id] = leg
		if leg == nil || leg.closed.Load() {
			continue
		}
		s, ok := c.ShadowArrivalFeedback(LegID(id))
		if !ok || s.DeltaBytes == 0 {
			return nil, false
		}
		shares[LegID(id)] = s.ObservedBytesPerSecond
		total += s.ObservedBytesPerSecond
	}
	if total <= 0 {
		return nil, false
	}
	for id := 0; id < c.maxActiveLegs; id++ {
		if c.arrivalViews[id].Load() != views[id] {
			return nil, false
		}
	}
	for id, rate := range shares {
		shares[id] = rate / total
	}
	return shares, true
}

func (c *StreamEngine) arrivalLoop(leg *streamLeg) {
	ticker := time.NewTicker(streamRTTProbeInterval)
	defer ticker.Stop()
	for {
		// CAS prevents wraparound/token reuse, including across leg replacement.
		old := c.arrivalToken.Load()
		if old != ^uint64(0) && c.arrivalToken.CompareAndSwap(old, old+1) {
			if wire := leg.arrival.request(old+1, time.Now()); wire != nil {
				select {
				case leg.control <- legControl{typ: byte(StreamFrameArrival), data: wire}:
				default:
					leg.arrival.cancel(old + 1)
				}
			}
		}
		select {
		case <-ticker.C:
		case <-leg.done:
			return
		case <-c.done:
			return
		}
	}
}

func (c *StreamEngine) handleArrival(leg *streamLeg, wire []byte) error {
	if leg.arrival == nil {
		return errArrivalMessage
	}
	echo, err := leg.arrival.handle(wire, time.Now())
	if err != nil {
		return err
	}
	if echo != nil {
		select {
		case leg.control <- legControl{typ: byte(StreamFrameArrival), data: echo}:
		default:
		}
	}
	return nil
}

func (c *StreamEngine) creditUniqueArrival(frame dataFrame) {
	if !c.cfg.ExperimentalArrivalFeedback {
		return
	}
	leg := c.arrivalViews[frame.leg].Load()
	if leg != nil && leg.generation == frame.generation && leg.arrival != nil && !leg.closed.Load() {
		leg.arrival.bytes.Add(uint64(len(frame.data)))
	}
}
