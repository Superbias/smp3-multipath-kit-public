package smp3core

import (
	"bytes"
	"io"
	"testing"
	"time"
)

// Delivery of an earlier frame must release its sender's budget even when a
// subsequent buffered frame cannot yet be consumed by the destination app.
func TestACKProgressDuringContiguousDrainBackpressure(t *testing.T) {
	engine, app, peer := p0eNewEngine(t)
	first := bytes.Repeat([]byte("a"), 8192)
	second := bytes.Repeat([]byte("b"), 8192)
	if err := p0eWriteFrame(peer, StreamFrameData, 1, second); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for engine.rxPendingFrames.Load() != 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if engine.rxPendingFrames.Load() != 1 {
		t.Fatal("future frame did not enter the reorder window")
	}
	if err := p0eWriteFrame(peer, StreamFrameData, 0, first); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(first))
	if _, err := io.ReadFull(app, got); err != nil || !bytes.Equal(got, first) {
		t.Fatalf("first delivery: %v", err)
	}
	// Leave frame 1 blocked in pipeConn.Write. It must not postpone ACK 1.
	if err := peer.SetReadDeadline(time.Now().Add(500 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	header, err := ReadStreamFrameHeader(peer)
	_ = peer.SetReadDeadline(time.Time{})
	if err != nil {
		t.Fatalf("delivered frame's ACK stalled behind a later app write: %v", err)
	}
	if header.Type != StreamFrameACK || header.Value != 1 {
		t.Fatalf("ACK before second app read = %+v, want ACK 1", header)
	}
	got = make([]byte, len(second))
	if _, err := io.ReadFull(app, got); err != nil || !bytes.Equal(got, second) {
		t.Fatalf("second delivery: %v", err)
	}
	_ = p0eWaitFrame(t, peer, func(h StreamFrameHeader) bool {
		return h.Type == StreamFrameACK && h.Value == 2
	})
}

func TestACKDoesNotAdvanceForPartialAppDelivery(t *testing.T) {
	engine, app, peer := p0eNewEngine(t)
	payload := bytes.Repeat([]byte("x"), 8192)
	if err := p0eWriteFrame(peer, StreamFrameData, 0, payload); err != nil {
		t.Fatal(err)
	}
	var one [1]byte
	if _, err := io.ReadFull(app, one[:]); err != nil {
		t.Fatal(err)
	}
	if engine.ackNext.Load() != 0 || engine.rxDeliveredBytes.Load() != 0 {
		t.Fatal("partial destination read acknowledged a complete frame")
	}
	if _, err := io.CopyN(io.Discard, app, int64(len(payload)-1)); err != nil {
		t.Fatal(err)
	}
	_ = p0eWaitFrame(t, peer, func(h StreamFrameHeader) bool {
		return h.Type == StreamFrameACK && h.Value == 1
	})
}
