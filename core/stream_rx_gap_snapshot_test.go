package smp3core

import (
	"testing"
	"time"
)

func TestLightSnapshotReportsActualRXGap(t *testing.T) {
	c, _ := NewStreamEngine(testStreamConfig())
	defer c.Close()
	w := NewStreamRXWindow(16)
	if _, err := w.Insert(StreamRXFrame{Sequence: 1, Payload: []byte("b")}, time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	c.syncRXStatsFromWindow(w)
	full, light := c.Snapshot(), c.TelemetrySnapshot()
	if full.RxGapAge < time.Second || light.RxGapAge < time.Second || light.RxMaxGapAge < time.Second {
		t.Fatalf("missing live gap: full=%v light=%v max=%v", full.RxGapAge, light.RxGapAge, light.RxMaxGapAge)
	}
	w.Insert(StreamRXFrame{Sequence: 0, Payload: []byte("a")}, time.Now())
	w.CommitReady(time.Now())
	w.PopContiguous()
	w.CommitReady(time.Now())
	c.syncRXStatsFromWindow(w)
	if got := c.TelemetrySnapshot(); got.RxGapAge != 0 || got.RxPendingFrames != 0 || got.RxMaxGapAge < time.Second {
		t.Fatalf("gap clear lost lifetime maximum: %+v", got)
	}
	// A clock correction must not create negative durations.
	c.rxGapSinceUnixNs.Store(time.Now().Add(time.Hour).UnixNano())
	if c.TelemetrySnapshot().RxGapAge < 0 {
		t.Fatal("negative gap duration")
	}
}
