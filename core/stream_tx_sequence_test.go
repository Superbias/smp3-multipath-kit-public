package smp3core

import (
	"bytes"
	"io"
	"net"
	"sync"
	"testing"
	"time"
)

func TestTXSequenceOptInBoundedConcurrent(t *testing.T) {
	var telemetry StreamTelemetry
	telemetry.recordDataTXSequence(StreamDataTXSequenceEvent{}, time.Time{})
	if events, _ := telemetry.DataTXSequenceEvents(); len(events) != 0 {
		t.Fatal("trace enabled by default")
	}
	telemetry.EnableDataTXSequenceEvents()
	var group sync.WaitGroup
	for leg := 0; leg < 8; leg++ {
		group.Add(1)
		go func(id int) {
			defer group.Done()
			for i := 0; i < 2200; i++ {
				telemetry.recordDataTXSequence(StreamDataTXSequenceEvent{Sequence: uint64(i), LegID: uint8(id), Generation: 9, Stage: "test"}, time.Time{})
				if i%100 == 0 {
					telemetry.DataTXSequenceEvents()
				}
			}
		}(leg)
	}
	group.Wait()
	events, dropped := telemetry.DataTXSequenceEvents()
	if len(events) != StreamDataTXSequenceEventLimit || dropped != 8*2200-StreamDataTXSequenceEventLimit {
		t.Fatalf("len=%d dropped=%d", len(events), dropped)
	}
	for i, e := range events {
		if e.EventIndex != uint64(i+1) || e.Generation != 9 || (i > 0 && e.ElapsedNS < events[i-1].ElapsedNS) {
			t.Fatal("identity/order lost")
		}
	}
	events[0].Stage = "changed"
	if again, _ := telemetry.DataTXSequenceEvents(); again[0].Stage == "changed" {
		t.Fatal("snapshot aliases trace")
	}
}

func TestTXSequenceActualWriterStages(t *testing.T) {
	telemetry := new(StreamTelemetry)
	telemetry.EnableDataTXSequenceEvents()
	cfg := testStreamConfig()
	cfg.Telemetry = telemetry
	cfg.SchedulerMode, cfg.CapacityMode = StreamSchedulerAggregation, StreamCapacityDynamic
	c, app := NewStreamEngine(cfg)
	defer c.Close()
	local, peer := net.Pipe()
	defer peer.Close()
	if err := c.AttachLeg(0, local, nil); err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("x"), 128)
	written := make(chan error, 1)
	go func() { _, err := app.Write(payload); written <- err }()
	peer.SetReadDeadline(time.Now().Add(time.Second))
	h, err := ReadStreamFrameHeader(peer)
	if err != nil || h.Type != StreamFrameData {
		t.Fatalf("header=%+v err=%v", h, err)
	}
	got := make([]byte, h.Length)
	if _, err := io.ReadFull(peer, got); err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("payload: %v", err)
	}
	if err := <-written; err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		events, dropped := telemetry.DataTXSequenceEvents()
		if len(events) < 4 {
			time.Sleep(time.Millisecond)
			continue
		}
		want := []string{"assigned", "dequeue", "attempt_enter", "write_return"}
		if len(events) != 4 || dropped != 0 {
			t.Fatalf("events=%+v dropped=%d", events, dropped)
		}
		for i, e := range events {
			if e.Stage != want[i] || e.Sequence != 0 || e.LegID != 0 || e.Generation == 0 {
				t.Fatalf("stage %d: %+v", i, e)
			}
		}
		last := events[3]
		if !last.Attempted || last.Failed || last.WriteStartedNS < events[2].ElapsedNS || last.ElapsedNS < last.WriteStartedNS || last.WireBytes != int64(StreamFrameHeaderSize+len(payload)) {
			t.Fatalf("bad write evidence: %+v", last)
		}
		return
	}
	t.Fatal("missing actual writer trace")
}
