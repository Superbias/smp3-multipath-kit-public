package smp3core

import (
	"sync"
	"time"
)

// StreamDataTXSequenceEvent is opt-in, payload-free local timing evidence.
// WriteStartedNS reuses the existing write-boundary timestamp, recorded only
// after return: tracing adds no callback between that timestamp and the write.
// Local write success is not a peer delivery acknowledgment.
type StreamDataTXSequenceEvent struct {
	EventIndex     uint64 `json:"event_index"`
	Sequence       uint64 `json:"sequence"`
	LegID          uint8  `json:"leg_id"`
	Generation     uint64 `json:"generation"`
	Stage          string `json:"stage"`
	ElapsedNS      int64  `json:"elapsed_ns"`
	WriteStartedNS int64  `json:"write_started_ns,omitempty"`
	PayloadBytes   int    `json:"payload_bytes"`
	WireBytes      int64  `json:"wire_bytes,omitempty"`
	Attempted      bool   `json:"attempted"`
	Failed         bool   `json:"failed"`
	Rescue         bool   `json:"rescue"`
}

const StreamDataTXSequenceEventLimit = 16384

type streamTXSequenceTrace struct {
	mu      sync.Mutex
	start   time.Time
	events  []StreamDataTXSequenceEvent
	dropped uint64
}

// EnableDataTXSequenceEvents must be called before starting the engine.
func (t *StreamTelemetry) EnableDataTXSequenceEvents() {
	if t != nil {
		t.txSequence.CompareAndSwap(nil, &streamTXSequenceTrace{start: time.Now()})
	}
}

func (t *StreamTelemetry) recordDataTXSequence(event StreamDataTXSequenceEvent, writeStarted time.Time) {
	if t == nil {
		return
	}
	trace := t.txSequence.Load()
	if trace == nil {
		return
	}
	trace.mu.Lock()
	defer trace.mu.Unlock()
	if len(trace.events) == StreamDataTXSequenceEventLimit {
		trace.dropped++
		return
	}
	event.EventIndex = uint64(len(trace.events) + 1)
	event.ElapsedNS = time.Since(trace.start).Nanoseconds()
	if !writeStarted.IsZero() {
		event.WriteStartedNS = writeStarted.Sub(trace.start).Nanoseconds()
	}
	trace.events = append(trace.events, event)
}

// DataTXSequenceEvents returns a detached, bounded snapshot; regular telemetry
// does not copy this trace. Durations are monotonic and local to this session.
func (t *StreamTelemetry) DataTXSequenceEvents() ([]StreamDataTXSequenceEvent, uint64) {
	if t == nil {
		return nil, 0
	}
	trace := t.txSequence.Load()
	if trace == nil {
		return nil, 0
	}
	trace.mu.Lock()
	defer trace.mu.Unlock()
	return append([]StreamDataTXSequenceEvent(nil), trace.events...), trace.dropped
}
