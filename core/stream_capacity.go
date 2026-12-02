package smp3core

import (
	"math"
	"sync"
	"time"
)

// StreamCapacityMode controls the source of aggregation weights. Fixed is the
// compatibility default; Dynamic is explicit opt-in and only has an effect in
// StreamSchedulerAggregation.
type StreamCapacityMode uint8

const (
	StreamCapacityFixed StreamCapacityMode = iota
	StreamCapacityDynamic
)

type streamCapacityLeg struct {
	baseline, raw, estimate float64 // bytes per second
	confidence              float64
	windowStart, lastValid  time.Time
	windowBytes             uint64
	windowAdmittedBytes     uint64
	windowSaturatedBytes    uint64
	demand                  bool
	valid                   bool
	samples                 uint64
	sampleReason            string
	upwardWindows           uint8
	upwardBPS               float64
}

type streamCapacityEstimator struct {
	mu       sync.Mutex
	legs     []streamCapacityLeg
	minBytes uint64
	window   time.Duration
}

func newStreamCapacityEstimator(weights []uint32, chunk int) *streamCapacityEstimator {
	count := len(weights)
	if count < 2 {
		count = 2
	}
	return newStreamCapacityEstimatorForLegs(weights, chunk, count)
}

func newStreamCapacityEstimatorForLegs(weights []uint32, chunk, legCount int) *streamCapacityEstimator {
	if legCount < 1 || legCount > MaxStreamLegIDCount {
		legCount = 2
	}
	e := &streamCapacityEstimator{window: time.Second, legs: make([]streamCapacityLeg, legCount)}
	if chunk <= 0 {
		chunk = 64 * 1024
	}
	e.minBytes = uint64(chunk * 4)
	for i := range e.legs {
		mbps := uint32(1)
		if i < len(weights) && weights[i] > 0 {
			mbps = weights[i]
		}
		e.legs[i].baseline = float64(mbps) * 1e6 / 8
		e.legs[i].estimate = e.legs[i].baseline
	}
	return e
}

func (e *streamCapacityEstimator) reset(id uint8, now time.Time) {
	if e == nil || int(id) >= len(e.legs) {
		return
	}
	e.mu.Lock()
	leg := &e.legs[id]
	// A reconnect is not service evidence. Preserve learned low capacity.
	if leg.samples == 0 {
		leg.raw, leg.estimate, leg.confidence = 0, leg.baseline, 0
	}
	leg.windowStart = now
	leg.windowBytes, leg.windowAdmittedBytes, leg.windowSaturatedBytes = 0, 0, 0
	leg.demand = false
	leg.upwardWindows, leg.upwardBPS = 0, 0
	leg.sampleReason = "reconnect_preserved"
	e.mu.Unlock()
}

// Recover is optional provider functionality, called only after bounded,
// unique-copy ACK probation; handshake/write success never invokes it.
func (e *streamCapacityEstimator) Recover(id uint8, seedMbps float64, now time.Time) {
	if e == nil || int(id) >= len(e.legs) {
		return
	}
	e.mu.Lock()
	leg := &e.legs[id]
	seed := seedMbps * 1e6 / 8
	if seed < leg.baseline {
		seed = leg.baseline
	}
	// This is an optimistic scheduling seed after unique-copy probation, not
	// a measurement of physical capacity. Ordinary budgets remain authoritative.
	leg.estimate, leg.confidence = seed, 1
	leg.windowStart = now
	leg.sampleReason = "unique_probe_seed"
	leg.windowBytes, leg.windowAdmittedBytes, leg.windowSaturatedBytes = 0, 0, 0
	leg.demand = false
	leg.upwardWindows, leg.upwardBPS = 0, 0
	e.mu.Unlock()
}

func (e *streamCapacityEstimator) admit(id uint8, bytes uint64, saturated bool, now time.Time) {
	if e == nil || int(id) >= len(e.legs) || bytes == 0 {
		return
	}
	e.mu.Lock()
	leg := &e.legs[id]
	if leg.windowStart.IsZero() || (!leg.demand && leg.windowBytes == 0 && leg.windowAdmittedBytes == 0 && now.Sub(leg.windowStart) > 4*e.window) {
		leg.upwardWindows, leg.upwardBPS = 0, 0
		leg.windowStart = now
	}
	leg.windowAdmittedBytes += bytes
	if saturated {
		leg.demand = true
		leg.windowSaturatedBytes += bytes
	}
	e.mu.Unlock()
}

func (e *streamCapacityEstimator) ack(id uint8, bytes uint64, now time.Time) {
	if e == nil || int(id) >= len(e.legs) || bytes == 0 {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	leg := &e.legs[id]
	if leg.windowStart.IsZero() {
		leg.windowStart = now
	}
	leg.windowBytes += bytes
	if now.Sub(leg.windowStart) < e.window {
		return
	}
	// A single full queue observation is not enough to declare a path
	// capacity-limited. Require meaningful saturated service opportunity in the
	// same window; this prevents scheduler under-service from teaching the
	// estimator an artificially low capacity.
	// Keep sub-threshold windows instead of discarding every slow-path ACK.
	// Four seconds bounds accumulation; at very low rates a single full frame
	// is useful evidence once its serialization interval has elapsed.
	bounded := now.Sub(leg.windowStart) >= 4*e.window
	if !bounded && (leg.windowBytes < e.minBytes || leg.windowSaturatedBytes < e.minBytes) && leg.demand {
		leg.sampleReason = "accumulating_low_rate"
		return
	}
	saturatedEnough := (leg.windowSaturatedBytes >= e.minBytes || (bounded && leg.windowSaturatedBytes > 0)) &&
		(leg.windowAdmittedBytes == 0 || leg.windowSaturatedBytes*5 >= leg.windowAdmittedBytes*4)
	// A full physical queue is required to infer LOWER capacity. It is not
	// required to prove that useful service already exceeds a low prior: the
	// ordinary byte budget can prevent that queue from ever becoming full.
	// Confirm two consecutive windows, use their smaller rate, and require at
	// least as many newly admitted bytes as ACKed bytes to reject backlog drain.
	raw := float64(leg.windowBytes) / now.Sub(leg.windowStart).Seconds()
	ceiling := math.Max(leg.baseline, leg.estimate)
	upward := !saturatedEnough && leg.windowBytes >= e.minBytes &&
		leg.windowAdmittedBytes >= leg.windowBytes && raw > ceiling*1.05 &&
		!math.IsNaN(raw) && !math.IsInf(raw, 0)
	if upward {
		if leg.upwardWindows == 0 {
			leg.upwardBPS = raw
		} else {
			leg.upwardBPS = math.Min(leg.upwardBPS, raw)
		}
		if leg.upwardWindows < 2 {
			leg.upwardWindows++
		}
	} else {
		leg.upwardWindows, leg.upwardBPS = 0, 0
	}
	if leg.demand && saturatedEnough && (leg.windowBytes >= e.minBytes || (bounded && leg.windowBytes > 0)) {
		raw := float64(leg.windowBytes) / now.Sub(leg.windowStart).Seconds()
		if raw > 0 && math.IsInf(raw, 0) == false && math.IsNaN(raw) == false {
			leg.raw = raw
			if leg.samples == 0 {
				leg.estimate = raw
			} else {
				leg.estimate = leg.estimate*0.4 + raw*0.6
			}
			leg.confidence += (1 - leg.confidence) * 0.45
			if leg.confidence > 1 {
				leg.confidence = 1
			}
			leg.lastValid, leg.valid = now, true
			leg.samples++
			leg.sampleReason = "saturated_service"
			// Repeated measured low service must outrank a cold high prior.
			if leg.samples >= 2 && raw < leg.baseline*0.25 {
				leg.confidence = 1
			}
		}
	} else if upward && leg.upwardWindows >= 2 {
		leg.raw = leg.upwardBPS
		leg.estimate = math.Max(leg.estimate, leg.upwardBPS)
		leg.confidence += (1 - leg.confidence) * 0.45
		leg.lastValid, leg.valid = now, true
		leg.samples++
		leg.sampleReason = "confirmed_ack_lower_bound"
		leg.upwardWindows, leg.upwardBPS = 0, 0
	} else if leg.valid && !saturatedEnough && leg.windowBytes >= e.minBytes {
		leg.sampleReason = "under_demand_probe"
		// Under-demand alone is not evidence for a higher capacity. Reopen a
		// previously reduced estimate with a slow passive probe when the observed
		// ACK rate is not materially below it. A recovered path can be scheduled
		// below its true capacity, so waiting for raw > estimate*1.05 forever
		// would permanently strand it at the old estimate. Saturated windows
		// remain authoritative and can pull the estimate down again.
		raw := float64(leg.windowBytes) / now.Sub(leg.windowStart).Seconds()
		if raw > 0 && raw >= leg.estimate*0.8 {
			leg.raw = raw
			// Require a substantial fraction of the configured prior before
			// reopening. A persistently 80 Mbps path with a 200 Mbps prior must
			// not drift upward merely because its reduced entitlement is no
			// longer queue-saturated, while a recovered 200 Mbps path can probe.
			if leg.baseline > leg.estimate && raw >= leg.baseline*0.70 {
				// Probe at most 15% of the remaining prior gap per window.
				leg.estimate += (leg.baseline - leg.estimate) * 0.15
			} else if raw > leg.estimate*1.05 && leg.estimate < leg.baseline {
				if raw > leg.baseline {
					raw = leg.baseline
				}
				leg.estimate = leg.estimate*0.4 + raw*0.6
			}
		}
	}
	if !saturatedEnough && !leg.valid {
		leg.sampleReason = "insufficient_saturation"
	}
	// Demand-limited and idle windows deliberately freeze the previous estimate.
	leg.windowStart, leg.windowBytes, leg.windowAdmittedBytes, leg.windowSaturatedBytes, leg.demand = now, 0, 0, 0, false
}

func (e *streamCapacityEstimator) SampleReason() (reason [2]string) {
	if e == nil {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	for id, leg := range e.legs {
		if id >= len(reason) {
			break
		}
		reason[id] = leg.sampleReason
	}
	return
}

func (e *streamCapacityEstimator) weight(id uint8, base float64) float64 {
	if e == nil || int(id) >= len(e.legs) {
		return base
	}
	e.mu.Lock()
	leg := e.legs[id]
	w := leg.baseline*(1-leg.confidence) + leg.estimate*leg.confidence
	e.mu.Unlock()
	if w <= 0 || math.IsNaN(w) || math.IsInf(w, 0) {
		return base
	}
	// A configured low prior must not cap a proved recovery forever. Abrupt
	// optimistic estimates are contained by independent ordinary admission.
	if w < 0.1*1e6/8 {
		w = 0.1 * 1e6 / 8
	}
	return w * 8 / 1e6
}

func (e *streamCapacityEstimator) snapshot() (raw, estimate, confidence [2]float64, valid [2]bool) {
	if e == nil {
		return
	}
	e.mu.Lock()
	for i, leg := range e.legs {
		if i >= len(raw) {
			break
		}
		raw[i], estimate[i], confidence[i], valid[i] = leg.raw, leg.estimate, leg.confidence, leg.valid
	}
	e.mu.Unlock()
	return
}

func (e *streamCapacityEstimator) telemetryByLeg() []StreamCapacityLegTelemetry {
	if e == nil {
		return nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	rows := make([]StreamCapacityLegTelemetry, len(e.legs))
	for i, leg := range e.legs {
		rows[i] = StreamCapacityLegTelemetry{LegID: uint8(i), RawBPS: leg.raw, EstimateBPS: leg.estimate, Confidence: leg.confidence, Valid: leg.valid, Demand: leg.demand, SampledAt: leg.lastValid, SampleReason: leg.sampleReason}
	}
	return rows
}

func (e *streamCapacityEstimator) sampleReasonByLeg() []string {
	if e == nil {
		return nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	reasons := make([]string, len(e.legs))
	for i, leg := range e.legs {
		reasons[i] = leg.sampleReason
	}
	return reasons
}

func (e *streamCapacityEstimator) telemetry() (raw, estimate, confidence [2]float64, valid, demand [2]bool, sampled [2]time.Time) {
	if e == nil {
		return
	}
	e.mu.Lock()
	for i, leg := range e.legs {
		if i >= len(raw) {
			break
		}
		raw[i], estimate[i], confidence[i], valid[i] = leg.raw, leg.estimate, leg.confidence, leg.valid
		demand[i], sampled[i] = leg.demand, leg.lastValid
	}
	e.mu.Unlock()
	return
}
