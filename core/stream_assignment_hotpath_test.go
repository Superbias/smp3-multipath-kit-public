package smp3core

import (
	"fmt"
	"testing"
	"time"
)

// Keep DATA ownership, admission and ACK retirement in the measured path.
// The fixture has no network or timer sleeps, so this measures Core work only.
func assignmentHotpathFixture(tb testing.TB, n int, pathAware bool) *StreamEngine {
	tb.Helper()
	c := slowLegUnitEngine()
	c.cfg.ExperimentalPathAware = pathAware
	c.pathRTTCache = newStreamRTTProbeCacheForLegs(c.maxActiveLegs)
	for id := 0; id < n; id++ {
		binding := StreamPathBinding{LegID: LegID(id), CarrierID: fmt.Sprint(id), Generation: 1}
		key := [32]byte{byte(id + 1)}
		if err := c.pathRTTCache.bindLeg(binding, testStreamPathAuth(binding, key)); err != nil {
			tb.Fatal(err)
		}
		identity := StreamPathIdentity{LegID: binding.LegID, CarrierID: binding.CarrierID,
			Generation: 1, Direction: StreamRTTClientToServer}
		c.legs[uint8(id)] = &streamLeg{id: uint8(id), generation: 1,
			pathRTTEnabled: pathAware, pathIdentity: identity}
		c.legs[uint8(id)].priorMbps.Store(100)
		c.legGeneration[id].Store(1)
		c.pathRTTCache.recordSampleLocked(identity, time.Duration(id+1)*20*time.Millisecond, time.Now())
	}
	return c
}

func BenchmarkAggregationAssignmentHotpath(b *testing.B) {
	for _, n := range []int{2, 8, 16} {
		for _, enabled := range []bool{false, true} {
			b.Run(fmt.Sprintf("legs%d/path%t", n, enabled), func(b *testing.B) {
				c := assignmentHotpathFixture(b, n, enabled)
				payload := make([]byte, 64<<10)
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					now := time.Now()
					r := c.txLedger.Add(payload, now)
					leg := c.assignBenchmark(r, &benchmarkAssignment{})
					if leg == nil {
						b.Fatal("assignment rejected with empty ledger")
					}
					c.txLedger.MarkAttemptSent(r, LegID(leg.id), false, now)
					c.txLedger.ApplyACK(r.Sequence()+1, now)
				}
			})
		}
	}
}

func TestAggregationRTTBatchSafety(t *testing.T) {
	for _, n := range []int{2, 8, 16} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			c := assignmentHotpathFixture(t, n, true)
			legs := c.availableLegs()
			var scores [MaxStreamLegIDCount]float64
			if !c.pathRTTScorePenalties(legs, scores[:]) {
				t.Fatal("fresh authenticated feedback rejected")
			}
			for _, leg := range legs {
				want := float64((time.Duration(leg.id+1) * 20 * time.Millisecond).Nanoseconds()) / 8000
				if scores[leg.id] != want {
					t.Fatalf("leg%d score=%g want=%g", leg.id, scores[leg.id], want)
				}
			}
			// An old concrete Carrier must not acquire its replacement's RTT.
			old := legs[n-1]
			identity := old.pathIdentity
			identity.Generation++
			replacement := &streamLeg{id: old.id, generation: 2,
				pathRTTEnabled: true, pathIdentity: identity}
			replacement.priorMbps.Store(100)
			c.legs[old.id] = replacement
			if got := c.pathRTTScorePenalty(old); got != 0 {
				t.Fatalf("retired pointer received penalty %g", got)
			}
			if c.pathRTTScorePenalties(c.availableLegs(), scores[:]) {
				t.Fatal("old-generation cache accepted for replacement")
			}
			// A partially filled score array must not bias assignment when any
			// active Carrier lacks feedback. Equal weights still split equally.
			var selected = make([]int, n)
			payload := make([]byte, 64<<10)
			for i := 0; i < n*2; i++ {
				now := time.Now()
				r := c.txLedger.Add(payload, now)
				leg := c.assignBenchmark(r, &benchmarkAssignment{})
				if leg == nil {
					t.Fatal("missing feedback blocked baseline assignment")
				}
				selected[leg.id]++
				c.txLedger.ApplyACK(r.Sequence()+1, now)
			}
			for id, count := range selected {
				if count != 2 {
					t.Fatalf("fallback allocation=%v; leg%d want 2", selected, id)
				}
			}
			c.legs[old.id] = old
			c.admission.legs[0].restricted = true
			if c.pathRTTScorePenalties(legs, scores[:]) {
				t.Fatal("restriction must disable RTT bias for the whole decision")
			}
		})
	}
}
