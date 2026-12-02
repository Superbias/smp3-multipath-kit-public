package smp3core

import (
	"testing"
	"time"
)

func TestCapacityACKLowerBoundReopensLowPrior(t *testing.T) {
	e := newStreamCapacityEstimator([]uint32{128, 500}, 64<<10)
	start := time.Unix(100, 0)
	for i := 0; i < 2; i++ {
		at := start.Add(time.Duration(i) * time.Second)
		e.admit(0, 32<<20, false, at)
		e.ack(0, 32<<20, at.Add(time.Second))
		weight := e.weight(0, 128)
		if i == 0 && weight != 128 {
			t.Fatalf("one unconfirmed window changed weight: %g", weight)
		}
	}
	if got := e.weight(0, 128); got <= 128 || got > (32<<20)*8/1e6 {
		t.Fatalf("two admitted, useful ACK windows cannot raise low prior: %g Mbps", got)
	}
}

func TestCapacityACKLowerBoundRejectsBurstAndOldBacklog(t *testing.T) {
	for _, kind := range []string{"low_service", "old_backlog", "reconnect", "idle"} {
		t.Run(kind, func(t *testing.T) {
			e := newStreamCapacityEstimator([]uint32{128}, 64<<10)
			start := time.Unix(100, 0)
			e.admit(0, 32<<20, false, start)
			e.ack(0, 32<<20, start.Add(time.Second))
			at := start.Add(time.Second)
			if kind == "reconnect" {
				e.reset(0, at)
			}
			if kind == "idle" {
				at = at.Add(10 * time.Second)
			}
			bytes := uint64(32 << 20)
			if kind == "low_service" {
				bytes = 1 << 20
			}
			if kind != "old_backlog" {
				e.admit(0, bytes, false, at)
			}
			e.ack(0, bytes, at.Add(time.Second))
			if got := e.weight(0, 128); got != 128 {
				t.Fatalf("%s produced unsupported capacity: %g", kind, got)
			}
		})
	}
}

func TestCapacityACKLowerBoundCanConfirmFurtherGrowth(t *testing.T) {
	e := newStreamCapacityEstimator([]uint32{128}, 64<<10)
	start := time.Unix(100, 0)
	for i := 0; i < 2; i++ {
		at := start.Add(time.Duration(i) * time.Second)
		e.admit(0, 32<<20, false, at)
		e.ack(0, 32<<20, at.Add(time.Second))
	}
	before := e.weight(0, 128)
	for i := 2; i < 4; i++ {
		at := start.Add(time.Duration(i) * time.Second)
		e.admit(0, 64<<20, false, at)
		e.ack(0, 64<<20, at.Add(time.Second))
		if i == 2 && e.weight(0, 128) != before {
			t.Fatal("unconfirmed faster window changed a learned estimate")
		}
	}
	if e.weight(0, 128) <= before {
		t.Fatal("first lower bound permanently capped further learning")
	}
}
