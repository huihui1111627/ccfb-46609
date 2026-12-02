package scheduler

import (
	"testing"

	"skiagent/internal/node"
	"skiagent/internal/types"
)

func ledger(cap, alloc, inflight types.Resources) node.Ledger {
	return node.Ledger{Capacity: cap, Allocated: alloc, ReservedInflight: inflight}
}

func TestEvaluateAdmitWhenFree(t *testing.T) {
	l := ledger(
		types.Resources{CPUMilli: 1000, MemBytes: 1000},
		types.Resources{CPUMilli: 400, MemBytes: 400},
		types.Resources{},
	)
	if v := New().Evaluate(l, types.Resources{CPUMilli: 500, MemBytes: 500}); v.Verdict != VerdictAdmit {
		t.Fatalf("expected admit, got %+v", v)
	}
}

func TestEvaluateTemporaryReportsExactShortfall(t *testing.T) {
	l := ledger(
		types.Resources{CPUMilli: 1000, MemBytes: 1000},
		types.Resources{CPUMilli: 800, MemBytes: 900},
		types.Resources{CPUMilli: 100, MemBytes: 0}, // rule-5 reservation also eats free CPU
	)
	// Free CPU = 100, free mem = 100. Need 300/150 -> short 200/50.
	v := New().Evaluate(l, types.Resources{CPUMilli: 300, MemBytes: 150})
	if v.Verdict != VerdictTemporary {
		t.Fatalf("expected temporary, got %+v", v)
	}
	if v.CPU != 200 || v.Mem != 50 {
		t.Fatalf("shortfall = %dm/%d want 200m/50", v.CPU, v.Mem)
	}
}

func TestEvaluateImpossibleAgainstTotal(t *testing.T) {
	l := ledger(
		types.Resources{CPUMilli: 1000, MemBytes: 1000},
		types.Resources{CPUMilli: 100, MemBytes: 100},
		types.Resources{},
	)
	v := New().Evaluate(l, types.Resources{CPUMilli: 1200, MemBytes: 50})
	if v.Verdict != VerdictImpossible || v.CPU != 200 {
		t.Fatalf("expected impossible with 200m CPU gap, got %+v", v)
	}
}

func TestInflightReservationCountsAsOccupied(t *testing.T) {
	// Without the reservation this would fit; with it, only 100m is free.
	l := ledger(
		types.Resources{CPUMilli: 1000, MemBytes: 1000},
		types.Resources{CPUMilli: 700, MemBytes: 100},
		types.Resources{CPUMilli: 200, MemBytes: 0},
	)
	v := New().Evaluate(l, types.Resources{CPUMilli: 150, MemBytes: 0})
	if v.Verdict != VerdictTemporary {
		t.Fatalf("rule-5 reservation must shrink schedulable free capacity, got %+v", v)
	}
}
