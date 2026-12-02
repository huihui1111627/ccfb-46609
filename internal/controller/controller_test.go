package controller

import (
	"testing"
	"time"

	"skiagent/internal/clock"
	"skiagent/internal/kernel"
	"skiagent/internal/node"
	"skiagent/internal/runtime"
	"skiagent/internal/scheduler"
	"skiagent/internal/types"
)

func newHarness(t *testing.T, capCPU int64, capMem int64) (*Controller, *node.Node, *runtime.Runtime, *kernel.Kernel, *clock.Virtual) {
	t.Helper()
	clk := clock.NewVirtual(time.Date(2026, 12, 5, 8, 0, 0, 0, time.UTC))
	k := kernel.New()
	rt := runtime.New(k, clk)
	n, err := node.New("test-node", "/kubepods", types.Resources{CPUMilli: capCPU, MemBytes: capMem}, k, rt, clk)
	if err != nil {
		t.Fatal(err)
	}
	ctl := New(clk, n, scheduler.New(), nil)
	return ctl, n, rt, k, clk
}

func addContainer(t *testing.T, n *node.Node, rt *runtime.Runtime, id string, spec types.Spec, hot bool) {
	t.Helper()
	c := &runtime.Container{
		ID: id, Name: id, ParentPath: "/kubepods",
		CgroupPath: "/kubepods/" + id, MemoryResizeAllowed: hot, Declared: spec,
	}
	if err := rt.Create(c); err != nil {
		t.Fatal(err)
	}
	if err := n.AddContainer(c); err != nil {
		t.Fatal(err)
	}
}

func TestQoSPreservationRejectsClassChange(t *testing.T) {
	ctl, n, rt, _, _ := newHarness(t, 8000, 8*1024*1024*1024)
	// Burstable container.
	addContainer(t, n, rt, "c1", types.Spec{
		Request: types.Resources{CPUMilli: 500, MemBytes: 512 << 20},
		Limit:   types.Resources{CPUMilli: 1000, MemBytes: 1 << 30},
	}, true)

	// Request == limit would turn it Guaranteed -> must be rejected.
	r, err := ctl.Submit("c1", types.Spec{
		Request: types.Resources{CPUMilli: 1000, MemBytes: 1 << 30},
		Limit:   types.Resources{CPUMilli: 1000, MemBytes: 1 << 30},
	})
	if err != nil {
		t.Fatal(err)
	}
	if r.Status != StatusRejected {
		t.Fatalf("expected Rejected, got %s (%s)", r.Status, r.Reason)
	}
}

func TestImpossibleVsTemporaryAreDistinct(t *testing.T) {
	ctl, n, rt, _, _ := newHarness(t, 4000, 4<<30)
	// Two containers already consume most of the node: 3000m / 3GiB in
	// effective limits, leaving 1000m / 1GiB free.
	addContainer(t, n, rt, "c1", types.Spec{
		Request: types.Resources{CPUMilli: 750, MemBytes: 768 << 20},
		Limit:   types.Resources{CPUMilli: 1500, MemBytes: 1536 << 20},
	}, true)
	addContainer(t, n, rt, "c2", types.Spec{
		Request: types.Resources{CPUMilli: 750, MemBytes: 768 << 20},
		Limit:   types.Resources{CPUMilli: 1500, MemBytes: 1536 << 20},
	}, true)

	// Over node total -> Impossible at submit time. Keep Burstable shape
	// while both dimensions exceed the node total on their own.
	over := types.Spec{
		Request: types.Resources{CPUMilli: 2500, MemBytes: int64(2.5 * float64(1<<30))},
		Limit:   types.Resources{CPUMilli: 5000, MemBytes: 5 << 30},
	}
	r1, err := ctl.Submit("c1", over)
	if err != nil {
		t.Fatal(err)
	}
	if r1.Status != StatusImpossible {
		t.Fatalf("expected Impossible, got %s: %s", r1.Status, r1.Reason)
	}

	// Fits inside the node in principle, but needs 2000m more CPU while
	// only ~1000m is free right now -> Temporary with an explicit gap.
	big := types.Spec{
		Request: types.Resources{CPUMilli: 1750, MemBytes: 1024 << 20},
		Limit:   types.Resources{CPUMilli: 3500, MemBytes: 2048 << 20},
	}
	r2, err := ctl.Submit("c1", big)
	if err != nil {
		t.Fatal(err)
	}
	ctl.Tick()
	if r2.Status != StatusTemporary {
		t.Fatalf("expected Temporary, got %s: %s", r2.Status, r2.Reason)
	}
	if r2.Shortfall == nil || r2.Shortfall.CPU <= 0 {
		t.Fatalf("Temporary request must carry an explicit CPU shortfall: %+v", r2.Shortfall)
	}
}

func TestTemporaryAutoRecoversWhenCapacityFrees(t *testing.T) {
	ctl, n, rt, _, clk := newHarness(t, 5000, 5<<30)
	// "big" holds 3500m / 3.5GiB; "small" holds 1000m / 1GiB. Free starts
	// at 500m / 0.5GiB.
	addContainer(t, n, rt, "big", types.Spec{
		Request: types.Resources{CPUMilli: 1750, MemBytes: int64(1.75 * float64(1<<30))},
		Limit:   types.Resources{CPUMilli: 3500, MemBytes: int64(3.5 * float64(1<<30))},
	}, true)
	addContainer(t, n, rt, "small", types.Spec{
		Request: types.Resources{CPUMilli: 500, MemBytes: 512 << 20},
		Limit:   types.Resources{CPUMilli: 1000, MemBytes: 1 << 30},
	}, true)

	// "small" wants to grow by 1500m CPU / 1GiB mem — blocked at first.
	grow := types.Spec{
		Request: types.Resources{CPUMilli: 1250, MemBytes: 1024 << 20},
		Limit:   types.Resources{CPUMilli: 2500, MemBytes: 2 << 30},
	}
	r, err := ctl.Submit("small", grow)
	if err != nil {
		t.Fatal(err)
	}
	ctl.Tick()
	if r.Status != StatusTemporary {
		t.Fatalf("expected Temporary, got %s", r.Status)
	}

	// Shrink "big" hard (Burstable shape preserved), releasing enough room.
	shrink := types.Spec{
		Request: types.Resources{CPUMilli: 250, MemBytes: 256 << 20},
		Limit:   types.Resources{CPUMilli: 500, MemBytes: 512 << 20},
	}
	if _, err := ctl.Submit("big", shrink); err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Minute)
	ctl.Tick()
	if r.Status != StatusEffective {
		t.Fatalf("parked request should auto-recover after capacity frees, got %s: %s", r.Status, r.Reason)
	}
	if r.EverTemporary == 0 {
		t.Fatal("recovered request should retain its Temporary history for reporting")
	}
}

func TestInFlightReservationBlocksOversell(t *testing.T) {
	ctl, n, rt, _, _ := newHarness(t, 5000, 5<<30)
	addContainer(t, n, rt, "c1", types.Spec{
		Request: types.Resources{CPUMilli: 1000, MemBytes: 1 << 30},
		Limit:   types.Resources{CPUMilli: 2000, MemBytes: 2 << 30},
	}, true)
	addContainer(t, n, rt, "c2", types.Spec{
		Request: types.Resources{CPUMilli: 1000, MemBytes: 1 << 30},
		Limit:   types.Resources{CPUMilli: 2000, MemBytes: 2 << 30},
	}, true)

	// c1 grows to consume nearly all capacity; arm a runtime fault so its
	// apply fails and the reservation is released back cleanly.
	rt.FailNext(1)
	big := types.Spec{
		Request: types.Resources{CPUMilli: 1400, MemBytes: 1400 << 20},
		Limit:   types.Resources{CPUMilli: 2800, MemBytes: 2800 << 20},
	}
	r1, _ := ctl.Submit("c1", big)
	ctl.Tick()
	if r1.Status != StatusQueued {
		t.Fatalf("failed attempt should requeue, got %s: %s", r1.Status, r1.lastError)
	}
	if n.Ledger().ReservedInflight.CPUMilli != 0 {
		t.Fatal("reservation leaked after failed apply")
	}

	// Now let it succeed; c2's competing grow must park while c1 holds space.
	r2, _ := ctl.Submit("c2", big)
	ctl.Tick()
	if r1.Status != StatusEffective {
		t.Fatalf("c1 should now be effective, got %s", r1.Status)
	}
	if r2.Status != StatusTemporary && r2.Status != StatusQueued {
		t.Fatalf("c2 should be parked behind c1, got %s", r2.Status)
	}
	if n.Ledger().Free().CPUMilli < 0 {
		t.Fatal("node oversold CPU")
	}
}

func TestMemoryChangeRestartsNonHotContainer(t *testing.T) {
	ctl, n, rt, _, _ := newHarness(t, 8000, 8<<30)
	addContainer(t, n, rt, "cold", types.Spec{
		Request: types.Resources{CPUMilli: 1000, MemBytes: 1 << 30},
		Limit:   types.Resources{CPUMilli: 2000, MemBytes: 2 << 30},
	}, false) // memory hot-resize disallowed

	// CPU-only resize must NOT restart.
	cpuOnly := types.Spec{
		Request: types.Resources{CPUMilli: 1200, MemBytes: 1 << 30},
		Limit:   types.Resources{CPUMilli: 2400, MemBytes: 2 << 30},
	}
	r1, _ := ctl.Submit("cold", cpuOnly)
	ctl.Tick()
	if r1.Status != StatusEffective || r1.Restarted {
		t.Fatalf("CPU-only change must not restart: status=%s restarted=%v", r1.Status, r1.Restarted)
	}

	// Memory resize MUST restart the container (闸机断网).
	memChange := types.Spec{
		Request: types.Resources{CPUMilli: 1200, MemBytes: 1200 << 20},
		Limit:   types.Resources{CPUMilli: 2400, MemBytes: 2400 << 20},
	}
	r2, _ := ctl.Submit("cold", memChange)
	ctl.Tick()
	if r2.Status != StatusEffective || !r2.Restarted || r2.Downtime < 25*time.Second {
		t.Fatalf("memory change on non-hot container must restart with downtime: %+v", r2)
	}
	c, _ := rt.Get("cold")
	if c.RestartCount != 1 {
		t.Fatalf("restart count = %d want 1", c.RestartCount)
	}
}
