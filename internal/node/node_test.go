package node

import (
	"strings"
	"testing"
	"time"

	"skiagent/internal/clock"
	"skiagent/internal/kernel"
	"skiagent/internal/runtime"
	"skiagent/internal/types"
)

func newNodeHarness(t *testing.T) (*Node, *runtime.Runtime, *kernel.Kernel) {
	t.Helper()
	clk := clock.NewVirtual(time.Date(2026, 12, 5, 8, 0, 0, 0, time.UTC))
	k := kernel.New()
	rt := runtime.New(k, clk)
	n, err := New("n", "/kubepods", types.Resources{CPUMilli: 8000, MemBytes: 8 << 30}, k, rt, clk)
	if err != nil {
		t.Fatal(err)
	}
	return n, rt, k
}

func bootContainer(t *testing.T, n *Node, rt *runtime.Runtime, id string, spec types.Spec) *runtime.Container {
	t.Helper()
	c := &runtime.Container{
		ID: id, Name: id, ParentPath: "/kubepods",
		CgroupPath: "/kubepods/" + id, MemoryResizeAllowed: true, Declared: spec,
	}
	if err := rt.Create(c); err != nil {
		t.Fatal(err)
	}
	if err := n.AddContainer(c); err != nil {
		t.Fatal(err)
	}
	return c
}

func TestGrowWritesParentBeforeChild(t *testing.T) {
	n, rt, k := newNodeHarness(t)
	spec := types.Spec{
		Request: types.Resources{CPUMilli: 500, MemBytes: 512 << 20},
		Limit:   types.Resources{CPUMilli: 1000, MemBytes: 1 << 30},
	}
	c := bootContainer(t, n, rt, "c1", spec)
	parentBefore, _ := k.Read("/kubepods")
	childBefore, _ := k.Read("/kubepods/c1")

	grown := types.Spec{
		Request: types.Resources{CPUMilli: 1000, MemBytes: 1 << 30},
		Limit:   types.Resources{CPUMilli: 2000, MemBytes: 2 << 30},
	}
	res, err := n.Adjust(c, spec, grown)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.KernelOps) == 0 {
		t.Fatal("expected kernel ops in the result timeline")
	}
	// First op must touch the parent slice.
	if res.KernelOps[0].Path != "/kubepods" {
		t.Fatalf("grow: first write must target parent, got %s", res.KernelOps[0].Path)
	}
	parentAfter, _ := k.Read("/kubepods")
	childAfter, _ := k.Read("/kubepods/c1")
	if parentAfter.CPUQuota <= parentBefore.CPUQuota || childAfter.CPUQuota <= childBefore.CPUQuota {
		t.Fatal("grow did not raise both layers")
	}
	// Child must never exceed parent.
	if childAfter.CPUQuota > parentAfter.CPUQuota || childAfter.MemMax > parentAfter.MemMax {
		t.Fatal("child exceeds parent after grow")
	}
}

func TestShrinkWritesChildBeforeParent(t *testing.T) {
	n, rt, _ := newNodeHarness(t)
	big := types.Spec{
		Request: types.Resources{CPUMilli: 1000, MemBytes: 1 << 30},
		Limit:   types.Resources{CPUMilli: 2000, MemBytes: 2 << 30},
	}
	c := bootContainer(t, n, rt, "c1", big)
	small := types.Spec{
		Request: types.Resources{CPUMilli: 500, MemBytes: 512 << 20},
		Limit:   types.Resources{CPUMilli: 1000, MemBytes: 1 << 30},
	}
	res, err := n.Adjust(c, big, small)
	if err != nil {
		t.Fatal(err)
	}
	if res.KernelOps[0].Path != "/kubepods/c1" {
		t.Fatalf("shrink: first write must target the child cgroup, got %s", res.KernelOps[0].Path)
	}
}

func TestFailedApplyRollsBackAndKeepsLedgerIntact(t *testing.T) {
	n, rt, k := newNodeHarness(t)
	spec := types.Spec{
		Request: types.Resources{CPUMilli: 500, MemBytes: 512 << 20},
		Limit:   types.Resources{CPUMilli: 1000, MemBytes: 1 << 30},
	}
	c := bootContainer(t, n, rt, "c1", spec)
	parentSnap, _ := k.Read("/kubepods")
	childSnap, _ := k.Read("/kubepods/c1")
	ledgerBefore := n.Ledger()

	grown := types.Spec{
		Request: types.Resources{CPUMilli: 1500, MemBytes: int64(1.5 * float64(1<<30))},
		Limit:   types.Resources{CPUMilli: 3000, MemBytes: 3 << 30},
	}
	// Arm a runtime fault: because the grow path writes the parent first,
	// the phase-1 parent write itself fails, nothing lands.
	rt.FailNext(1)
	if _, err := n.Adjust(c, spec, grown); err == nil {
		t.Fatal("expected injected failure")
	}
	parentNow, _ := k.Read("/kubepods")
	childNow, _ := k.Read("/kubepods/c1")
	if parentNow != parentSnap || childNow != childSnap {
		t.Fatalf("state changed after failed apply\nparent %+v vs %+v\nchild  %+v vs %+v",
			parentNow, parentSnap, childNow, childSnap)
	}
	if n.Ledger().Allocated != ledgerBefore.Allocated {
		t.Fatal("ledger changed after failed apply")
	}

	// Phase-2 failure flavor: let phase 1 (parent grow) land, then fail the
	// child batch. The rollback must restore the pre-Adjust parent snapshot.
	parentSnap, _ = k.Read("/kubepods")
	rt.FailAfterNextBatch()
	_, err := n.Adjust(c, spec, grown)
	if err == nil || !strings.Contains(err.Error(), "rolled back") {
		t.Fatalf("expected rollback error, got %v", err)
	}
	parentNow2, _ := k.Read("/kubepods")
	if parentNow2 != parentSnap {
		t.Fatalf("rollback did not restore pre-adjust parent: %+v vs %+v", parentNow2, parentSnap)
	}
	if n.Ledger().Allocated != ledgerBefore.Allocated {
		t.Fatal("ledger changed after rolled-back apply")
	}
}

func TestReservationLifecycle(t *testing.T) {
	n, _, _ := newNodeHarness(t)
	before := n.Ledger().ReservedInflight
	n.Reserve(types.Resources{CPUMilli: 100, MemBytes: 200})
	if n.Ledger().Free().CPUMilli != n.Ledger().Capacity.CPUMilli-n.Ledger().Allocated.CPUMilli-100 {
		t.Fatal("reservation not deducted from free")
	}
	n.ReleaseReservation(types.Resources{CPUMilli: 100, MemBytes: 200})
	if n.Ledger().ReservedInflight != before {
		t.Fatal("reservation not released")
	}
}

func TestReconcileRebuildsLedgerFromCgroups(t *testing.T) {
	n, rt, _ := newNodeHarness(t)
	spec := types.Spec{
		Request: types.Resources{CPUMilli: 750, MemBytes: 768 << 20},
		Limit:   types.Resources{CPUMilli: 1500, MemBytes: 1536 << 20},
	}
	bootContainer(t, n, rt, "c1", spec)
	// Wipe the in-memory ledger the way an agent crash would, then reconcile.
	n.ledger.Allocated = types.Resources{}
	n.ledger.ReservedInflight = types.Resources{CPUMilli: 999}
	if err := n.Reconcile(); err != nil {
		t.Fatal(err)
	}
	eff := kernel.EffectiveSpec(spec)
	if n.Ledger().Allocated.CPUMilli != eff.Limit.CPUMilli ||
		n.Ledger().Allocated.MemBytes != eff.Limit.MemBytes {
		t.Fatalf("reconciled ledger %+v != effective %+v", n.Ledger().Allocated, eff.Limit)
	}
	if n.Ledger().ReservedInflight != (types.Resources{}) {
		t.Fatal("reconcile must clear in-flight reservations")
	}
}
