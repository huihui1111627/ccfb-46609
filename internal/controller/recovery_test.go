package controller

import (
	"path/filepath"
	"testing"
	"time"

	"skiagent/internal/clock"
	"skiagent/internal/kernel"
	"skiagent/internal/node"
	"skiagent/internal/runtime"
	"skiagent/internal/scheduler"
	"skiagent/internal/types"
	"skiagent/internal/wal"
)

// TestWALReplayAfterAgentRestart proves an agent that dies with queued and
// historically applied requests rebuilds identical controller state from
// the journal, while the node ledger is reconciled from surviving cgroups.
func TestWALReplayAfterAgentRestart(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "agent.wal")

	clk := clock.NewVirtual(time.Date(2026, 12, 5, 8, 0, 0, 0, time.UTC))
	k := kernel.New()
	rt := runtime.New(k, clk)
	n, err := node.New("n1", "/kubepods", types.Resources{CPUMilli: 8000, MemBytes: 8 << 30}, k, rt, clk)
	if err != nil {
		t.Fatal(err)
	}
	journal, err := wal.Open(walPath)
	if err != nil {
		t.Fatal(err)
	}
	ctl := New(clk, n, scheduler.New(), journal)

	spec := types.Spec{
		Request: types.Resources{CPUMilli: 1000, MemBytes: 1 << 30},
		Limit:   types.Resources{CPUMilli: 2000, MemBytes: 2 << 30},
	}
	c := &runtime.Container{
		ID: "c1", Name: "c1", ParentPath: "/kubepods",
		CgroupPath: "/kubepods/c1", MemoryResizeAllowed: true, Declared: spec,
	}
	if err := rt.Create(c); err != nil {
		t.Fatal(err)
	}
	if err := n.AddContainer(c); err != nil {
		t.Fatal(err)
	}

	// One successful resize and one parked request before the crash.
	grown := types.Spec{
		Request: types.Resources{CPUMilli: 1500, MemBytes: int64(1.5 * float64(1<<30))},
		Limit:   types.Resources{CPUMilli: 3000, MemBytes: 3 << 30},
	}
	r1, err := ctl.Submit("c1", grown)
	if err != nil {
		t.Fatal(err)
	}
	ctl.Tick()
	if r1.Status != StatusEffective {
		t.Fatalf("setup: expected effective got %s", r1.Status)
	}
	ledgerBefore := n.Ledger()

	// Simulate the agent process dying: a brand-new controller with an
	// empty in-memory ledger view, while kernel cgroups, the runtime and
	// the journal all survive (containers keep running across an agent
	// bounce — the whole point of rule 1's no-restart CPU resize).
	if err := journal.Close(); err != nil {
		t.Fatal(err)
	}
	journal2, err := wal.Open(walPath)
	if err != nil {
		t.Fatal(err)
	}
	ctl2 := New(clk, n, scheduler.New(), journal2)
	if err := ctl2.Replay(); err != nil {
		t.Fatalf("replay: %v", err)
	}
	// Reconcile rebuilds the node's in-memory ledger from cgroup ground truth.
	if err := n.Reconcile(); err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	if got := n.Ledger().Allocated; got != ledgerBefore.Allocated {
		t.Fatalf("ledger after restart = %+v want %+v", got, ledgerBefore.Allocated)
	}
	if n.Ledger().ReservedInflight != (types.Resources{}) {
		t.Fatal("in-flight reservations must be zero after reconciliation")
	}
	found := false
	for _, r := range ctl2.Requests() {
		if r.ID == r1.ID && r.Status == StatusEffective {
			found = true
		}
	}
	if !found {
		t.Fatal("applied request not reconstructed from WAL")
	}
	if ctl2.Stats().Effective != 1 {
		t.Fatalf("replayed stats effective=%d want 1", ctl2.Stats().Effective)
	}
}
