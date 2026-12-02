package sim

import (
	"path/filepath"
	"testing"

	"skiagent/internal/controller"
)

// TestDeterministicScenarioRunsClean is the go-test form of the CLI
// self-test: the fixed-seed morning rush must finish with zero invariant
// violations, no oversell at any tick, and every lane exercised.
func TestDeterministicScenarioRunsClean(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Seed = 20261203
	cfg.WALPath = filepath.Join(t.TempDir(), "sim.wal")
	r, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	rep, err := r.Run()
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.InvariantFailures) > 0 {
		for _, f := range rep.InvariantFailures {
			t.Error(f)
		}
		t.Fatalf("%d invariant violations", len(rep.InvariantFailures))
	}
	if rep.ByStatus[controller.StatusEffective] == 0 {
		t.Fatal("scenario produced no effective adjustments")
	}
	if rep.EverTemporary == 0 {
		t.Fatal("scenario never exercised the Temporary/auto-retry lane")
	}
	if rep.ByStatus[controller.StatusImpossible] == 0 {
		t.Fatal("scenario never exercised the Impossible lane")
	}
	if rep.InjectedFailures == 0 {
		t.Fatal("scenario produced no injected runtime failures")
	}
	if rep.AgentRestarts == 0 {
		t.Fatal("scenario performed no agent restarts")
	}
}

// TestSeedIndependence runs two additional seeds to guard against a
// scenario that only passes for the default seed.
func TestSeedIndependence(t *testing.T) {
	for _, seed := range []uint64{1, 42, 777} {
		cfg := DefaultConfig()
		cfg.Seed = seed
		cfg.Ticks = 40 // shorter scenario keeps the suite fast; all lanes still occur
		cfg.WALPath = filepath.Join(t.TempDir(), "sim.wal")
		r, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		rep, err := r.Run()
		r.Close()
		if err != nil {
			t.Fatalf("seed %d: %v", seed, err)
		}
		if len(rep.InvariantFailures) > 0 {
			t.Fatalf("seed %d: %d violations, first: %s",
				seed, len(rep.InvariantFailures), rep.InvariantFailures[0])
		}
	}
}
