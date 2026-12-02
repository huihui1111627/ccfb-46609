package kernel

import (
	"testing"

	"skiagent/internal/types"
)

func TestCPUWeightRounding(t *testing.T) {
	cases := []struct {
		reqMilli int64
		wantW    int64
	}{
		{0, 1}, // floor(0/10) clamped to min
		{5, 1}, // below one unit collapses to min — rounding loss visible
		{10, 1},
		{99, 9}, // floor(99/10)
		{100, 10},
		{2000, 200},
		{99999, 9999},
		{200000, 10000}, // clamped to max
	}
	for _, tc := range cases {
		if got := CPURequestToWeight(tc.reqMilli); got != tc.wantW {
			t.Errorf("CPURequestToWeight(%d)=%d want %d", tc.reqMilli, got, tc.wantW)
		}
		// Effective share must never exceed the request.
		if eff := WeightToEffectiveRequest(CPURequestToWeight(tc.reqMilli)); eff > tc.reqMilli && tc.reqMilli >= 10 {
			t.Errorf("effective share %dm exceeds request %dm", eff, tc.reqMilli)
		}
	}
}

func TestCPUQuotaRounding(t *testing.T) {
	// 1500m -> raw 150000us -> 150000 (exact ms)
	if q := CPULimitToQuota(1500); q != 150000 {
		t.Fatalf("quota for 1500m = %d want 150000", q)
	}
	// 1234m -> raw 123400us -> floor to 1ms = 123000us; the installed
	// quota therefore grants only 1230m, a visible 4m rounding loss.
	if q := CPULimitToQuota(1234); q != 123000 {
		t.Fatalf("quota for 1234m = %d want 123000", q)
	}
	if eff := QuotaToEffectiveLimit(123000); eff != 1230 {
		t.Fatalf("effective limit = %dm want 1230m", eff)
	}
	// 12345m -> raw 1,234,500us -> down to 1,234,000us (1ms granularity);
	// the installed quota then grants only 12340m, a 5m rounding loss.
	if q := CPULimitToQuota(12345); q != 1_234_000 {
		t.Fatalf("quota for 12345m = %d want 1234000", q)
	}
	if eff := QuotaToEffectiveLimit(1_234_000); eff != 12340 {
		t.Fatalf("effective limit = %dm want 12340m", eff)
	}
	// 1m -> raw 100us -> rounds DOWN to 0 under 1ms granularity
	if q := CPULimitToQuota(1); q != 0 {
		t.Fatalf("quota for 1m = %d want 0 (sub-granularity rounds down)", q)
	}
	// 9m -> raw 900us -> 0
	if q := CPULimitToQuota(9); q != 0 {
		t.Fatalf("quota for 9m = %d want 0", q)
	}
	// 15m -> raw 1500us -> rounds down to 1000us under the 1ms minimum,
	// i.e. the kernel only grants 10m; sub-10m limits collapse entirely.
	if q := CPULimitToQuota(15); q != 1000 {
		t.Fatalf("quota for 15m = %d want 1000", q)
	}
	if eff := QuotaToEffectiveLimit(1000); eff != 10 {
		t.Fatalf("effective limit = %dm want 10m", eff)
	}
	// Unlimited maps to 0.
	if q := CPULimitToQuota(0); q != 0 {
		t.Fatalf("quota for unlimited = %d want 0", q)
	}
}

func TestMemoryPageRounding(t *testing.T) {
	for _, b := range []int64{0, 4095, 4096, 8191, 1 << 20} {
		got := MemToPages(b)
		if got%MemPageSize != 0 {
			t.Errorf("MemToPages(%d)=%d not page aligned", b, got)
		}
		if got > b {
			t.Errorf("MemToPages(%d)=%d rounds up, must round down", b, got)
		}
	}
	if MemToPages(5000) != 4096 {
		t.Errorf("MemToPages(5000)=%d want 4096", MemToPages(5000))
	}
}

func TestEffectiveSpecNeverExceedsDeclared(t *testing.T) {
	s := types.Spec{
		Request: types.Resources{CPUMilli: 1234, MemBytes: 5_000_000},
		Limit:   types.Resources{CPUMilli: 2345, MemBytes: 7_000_001},
	}
	eff := EffectiveSpec(s)
	if eff.Request.CPUMilli > s.Request.CPUMilli || eff.Limit.CPUMilli > s.Limit.CPUMilli {
		t.Errorf("CPU effective exceeds declared: %+v vs %+v", eff, s)
	}
	if eff.Request.MemBytes > s.Request.MemBytes || eff.Limit.MemBytes > s.Limit.MemBytes {
		t.Errorf("memory effective exceeds declared: %+v vs %+v", eff, s)
	}
}

func TestApplyRejectsChildExceedingParent(t *testing.T) {
	k := New()
	if err := k.Mkdir("/p", "/"); err != nil {
		t.Fatal(err)
	}
	if err := k.Mkdir("/p/c", "/p"); err != nil {
		t.Fatal(err)
	}
	// Parent gets a 1000ms quota.
	if err := k.Apply([]Op{{Path: "/p", Kind: SetCPUQuota, Value: 1_000_000}}); err != nil {
		t.Fatal(err)
	}
	// Child asking for 2000ms must be rejected and leave no state change.
	err := k.Apply([]Op{{Path: "/p/c", Kind: SetCPUQuota, Value: 2_000_000}})
	if err == nil {
		t.Fatal("expected child-over-parent rejection, got nil")
	}
	got, _ := k.Read("/p/c")
	if got.CPUQuota != 0 {
		t.Fatalf("rejected batch leaked state: child quota=%d", got.CPUQuota)
	}
	// Same value on the parent then child is legal.
	if err := k.Apply([]Op{
		{Path: "/p", Kind: SetCPUQuota, Value: 2_000_000},
		{Path: "/p/c", Kind: SetCPUQuota, Value: 2_000_000},
	}); err != nil {
		t.Fatalf("ordered grow should pass: %v", err)
	}
}

func TestApplyAtomicityOnMidBatchFailure(t *testing.T) {
	k := New()
	if err := k.Mkdir("/p", "/"); err != nil {
		t.Fatal(err)
	}
	before, _ := k.Read("/p")
	err := k.Apply([]Op{
		{Path: "/p", Kind: SetCPUWeight, Value: 500},
		{Path: "/p", Kind: SetCPUQuota, Value: -1}, // invalid -> mid-batch reject
	})
	if err == nil {
		t.Fatal("expected error")
	}
	after, _ := k.Read("/p")
	if after.CPUWeight != before.CPUWeight {
		t.Fatal("first op of a failed batch leaked into state")
	}
}

func TestInjectedFailureConsumedOnce(t *testing.T) {
	k := New()
	k.FailNext(1)
	if err := k.ApplyAdjustment(nil); err == nil {
		t.Fatal("expected injected failure")
	}
	// Counter consumed: next plain call must succeed.
	if err := k.Apply([]Op{{Path: "/", Kind: SetCPUWeight, Value: 42}}); err != nil {
		t.Fatalf("failure not consumed: %v", err)
	}
}
