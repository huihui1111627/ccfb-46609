package types

import "testing"

func TestQoSClassification(t *testing.T) {
	cases := []struct {
		name string
		spec Spec
		want QoSClass
	}{
		{"empty", Spec{}, QoSBestEffort},
		{"guaranteed", Spec{
			Request: Resources{CPUMilli: 100, MemBytes: 100},
			Limit:   Resources{CPUMilli: 100, MemBytes: 100},
		}, QoSGuaranteed},
		{"burstable cpu gap", Spec{
			Request: Resources{CPUMilli: 100, MemBytes: 100},
			Limit:   Resources{CPUMilli: 200, MemBytes: 100},
		}, QoSBurstable},
		{"burstable mem gap", Spec{
			Request: Resources{CPUMilli: 100, MemBytes: 100},
			Limit:   Resources{CPUMilli: 100, MemBytes: 200},
		}, QoSBurstable},
	}
	for _, tc := range cases {
		if got := tc.spec.Classify(); got != tc.want {
			t.Errorf("%s: class=%s want %s", tc.name, got, tc.want)
		}
	}
}

func TestSpecValidate(t *testing.T) {
	bad := Spec{
		Request: Resources{CPUMilli: 200, MemBytes: 0},
		Limit:   Resources{CPUMilli: 100, MemBytes: 0},
	}
	if err := bad.Validate(); err == nil {
		t.Fatal("request over limit must fail validation")
	}
	good := Spec{
		Request: Resources{CPUMilli: 100, MemBytes: 50},
		Limit:   Resources{CPUMilli: 100, MemBytes: 100},
	}
	if err := good.Validate(); err != nil {
		t.Fatalf("valid spec rejected: %v", err)
	}
}

func TestSameClass(t *testing.T) {
	a := Spec{
		Request: Resources{CPUMilli: 100, MemBytes: 100},
		Limit:   Resources{CPUMilli: 200, MemBytes: 200},
	}
	bSame := Spec{
		Request: Resources{CPUMilli: 150, MemBytes: 150},
		Limit:   Resources{CPUMilli: 300, MemBytes: 300},
	}
	bDiff := Spec{
		Request: Resources{CPUMilli: 300, MemBytes: 300},
		Limit:   Resources{CPUMilli: 300, MemBytes: 300},
	}
	if !SameClass(a, bSame) {
		t.Error("both Burstable should be same class")
	}
	if SameClass(a, bDiff) {
		t.Error("Burstable vs Guaranteed must differ")
	}
}
