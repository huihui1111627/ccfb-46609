// Package kernel simulates the two Linux control files a real node agent
// writes to: cpu.weight / cpu.max (CFS) and memory.high / memory.max.
//
// The simulation keeps a hierarchy of cgroup-like paths and enforces the
// invariant the real kernel enforces: a child can never be configured with
// more than its parent. Every write goes through Apply as one ordered batch
// so an ordering bug (rule 4) fails loudly instead of silently.
package kernel

import (
	"fmt"
	"strings"

	"skiagent/internal/types"
)

// Conversion constants. They are fixed for the whole node and shown on the
// web page's "换算规则" panel.
const (
	// CFSPeriodUS is cpu.max period: 100000us like Linux default.
	CFSPeriodUS int64 = 100000
	// QuotaGranularityUS mirrors sched_min_granularity: quotas are rounded
	// DOWN to whole milliseconds (1000us). This is the source of the CPU
	// rounding the UI must display.
	QuotaGranularityUS int64 = 1000
	// MemPageSize mirrors the 4KiB page size used when memory.max/high
	// are installed: memory values round DOWN to whole pages.
	MemPageSize int64 = 4096
	// WeightMin/Max are the cgroup v2 cpu.weight bounds.
	WeightMin int64 = 1
	WeightMax int64 = 10000
)

// Op is one control-file write.
type Op struct {
	Path string
	Kind OpKind
	// Weight for SetCPUWeight; quota US for SetCPUQuota; bytes for memory.
	Value int64
}

type OpKind string

const (
	SetCPUWeight OpKind = "cpu.weight"
	SetCPUQuota  OpKind = "cpu.max"
	SetMemHigh   OpKind = "memory.high"
	SetMemMax    OpKind = "memory.max"
)

// Limits is the kernel-side shape of one cgroup path.
type Limits struct {
	CPUWeight int64
	CPUQuota  int64 // microseconds per CFSPeriodUS; 0 means unlimited
	MemHigh   int64 // bytes; 0 means none
	MemMax    int64 // bytes; 0 means none
}

// group is one node in the simulated cgroup tree.
type group struct {
	parent  string
	limits  Limits
	created bool
}

// Kernel is the mock cgroup filesystem.
type Kernel struct {
	groups map[string]*group
	// failNext, when > 0, makes the next Apply return a synthetic error
	// before any write lands — used by the failure-injection tests.
	failNext int
}

func New() *Kernel {
	k := &Kernel{groups: map[string]*group{}}
	// Root exists from boot; its limits get set to the node capacity by
	// the node layer during bootstrap.
	k.groups["/"] = &group{parent: "", created: true}
	return k
}

// FailNext forces the next n Apply calls to fail (runtime fault injection).
func (k *Kernel) FailNext(n int) { k.failNext += n }

// Mkdir creates a cgroup directory (container or parent slice).
func (k *Kernel) Mkdir(path, parent string) error {
	if _, ok := k.groups[path]; ok {
		return fmt.Errorf("cgroup %s already exists", path)
	}
	p, ok := k.groups[parent]
	if !ok {
		return fmt.Errorf("parent cgroup %s does not exist", parent)
	}
	k.groups[path] = &group{parent: parent, created: true, limits: p.limits}
	return nil
}

func (k *Kernel) Rmdir(path string) error {
	if path == "/" {
		return fmt.Errorf("cannot remove root cgroup")
	}
	if _, ok := k.groups[path]; !ok {
		return fmt.Errorf("no such cgroup %s", path)
	}
	delete(k.groups, path)
	return nil
}

// ---------------------------------------------------------------------------
// Conversion rules (rule 3). All rounding is documented and surfaced in UI.
// ---------------------------------------------------------------------------

// CPURequestToWeight converts a requested share (milli-cores) into a
// cgroup v2 cpu.weight value:
//
//	weight = clamp(floor(requestMilli / 10), 1, 10000)
//
// The divisor 10 means 10m of request maps to one weight unit (10000m at
// weight 10000). floor() means requests below 10m collapse to weight 1; the
// implied effective share of weight w is w*10m, which the UI compares with
// the requested value.
func CPURequestToWeight(requestMilli int64) int64 {
	w := requestMilli / 10
	if w < WeightMin {
		w = WeightMin
	}
	if w > WeightMax {
		w = WeightMax
	}
	return w
}

// WeightToEffectiveRequest is the inverse: what request the installed weight
// actually represents after rounding.
func WeightToEffectiveRequest(weight int64) int64 { return weight * 10 }

// CPULimitToQuota converts a CPU limit (milli-cores) into the CFS quota in
// microseconds per CFSPeriodUS:
//
//	raw    = limitMilli * CFSPeriodUS / 1000
//	quota  = raw - (raw mod QuotaGranularityUS)   // round DOWN to whole ms
//
// A zero limit means unlimited and maps to quota 0 (the kernel convention).
func CPULimitToQuota(limitMilli int64) int64 {
	if limitMilli == 0 {
		return 0
	}
	raw := limitMilli * CFSPeriodUS / 1000
	return raw - raw%QuotaGranularityUS
}

// QuotaToEffectiveLimit inverts the quota: the milli-cores the installed
// quota actually grants.
func QuotaToEffectiveLimit(quotaUS int64) int64 {
	if quotaUS == 0 {
		return 0
	}
	return quotaUS * 1000 / CFSPeriodUS
}

// MemToPages rounds a byte amount DOWN to whole 4KiB pages (the unit the
// kernel installs for memory.high/memory.max).
func MemToPages(bytes int64) int64 {
	if bytes == 0 {
		return 0
	}
	return bytes - bytes%MemPageSize
}

// EffectiveSpec converts declared request/limit into the values that really
// take effect after kernel-side rounding.
func EffectiveSpec(s types.Spec) types.Spec {
	return types.Spec{
		Request: types.Resources{
			CPUMilli: WeightToEffectiveRequest(CPURequestToWeight(s.Request.CPUMilli)),
			MemBytes: MemToPages(s.Request.MemBytes),
		},
		Limit: types.Resources{
			CPUMilli: QuotaToEffectiveLimit(CPULimitToQuota(s.Limit.CPUMilli)),
			MemBytes: MemToPages(s.Limit.MemBytes),
		},
	}
}

// ---------------------------------------------------------------------------
// Apply: ordered batch write with parent/child invariant enforcement.
// ---------------------------------------------------------------------------

// Apply executes every op in order. On failure nothing from the batch is
// kept (all-or-nothing), which gives the node layer clean rollback semantics.
func (k *Kernel) Apply(ops []Op) error {
	if k.failNext > 0 {
		k.failNext--
		return fmt.Errorf("injected kernel write failure")
	}
	return k.applyInner(ops)
}

// ApplyAdjustment consumes an injected kernel fault on the container-resize
// path. Bootstrap and recovery call the plain Apply, which also checks
// failNext — but tests only ever arm faults around adjustment requests, so
// the two entry points share one counter while keeping distinct names for
// call-site clarity.
func (k *Kernel) ApplyAdjustment(ops []Op) error {
	if k.failNext > 0 {
		k.failNext--
		return fmt.Errorf("injected kernel write failure")
	}
	return k.applyInner(ops)
}

// ApplyRecovery writes control files during agent-restart reconciliation
// without consuming injected faults: recovery must always succeed so the
// ledger can be rebuilt from surviving cgroup state.
func (k *Kernel) ApplyRecovery(ops []Op) error {
	return k.applyInner(ops)
}

func (k *Kernel) applyInner(ops []Op) error {
	shadow := make(map[string]*group, len(k.groups))
	for p, g := range k.groups {
		cp := *g
		shadow[p] = &cp
	}
	for _, op := range ops {
		g, ok := shadow[op.Path]
		if !ok || !g.created {
			return fmt.Errorf("op %s on unknown cgroup %q", op.Kind, op.Path)
		}
		switch op.Kind {
		case SetCPUWeight:
			if op.Value < WeightMin || op.Value > WeightMax {
				return fmt.Errorf("cpu.weight %d out of [%d,%d] on %s", op.Value, WeightMin, WeightMax, op.Path)
			}
			g.limits.CPUWeight = op.Value
		case SetCPUQuota:
			if op.Value < 0 {
				return fmt.Errorf("negative cpu quota on %s", op.Path)
			}
			g.limits.CPUQuota = op.Value
		case SetMemHigh:
			if op.Value < 0 {
				return fmt.Errorf("negative memory.high on %s", op.Path)
			}
			g.limits.MemHigh = op.Value
		case SetMemMax:
			if op.Value < 0 {
				return fmt.Errorf("negative memory.max on %s", op.Path)
			}
			g.limits.MemMax = op.Value
		default:
			return fmt.Errorf("unknown op kind %q", op.Kind)
		}
		if err := k.checkWithinParent(shadow, op.Path); err != nil {
			return err
		}
	}
	k.groups = shadow
	return nil
}

// checkWithinParent enforces "child limits must never exceed parent" after
// each individual write (rule 4). A parent with 0 (unlimited) imposes no
// cap except the root capacity which is itself installed as a real limit.
func (k *Kernel) checkWithinParent(m map[string]*group, path string) error {
	cur := m[path]
	if cur.parent == "" {
		return nil // root
	}
	par, ok := m[cur.parent]
	if !ok {
		return fmt.Errorf("cgroup %s lost its parent", path)
	}
	c, p := cur.limits, par.limits
	if p.CPUQuota != 0 && c.CPUQuota > p.CPUQuota {
		return fmt.Errorf("child %s cpu quota %dus exceeds parent %dus", path, c.CPUQuota, p.CPUQuota)
	}
	if p.MemMax != 0 && c.MemMax > p.MemMax {
		return fmt.Errorf("child %s memory.max %d exceeds parent %d", path, c.MemMax, p.MemMax)
	}
	if p.MemHigh != 0 && c.MemHigh > p.MemHigh {
		return fmt.Errorf("child %s memory.high %d exceeds parent %d", path, c.MemHigh, p.MemHigh)
	}
	return nil
}

// Read returns the installed limits of a path.
func (k *Kernel) Read(path string) (Limits, error) {
	g, ok := k.groups[path]
	if !ok {
		return Limits{}, fmt.Errorf("no such cgroup %s", path)
	}
	return g.limits, nil
}

// PathExists reports whether a cgroup path is currently installed.
func (k *Kernel) PathExists(path string) bool {
	_, ok := k.groups[path]
	return ok
}

// String dumps the tree for diagnostics and the /debug endpoint.
func (k *Kernel) String() string {
	var b strings.Builder
	for p, g := range k.groups {
		fmt.Fprintf(&b, "%s -> %+v\n", p, g.limits)
	}
	return b.String()
}
