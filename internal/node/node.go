// Package node is the per-node resource manager. It owns the resource
// ledger, drives the two-layer (parent slice + container cgroup) ordered
// update protocol, and answers the scheduler's capacity questions.
//
// Ordering protocol (rule 4):
//
//	scale UP   -> parent slice first, container cgroup second
//	scale DOWN -> container cgroup first, parent slice second
//
// Every write is validated by the mock kernel so that at no instant can a
// child limit exceed its parent.
package node

import (
	"fmt"
	"time"

	"skiagent/internal/clock"
	"skiagent/internal/kernel"
	"skiagent/internal/runtime"
	"skiagent/internal/types"
)

// Ledger is the node's book of capacity. All numbers use the same units as
// types.Resources (milli-cores / bytes) and describe *limit* capacity,
// because limits are what the kernel can actually enforce.
type Ledger struct {
	Capacity         types.Resources `json:"capacity"`         // node total
	Allocated        types.Resources `json:"allocated"`        // sum of effective limits in force
	ReservedInflight types.Resources `json:"reservedInflight"` // max(old,new) of adjusting containers minus their in-force share
}

// Free returns what the scheduler may hand out. Per rule 5, containers in
// the middle of an adjustment occupy the larger of their old and new
// specs, so in-flight reservations are already deducted here.
func (l Ledger) Free() types.Resources {
	return types.Resources{
		CPUMilli: l.Capacity.CPUMilli - l.Allocated.CPUMilli - l.ReservedInflight.CPUMilli,
		MemBytes: l.Capacity.MemBytes - l.Allocated.MemBytes - l.ReservedInflight.MemBytes,
	}
}

// Node ties kernel, runtime and ledger together.
type Node struct {
	Name       string
	ParentPath string // cgroup path of the parent slice, e.g. /kubepods
	k          *kernel.Kernel
	rt         *runtime.Runtime
	clk        clock.Clock
	ledger     Ledger

	// restartDowntime is how long an agent restart freezes new operations.
	restartDowntime time.Duration
}

func New(name, parentPath string, capacity types.Resources, k *kernel.Kernel, rt *runtime.Runtime, clk clock.Clock) (*Node, error) {
	n := &Node{
		Name:            name,
		ParentPath:      parentPath,
		k:               k,
		rt:              rt,
		clk:             clk,
		restartDowntime: 20 * time.Second,
	}
	// Install root limits = node capacity.
	if err := k.Apply([]kernel.Op{
		{Path: "/", Kind: kernel.SetCPUQuota, Value: kernel.CPULimitToQuota(capacity.CPUMilli)},
		{Path: "/", Kind: kernel.SetMemMax, Value: kernel.MemToPages(capacity.MemBytes)},
		{Path: "/", Kind: kernel.SetMemHigh, Value: kernel.MemToPages(capacity.MemBytes)},
		{Path: "/", Kind: kernel.SetCPUWeight, Value: kernel.WeightMax},
	}); err != nil {
		return nil, err
	}
	if err := k.Mkdir(parentPath, "/"); err != nil {
		return nil, err
	}
	n.ledger.Capacity = types.Resources{
		CPUMilli: kernel.QuotaToEffectiveLimit(kernel.CPULimitToQuota(capacity.CPUMilli)),
		MemBytes: kernel.MemToPages(capacity.MemBytes),
	}
	// Parent starts empty.
	if err := k.Apply([]kernel.Op{
		{Path: parentPath, Kind: kernel.SetCPUQuota, Value: 0},
		{Path: parentPath, Kind: kernel.SetMemMax, Value: 0},
		{Path: parentPath, Kind: kernel.SetMemHigh, Value: 0},
		{Path: parentPath, Kind: kernel.SetCPUWeight, Value: kernel.WeightMin},
	}); err != nil {
		return nil, err
	}
	return n, nil
}

func (n *Node) Ledger() Ledger            { return n.ledger }
func (n *Node) Kernel() *kernel.Kernel    { return n.k }
func (n *Node) Runtime() *runtime.Runtime { return n.rt }
func (n *Node) Clock() clock.Clock        { return n.clk }

// AddContainer registers a freshly created container in the ledger. The
// runtime.Create must already have built its cgroup directory.
func (n *Node) AddContainer(c *runtime.Container) error {
	eff := kernel.EffectiveSpec(c.Declared)
	// Install initial limits through the same ordered protocol: parent
	// first (it only grows), then child.
	parentLim, err := n.parentLimits()
	if err != nil {
		return err
	}
	newParent := sumOne(parentLim, eff.Request, eff.Limit)
	parentWeight := parentLim.CPUWeight + kernel.CPURequestToWeight(c.Declared.Request.CPUMilli)
	ops := buildParentOps(n.ParentPath, parentLim, newParent, parentWeight)
	ops = append(ops, buildContainerOps(c.CgroupPath, c.Declared, eff)...)
	if err := n.rt.Apply(ops); err != nil {
		return fmt.Errorf("bootstrap apply for %s: %w", c.ID, err)
	}
	n.ledger.Allocated = n.ledger.Allocated.Add(eff.Limit)
	return nil
}

// Reconcile rebuilds the ledger and parent slice from what is actually
// installed in the cgroup tree. Used after an agent restart: the kernel and
// containers survived, only the in-memory ledger was lost.
func (n *Node) Reconcile() error {
	var alloc types.Resources
	parentLim := LimitsView{CPUWeight: kernel.WeightMin}
	for _, c := range n.rt.List() {
		eff, err := n.rt.EffectiveSpec(c.ID)
		if err != nil {
			return err
		}
		alloc = alloc.Add(eff.Limit)
		l, err := n.k.Read(c.CgroupPath)
		if err != nil {
			return err
		}
		parentLim.CPUWeight += l.CPUWeight
		parentLim.CPUQuota += l.CPUQuota
		parentLim.MemHigh += l.MemHigh
		parentLim.MemMax += l.MemMax
	}
	n.ledger.Allocated = alloc
	n.ledger.ReservedInflight = types.Resources{}
	// Parent slice should already match; overwrite defensively (no child
	// can exceed it, and this value is exactly the child sum). Recovery
	// bypasses fault injection by design — a pending injected failure is
	// meant for a queued adjustment, not for rebuilding the books.
	ops := buildParentOps(n.ParentPath, mustRead(n.k, n.ParentPath), parentLim, parentLim.CPUWeight)
	if err := n.k.ApplyRecovery(ops); err != nil {
		return err
	}
	return nil
}

// LimitsView is the kernel-shaped four-tuple, reused for parent math.
type LimitsView = kernel.Limits

func (n *Node) parentLimits() (kernel.Limits, error) { return n.k.Read(n.ParentPath) }

func mustRead(k *kernel.Kernel, path string) kernel.Limits {
	l, err := k.Read(path)
	if err != nil {
		panic(err)
	}
	return l
}

// Reserve marks capacity for an in-flight adjustment. delta is
// max(old,new)-old so it is always non-negative; rule 5 keeps not-yet-freed
// capacity away from new containers.
func (n *Node) Reserve(delta types.Resources) {
	if delta.AnyNegative() {
		panic(fmt.Sprintf("negative reservation %+v", delta))
	}
	n.ledger.ReservedInflight = n.ledger.ReservedInflight.Add(delta)
}

// ReleaseReservation removes a previously booked reservation.
func (n *Node) ReleaseReservation(delta types.Resources) {
	n.ledger.ReservedInflight = n.ledger.ReservedInflight.Sub(delta)
	if n.ledger.ReservedInflight.AnyNegative() {
		panic(fmt.Sprintf("negative inflight reservation: %+v", n.ledger.ReservedInflight))
	}
}

// AdjustResult reports what happened.
type AdjustResult struct {
	ContainerID string
	OldEff      types.Spec
	NewEff      types.Spec
	Restarted   bool
	Downtime    time.Duration
	KernelOps   []kernel.Op
}

// Adjust moves one container from oldSpec to newSpec using the ordered
// two-layer protocol. restarted indicates the change cost a container
// bounce (memory hot-resize disallowed). On runtime/kernel failure every
// installed write is rolled back in reverse order and the ledger is
// untouched.
func (n *Node) Adjust(c *runtime.Container, oldSpec, newSpec types.Spec) (*AdjustResult, error) {
	oldEff := kernel.EffectiveSpec(oldSpec)
	newEff := kernel.EffectiveSpec(newSpec)

	parentBefore, err := n.parentLimits()
	if err != nil {
		return nil, err
	}
	parentAfter := parentLimAfter(parentBefore, oldEff, newEff,
		kernel.CPURequestToWeight(oldSpec.Request.CPUMilli),
		kernel.CPURequestToWeight(newSpec.Request.CPUMilli))

	parentOps := buildParentOps(n.ParentPath, parentBefore, parentAfter, parentAfter.CPUWeight)
	childOps := buildContainerOps(c.CgroupPath, newSpec, newEff)

	growCPU := newEff.Limit.CPUMilli > oldEff.Limit.CPUMilli
	growMem := newEff.Limit.MemBytes > oldEff.Limit.MemBytes
	growAny := growCPU || growMem

	// Snapshot child limits before any write so a phase-2 failure can be
	// rolled back to exactly the pre-call state.
	childBefore, err := n.k.Read(c.CgroupPath)
	if err != nil {
		return nil, err
	}

	// Rule 4 ordering.
	var first, second []kernel.Op
	if growAny {
		first, second = parentOps, childOps // up: parent then child
	} else {
		first, second = childOps, parentOps // down: child then parent
	}

	// Phase 1. Runtime/kernel fault injection is only delivered on the
	// adjustment path — bootstrap and post-restart reconcile must not be
	// disrupted by a failure armed for a container update.
	if err := n.rt.ApplyAdjustment(first); err != nil {
		// Nothing landed: Apply is all-or-nothing inside the kernel.
		return nil, fmt.Errorf("phase1 apply: %w", err)
	}
	// Phase 2 with full rollback of phase 1 on failure. The rollback batch
	// restores both snapshots in the safe direction for those values.
	if err := n.rt.ApplyAdjustment(second); err != nil {
		rb := buildRollbackOps(n.ParentPath, parentBefore, c.CgroupPath, childBefore)
		if rerr := n.k.Apply(rb); rerr != nil {
			panic(fmt.Sprintf("rollback failed, cgroup tree corrupted: %v (original: %v)", rerr, err))
		}
		return nil, fmt.Errorf("phase2 apply (rolled back): %w", err)
	}

	// Restart path for memory changes the container cannot hot-resize.
	restarted := false
	var downtime time.Duration
	if runtime.NeedsRestart(c, oldSpec.Request, newSpec.Request) {
		// Deterministic downtime: 25-40s, the "闸机断网几十秒" window.
		downtime = 25*time.Second + time.Duration((n.deterministicJitter(c.ID)))
		if err := n.rt.Restart(c.ID, downtime); err != nil {
			return nil, err
		}
		restarted = true
	}

	// Ledger moves by the delta of effective limits.
	delta := newEff.Limit.Sub(oldEff.Limit)
	n.ledger.Allocated = n.ledger.Allocated.Add(delta)
	c.Declared = newSpec

	return &AdjustResult{
		ContainerID: c.ID,
		OldEff:      oldEff,
		NewEff:      newEff,
		Restarted:   restarted,
		Downtime:    downtime,
		KernelOps:   append(append([]kernel.Op{}, first...), second...),
	}, nil
}

// deterministicJitter picks a stable 0..15s offset per container so the
// simulation stays reproducible without Math/rand in the hot path.
func (n *Node) deterministicJitter(id string) time.Duration {
	var h uint32 = 2166136261
	for i := 0; i < len(id); i++ {
		h ^= uint32(id[i])
		h *= 16777619
	}
	return time.Duration(h%16) * time.Second
}

// Restart simulates the node agent process itself dying and coming back.
// Kernel state and containers persist; the in-memory ledger and in-flight
// reservations are rebuilt via Reconcile. The clock advances by the
// agent's startup window.
func (n *Node) Restart() error {
	n.clk.Advance(n.restartDowntime)
	return n.Reconcile()
}

// ---------------------------------------------------------------------------
// op builders
// ---------------------------------------------------------------------------

func buildContainerOps(path string, spec types.Spec, eff types.Spec) []kernel.Op {
	return []kernel.Op{
		{Path: path, Kind: kernel.SetCPUWeight, Value: kernel.CPURequestToWeight(spec.Request.CPUMilli)},
		{Path: path, Kind: kernel.SetCPUQuota, Value: kernel.CPULimitToQuota(spec.Limit.CPUMilli)},
		{Path: path, Kind: kernel.SetMemHigh, Value: eff.Request.MemBytes},
		{Path: path, Kind: kernel.SetMemMax, Value: eff.Limit.MemBytes},
	}
}

// buildParentOps emits only the control files that actually change, so the
// ordered batches stay minimal and readable in the timeline.
func buildParentOps(path string, before, after kernel.Limits, weightAfter int64) []kernel.Op {
	var ops []kernel.Op
	if weightAfter != before.CPUWeight {
		ops = append(ops, kernel.Op{Path: path, Kind: kernel.SetCPUWeight, Value: weightAfter})
	}
	if after.CPUQuota != before.CPUQuota {
		ops = append(ops, kernel.Op{Path: path, Kind: kernel.SetCPUQuota, Value: after.CPUQuota})
	}
	if after.MemHigh != before.MemHigh {
		ops = append(ops, kernel.Op{Path: path, Kind: kernel.SetMemHigh, Value: after.MemHigh})
	}
	if after.MemMax != before.MemMax {
		ops = append(ops, kernel.Op{Path: path, Kind: kernel.SetMemMax, Value: after.MemMax})
	}
	return ops
}

// parentLimAfter computes the parent slice's new aggregate. CPU quota and
// memory.max track child *limits* while memory.high tracks child *requests*
// — the two memory control files are separate books and must not be mixed.
func parentLimAfter(before kernel.Limits, oldEff, newEff types.Spec, oldWeight, newWeight int64) kernel.Limits {
	return kernel.Limits{
		CPUWeight: before.CPUWeight - oldWeight + newWeight,
		CPUQuota: before.CPUQuota -
			kernel.CPULimitToQuota(oldEff.Limit.CPUMilli) +
			kernel.CPULimitToQuota(newEff.Limit.CPUMilli),
		MemHigh: before.MemHigh - oldEff.Request.MemBytes + newEff.Request.MemBytes,
		MemMax:  before.MemMax - oldEff.Limit.MemBytes + newEff.Limit.MemBytes,
	}
}

// sumOne adds a container's contribution when bootstrapping the parent
// slice: high from request, max/quota from limit.
func sumOne(l kernel.Limits, req, limit types.Resources) kernel.Limits {
	l.CPUQuota += kernel.CPULimitToQuota(limit.CPUMilli)
	l.MemHigh += req.MemBytes
	l.MemMax += limit.MemBytes
	return l
}

// buildRollbackOps restores both layers to their pre-Adjust snapshots after
// a phase-2 failure. Phase 1 never failed (kernel Apply is all-or-nothing),
// so only the layer touched by phase 1 actually differs — but installing
// full snapshots is idempotent and keeps the ordering explicit:
//
//	grow   (phase1 = parent up)   -> restore parent down (child unchanged)
//	shrink (phase1 = child down)  -> restore child up, then parent up
func buildRollbackOps(parentPath string, parentSnap kernel.Limits, childPath string, childSnap kernel.Limits) []kernel.Op {
	restoreParent := []kernel.Op{
		{Path: parentPath, Kind: kernel.SetCPUWeight, Value: parentSnap.CPUWeight},
		{Path: parentPath, Kind: kernel.SetCPUQuota, Value: parentSnap.CPUQuota},
		{Path: parentPath, Kind: kernel.SetMemHigh, Value: parentSnap.MemHigh},
		{Path: parentPath, Kind: kernel.SetMemMax, Value: parentSnap.MemMax},
	}
	restoreChild := []kernel.Op{
		{Path: childPath, Kind: kernel.SetCPUWeight, Value: childSnap.CPUWeight},
		{Path: childPath, Kind: kernel.SetCPUQuota, Value: childSnap.CPUQuota},
		{Path: childPath, Kind: kernel.SetMemHigh, Value: childSnap.MemHigh},
		{Path: childPath, Kind: kernel.SetMemMax, Value: childSnap.MemMax},
	}
	// Child-first then parent: the child goes back to values known to fit
	// under the *current* (shrunk) parent, then the parent grows back.
	return append(restoreChild, restoreParent...)
}
