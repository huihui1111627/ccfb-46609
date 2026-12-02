// Package controller is the request-processing heart of the node agent.
// It owns adjustment-request lifecycle (queue -> admitted -> applying ->
// effective/failed/parked), greedy batching under node capacity, in-flight
// reservations (rule 5), QoS preservation (rule 6) and WAL-based recovery
// when the node process restarts.
package controller

import (
	"fmt"
	"sort"
	"sync"
	"time"

	"skiagent/internal/clock"
	"skiagent/internal/kernel"
	"skiagent/internal/node"
	"skiagent/internal/runtime"
	"skiagent/internal/scheduler"
	"skiagent/internal/types"
	"skiagent/internal/wal"
)

type Status string

const (
	StatusQueued     Status = "Queued"     // waiting for capacity
	StatusTemporary  Status = "Temporary"  // parked: shortfall now, auto-retried
	StatusImpossible Status = "Impossible" // exceeds node total, never retried
	StatusRejected   Status = "Rejected"   // QoS change / invalid, never retried
	StatusApplying   Status = "Applying"   // in-flight two-layer update
	StatusEffective  Status = "Effective"  // took effect
	StatusFailed     Status = "Failed"     // exhausted retries after runtime failures
	StatusSuperseded Status = "Superseded" // replaced by a newer request for same container
)

const maxAttempts = 3

// Request is one adjustment request and its full lifecycle record.
type Request struct {
	ID            string               `json:"id"`
	ContainerID   string               `json:"containerId"`
	OldSpec       types.Spec           `json:"oldSpec"`
	DesiredSpec   types.Spec           `json:"desiredSpec"`
	EffectiveSpec types.Spec           `json:"effectiveSpec"` // post-rounding, once applied
	Status        Status               `json:"status"`
	Reason        string               `json:"reason,omitempty"`
	Shortfall     *scheduler.Shortfall `json:"shortfall,omitempty"`

	QueuedAt    time.Time  `json:"queuedAt"`
	StartedAt   *time.Time `json:"startedAt,omitempty"`
	EffectiveAt *time.Time `json:"effectiveAt,omitempty"`
	FinishedAt  *time.Time `json:"finishedAt,omitempty"`

	WaitDuration  time.Duration `json:"waitDuration"`  // queued -> applying
	ApplyDuration time.Duration `json:"applyDuration"` // applying -> effective
	Restarted     bool          `json:"restarted"`
	Downtime      time.Duration `json:"restartDowntime"`
	Attempts      int           `json:"attempts"`
	// EverTemporary counts how many times this request was parked for
	// insufficient capacity; it stays set even after auto-retry succeeds,
	// so the dashboard can show the temporary->effective recovery.
	EverTemporary   int `json:"everTemporary"`
	EverParkedTicks int `json:"everParkedTicks"`

	// reservation booked under rule 5 while Applying.
	reservation types.Resources
	lastError   string
}

// TimelineEvent is one row in the "从提出到生效的经过" panel.
type TimelineEvent struct {
	At        time.Time   `json:"at"`
	RequestID string      `json:"requestId"`
	Container string      `json:"container"`
	Kind      string      `json:"kind"`
	Detail    string      `json:"detail"`
	Ops       []kernel.Op `json:"ops,omitempty"`
}

// Stats aggregate the timing numbers the dashboard shows.
type Stats struct {
	Submitted        int           `json:"submitted"`
	Effective        int           `json:"effective"`
	Temporary        int           `json:"temporary"`
	Impossible       int           `json:"impossible"`
	Rejected         int           `json:"rejected"`
	Failed           int           `json:"failed"`
	Superseded       int           `json:"superseded"`
	Restarts         int           `json:"restarts"`
	InjectedFailures int           `json:"injectedFailures"`
	MaxWait          time.Duration `json:"maxWait"`
	TotalWait        time.Duration `json:"totalWait"`
	MaxApply         time.Duration `json:"maxApply"`
}

type Controller struct {
	mu      sync.Mutex
	clk     clock.Clock
	n       *node.Node
	sch     *scheduler.Scheduler
	journal *wal.Log

	reqs     map[string]*Request
	order    []string // submission order
	timeline []TimelineEvent
	stats    Stats
	seq      int64
}

func New(clk clock.Clock, n *node.Node, sch *scheduler.Scheduler, journal *wal.Log) *Controller {
	return &Controller{
		clk: clk, n: n, sch: sch, journal: journal,
		reqs: map[string]*Request{},
	}
}

func (c *Controller) now() time.Time { return c.clk.Now() }

func (c *Controller) nextID() string {
	c.seq++
	return fmt.Sprintf("req-%04d", c.seq)
}

// ---------------------------------------------------------------------------
// Submission
// ---------------------------------------------------------------------------

// Submit records a new adjustment request. Structural, QoS and
// over-total-capacity checks happen immediately; mere "not enough free
// right now" requests stay queued and get retried by Tick.
func (c *Controller) Submit(containerID string, desired types.Spec) (*Request, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	ctr, ok := c.n.Runtime().Get(containerID)
	if !ok {
		return nil, fmt.Errorf("unknown container %s", containerID)
	}
	old := ctr.Declared
	if err := desired.Validate(); err != nil {
		return c.recordRejected(ctr, old, desired, err.Error())
	}
	if !types.SameClass(old, desired) {
		return c.recordRejected(ctr, old, desired,
			fmt.Sprintf("QoS 等级会从 %s 变为 %s, 按规则 6 拒绝", old.Classify(), desired.Classify()))
	}

	r := &Request{
		ID:          c.nextID(),
		ContainerID: containerID,
		OldSpec:     old,
		DesiredSpec: desired,
		Status:      StatusQueued,
		QueuedAt:    c.now(),
	}
	c.reqs[r.ID] = r
	c.order = append(c.order, r.ID)
	c.stats.Submitted++
	c.logEvent(ctr, r, "Queued", fmt.Sprintf("期望 CPU 请求 %dm/上限 %dm, 内存请求 %s/上限 %s",
		desired.Request.CPUMilli, desired.Limit.CPUMilli,
		types.FormatMiB(desired.Request.MemBytes), types.FormatMiB(desired.Limit.MemBytes)))
	c.appendWAL(wal.EvRequestQueued, r)

	// Rule 2 has two distinct checks:
	//  - Impossible: the target's absolute footprint exceeds the node
	//    total, so no amount of waiting can ever satisfy it.
	//  - Temporary: evaluated per tick against current free capacity,
	//    including rule-5 in-flight reservations.
	targetEff := kernel.EffectiveSpec(desired).Limit
	if targetEff.CPUMilli > c.n.Ledger().Capacity.CPUMilli ||
		targetEff.MemBytes > c.n.Ledger().Capacity.MemBytes {
		sf := c.sch.Evaluate(c.n.Ledger(), targetEff)
		r.Status = StatusImpossible
		r.Reason = sf.Reason
		r.Shortfall = &sf
		r.FinishedAt = ptrTime(c.now())
		c.stats.Impossible++
		c.logEvent(ctr, r, "Impossible", sf.Reason)
		c.appendWAL(wal.EvRequestRejected, r)
	}
	return r, nil
}

func (c *Controller) recordRejected(ctr *runtime.Container, old, desired types.Spec, reason string) (*Request, error) {
	r := &Request{
		ID: c.nextID(), ContainerID: ctr.ID, OldSpec: old, DesiredSpec: desired,
		Status: StatusRejected, Reason: reason, QueuedAt: c.now(), FinishedAt: ptrTime(c.now()),
	}
	c.reqs[r.ID] = r
	c.order = append(c.order, r.ID)
	c.stats.Submitted++
	c.stats.Rejected++
	c.logEvent(ctr, r, "Rejected", reason)
	c.appendWAL(wal.EvRequestRejected, r)
	return r, nil
}

// growthNeed is max(old,new)-old on the *limit* dimension: the extra node
// capacity a successful adjustment would consume beyond today's footprint.
func growthNeed(old, desired types.Spec) types.Resources {
	oldEff := kernel.EffectiveSpec(old).Limit
	newEff := kernel.EffectiveSpec(desired).Limit
	diff := newEff.Sub(oldEff)
	if diff.CPUMilli < 0 {
		diff.CPUMilli = 0
	}
	if diff.MemBytes < 0 {
		diff.MemBytes = 0
	}
	return diff
}

// ---------------------------------------------------------------------------
// Tick: the scheduling loop, driven by the virtual clock in sim mode and by
// a wall-clock timer in web mode.
// ---------------------------------------------------------------------------

func (c *Controller) Tick() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.supersedeStale()
	c.admitAndRun()
}

// supersedeStale: at most one pending request per container — the newest
// wins, the older ones are marked Superseded so they never consume capacity.
func (c *Controller) supersedeStale() {
	latest := map[string]string{}
	for _, id := range c.order {
		r := c.reqs[id]
		if r.Status != StatusQueued && r.Status != StatusTemporary {
			continue
		}
		if prev, ok := latest[r.ContainerID]; ok {
			old := c.reqs[prev]
			old.Status = StatusSuperseded
			old.FinishedAt = ptrTime(c.now())
			old.Reason = "同一容器有更新的调整请求, 本请求被取代"
			c.stats.Superseded++
			ctr, _ := c.n.Runtime().Get(old.ContainerID)
			c.logEvent(ctr, old, "Superseded", old.Reason)
			c.appendWAL(wal.EvRequestRejected, old)
		}
		latest[r.ContainerID] = id
	}
}

// admitAndRun greedily admits as many waiting requests as current capacity
// allows (rule: satisfy as many as possible within node capacity) and runs
// each admitted request immediately inside the same tick.
func (c *Controller) admitAndRun() {
	// Stable FIFO candidate list: parked (Temporary) first in queue order,
	// then fresh Queued — both are eligible every tick.
	var candidates []*Request
	for _, id := range c.order {
		r := c.reqs[id]
		if r.Status == StatusQueued || r.Status == StatusTemporary {
			candidates = append(candidates, r)
		}
	}
	sort.SliceStable(candidates, func(i, j int) bool {
		// Shrink-only requests first: they release capacity and cost no
		// reservation, helping the maximum-satisfaction objective.
		ri, rj := candidates[i], candidates[j]
		gi := growthNeed(ri.OldSpec, ri.DesiredSpec)
		gj := growthNeed(rj.OldSpec, rj.DesiredSpec)
		frei := gi.CPUMilli == 0 && gi.MemBytes == 0
		frej := gj.CPUMilli == 0 && gj.MemBytes == 0
		if frei != frej {
			return frei
		}
		return ri.QueuedAt.Before(rj.QueuedAt)
	})

	for _, r := range candidates {
		// The container's current declared spec may have moved since the
		// request was queued (an earlier request for it succeeded). Rebase.
		ctr, ok := c.n.Runtime().Get(r.ContainerID)
		if !ok {
			continue
		}
		r.OldSpec = ctr.Declared
		targetEff := kernel.EffectiveSpec(r.DesiredSpec).Limit
		if targetEff.CPUMilli > c.n.Ledger().Capacity.CPUMilli ||
			targetEff.MemBytes > c.n.Ledger().Capacity.MemBytes {
			sf := c.sch.Evaluate(c.n.Ledger(), targetEff)
			r.Status = StatusImpossible
			r.Reason = sf.Reason
			r.Shortfall = &sf
			r.FinishedAt = ptrTime(c.now())
			c.stats.Impossible++
			c.logEvent(ctr, r, "Impossible", sf.Reason)
			c.appendWAL(wal.EvRequestRejected, r)
			continue
		}
		need := growthNeed(r.OldSpec, r.DesiredSpec)
		sf := c.sch.Evaluate(c.n.Ledger(), need)
		switch sf.Verdict {
		case scheduler.VerdictImpossible:
			r.Status = StatusImpossible
			r.Reason = sf.Reason
			r.Shortfall = &sf
			r.FinishedAt = ptrTime(c.now())
			c.stats.Impossible++
			c.logEvent(ctr, r, "Impossible", sf.Reason)
			c.appendWAL(wal.EvRequestRejected, r)
			continue
		case scheduler.VerdictTemporary:
			if r.Status != StatusTemporary {
				r.Status = StatusTemporary
				r.EverTemporary++
				c.stats.Temporary++
			}
			r.EverParkedTicks++
			r.Reason = sf.Reason
			r.Shortfall = &sf
			c.logEvent(ctr, r, "Parked", sf.Reason)
			continue
		}

		// Admit: book the rule-5 reservation (max(old,new) view).
		r.Status = StatusApplying
		r.Attempts++
		started := c.now()
		r.StartedAt = &started
		r.WaitDuration = started.Sub(r.QueuedAt)
		r.reservation = need
		c.n.Reserve(need)
		c.appendWAL(wal.EvRequestStarted, r)
		c.logEvent(ctr, r, "Admitted",
			fmt.Sprintf("准入并预留 CPU %dm / %s (规则5: 在途按调大前后取大)",
				need.CPUMilli, types.FormatMiB(need.MemBytes)))

		c.execute(ctr, r)
	}
}

// execute runs the node-level two-layer adjustment and handles the outcome.
func (c *Controller) execute(ctr *runtime.Container, r *Request) {
	res, err := c.n.Adjust(ctr, r.OldSpec, r.DesiredSpec)
	// Reservation is always released here: success folds the delta into the
	// ledger's Allocated; failure leaves the ledger at the old spec, so the
	// booking must disappear either way.
	c.n.ReleaseReservation(r.reservation)
	r.reservation = types.Resources{}

	if err != nil {
		r.lastError = err.Error()
		c.logEvent(ctr, r, "ApplyFailed", err.Error())
		c.stats.InjectedFailures++
		c.appendWAL(wal.EvRequestFailed, r)
		if r.Attempts >= maxAttempts {
			r.Status = StatusFailed
			r.Reason = fmt.Sprintf("重试 %d 次仍失败: %s", r.Attempts, err.Error())
			now := c.now()
			r.FinishedAt = &now
			c.stats.Failed++
			c.logEvent(ctr, r, "Failed", r.Reason)
		} else {
			// Back to the queue for a later tick; ledger never changed.
			r.Status = StatusQueued
			r.StartedAt = nil
			c.logEvent(ctr, r, "RetryQueued",
				fmt.Sprintf("第 %d 次尝试失败, 回到队列等待重试", r.Attempts))
		}
		return
	}

	now := c.now()
	r.Status = StatusEffective
	r.EffectiveSpec = res.NewEff
	r.EffectiveAt = &now
	r.FinishedAt = &now
	r.ApplyDuration = now.Sub(*r.StartedAt)
	r.Restarted = res.Restarted
	r.Downtime = res.Downtime
	c.stats.Effective++
	c.stats.TotalWait += r.WaitDuration
	if r.WaitDuration > c.stats.MaxWait {
		c.stats.MaxWait = r.WaitDuration
	}
	if r.ApplyDuration > c.stats.MaxApply {
		c.stats.MaxApply = r.ApplyDuration
	}
	detail := fmt.Sprintf("生效: 实际 CPU 份额 %dm (申请 %dm, 差 %dm), 配额 %dm (申请上限 %dm, 差 %dm); 内存份额 %s (申请 %s), 上限 %s (申请 %s, 差 %s)",
		res.NewEff.Request.CPUMilli, r.DesiredSpec.Request.CPUMilli,
		res.NewEff.Request.CPUMilli-r.DesiredSpec.Request.CPUMilli,
		res.NewEff.Limit.CPUMilli, r.DesiredSpec.Limit.CPUMilli,
		res.NewEff.Limit.CPUMilli-r.DesiredSpec.Limit.CPUMilli,
		types.FormatMiB(res.NewEff.Request.MemBytes), types.FormatMiB(r.DesiredSpec.Request.MemBytes),
		types.FormatMiB(res.NewEff.Limit.MemBytes), types.FormatMiB(r.DesiredSpec.Limit.MemBytes),
		types.FormatMiB(res.NewEff.Limit.MemBytes-r.DesiredSpec.Limit.MemBytes))
	c.logEventWithOps(ctr, r, "Effective", detail, res.KernelOps)
	if res.Restarted {
		c.logEvent(ctr, r, "Restarted",
			fmt.Sprintf("容器不支持内存热调整, 重启断网 %s (累计 %d 次)", res.Downtime, ctr.RestartCount))
	}
	c.appendWAL(wal.EvRequestApplied, r)
}

// AgentRestart models the node agent process dying. Kernel + containers
// survive; the ledger and reservations are rebuilt from the cgroup tree,
// in-flight requests return to the queue and their wait clock keeps
// running against the original QueuedAt.
func (c *Controller) AgentRestart() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.n.Restart(); err != nil {
		return err
	}
	c.stats.Restarts++
	for _, r := range c.reqs {
		if r.Status == StatusApplying {
			r.Status = StatusQueued
			r.StartedAt = nil
			r.reservation = types.Resources{}
			ctr, _ := c.n.Runtime().Get(r.ContainerID)
			c.logEvent(ctr, r, "AgentRestart", "节点组件重启, 在途请求回到队列, 账本从 cgroup 重建")
		}
	}
	c.appendWALPlain(wal.EvNodeRestart, map[string]any{"at": c.now().UnixNano()})
	return nil
}

// ---------------------------------------------------------------------------
// Reads / snapshots
// ---------------------------------------------------------------------------

func (c *Controller) Requests() []*Request {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]*Request, 0, len(c.order))
	for _, id := range c.order {
		out = append(out, c.reqs[id])
	}
	return out
}

func (c *Controller) Timeline(limit int) []TimelineEvent {
	c.mu.Lock()
	defer c.mu.Unlock()
	if limit <= 0 || limit > len(c.timeline) {
		limit = len(c.timeline)
	}
	return append([]TimelineEvent(nil), c.timeline[len(c.timeline)-limit:]...)
}

func (c *Controller) Stats() Stats {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stats
}

func (c *Controller) logEvent(ctr *runtime.Container, r *Request, kind, detail string) {
	c.logEventWithOps(ctr, r, kind, detail, nil)
}

func (c *Controller) logEventWithOps(ctr *runtime.Container, r *Request, kind, detail string, ops []kernel.Op) {
	name := r.ContainerID
	if ctr != nil {
		name = ctr.Name
	}
	c.timeline = append(c.timeline, TimelineEvent{
		At: c.now(), RequestID: r.ID, Container: name,
		Kind: kind, Detail: detail, Ops: append([]kernel.Op(nil), ops...),
	})
	if len(c.timeline) > 2000 {
		c.timeline = c.timeline[len(c.timeline)-1500:]
	}
}

func (c *Controller) appendWAL(t wal.EventType, r *Request) {
	c.appendWALPlain(t, r)
}

func (c *Controller) appendWALPlain(t wal.EventType, payload any) {
	if c.journal == nil {
		return
	}
	if _, err := c.journal.Append(t, c.now().UnixNano(), payload); err != nil {
		panic(fmt.Sprintf("wal append: %v", err))
	}
}

func ptrTime(t time.Time) *time.Time { return &t }
