// Package sim drives the deterministic morning-rush workload: a fixed-seed
// stream of scale-up/down requests, random agent restarts and random
// runtime adjustment failures, with invariants re-checked after every tick.
package sim

import (
	"fmt"
	"math/rand/v2"
	"time"

	"skiagent/internal/clock"
	"skiagent/internal/controller"
	"skiagent/internal/kernel"
	"skiagent/internal/node"
	"skiagent/internal/runtime"
	"skiagent/internal/scheduler"
	"skiagent/internal/types"
	"skiagent/internal/wal"
)

const parentSlice = "/kubepods"

// Config fixes the whole scenario; changing Seed changes every random draw.
type Config struct {
	Seed            uint64
	Ticks           int
	TickInterval    time.Duration
	RequestsPerTick int
	NodeCapacity    types.Resources
	RestartTicks    int // number of randomly scheduled agent restarts
	FailRatePct     int // chance per generated request that its next apply fails
	WALPath         string
}

func DefaultConfig() Config {
	return Config{
		Seed:            20261203,
		Ticks:           90, // 90 virtual minutes around opening
		TickInterval:    time.Minute,
		RequestsPerTick: 3,
		NodeCapacity: types.Resources{
			CPUMilli: 16000,                   // 16 cores
			MemBytes: 32 * 1024 * 1024 * 1024, // 32 GiB
		},
		RestartTicks: 4,
		FailRatePct:  8,
	}
}

// ContainerTemplate describes one workload at boot.
type ContainerTemplate struct {
	ID        string
	Name      string
	HotMemory bool
	Spec      types.Spec
}

// Report is the self-test result.
type Report struct {
	Seed                uint64
	Ticks               int
	Containers          int
	Submitted           int
	ByStatus            map[controller.Status]int
	AgentRestarts       int
	InjectedFailures    int
	InvariantChecks     int
	InvariantFailures   []string
	MaxWait             time.Duration
	AvgWait             time.Duration
	MaxApply            time.Duration
	TotalDowntime       time.Duration
	RestartedContainers int
	EverTemporary       int // requests parked at least once (may have later succeeded)
}

type Runner struct {
	cfg  Config
	rng  *rand.Rand
	clk  *clock.Virtual
	k    *kernel.Kernel
	rt   *runtime.Runtime
	n    *node.Node
	sch  *scheduler.Scheduler
	wal  *wal.Log
	ctl  *controller.Controller
	ctrs []*runtime.Container

	webTicks  int
	faultFlip bool

	surgeTicks      map[int]bool
	impossibleTicks map[int]bool
}

func New(cfg Config) (*Runner, error) {
	rng := rand.New(rand.NewPCG(cfg.Seed, cfg.Seed^0x9e3779b97f4a7c15))
	clk := clock.NewVirtual(time.Date(2026, 12, 5, 7, 30, 0, 0, time.Local)) // Saturday 07:30
	k := kernel.New()
	rt := runtime.New(k, clk)
	n, err := node.New("node-base-01", parentSlice, cfg.NodeCapacity, k, rt, clk)
	if err != nil {
		return nil, err
	}
	journal, err := wal.Open(cfg.WALPath)
	if err != nil {
		return nil, err
	}
	sch := scheduler.New()
	ctl := controller.New(clk, n, sch, journal)

	r := &Runner{
		cfg: cfg, rng: rng, clk: clk, k: k, rt: rt, n: n, sch: sch,
		wal: journal, ctl: ctl,
	}
	if err := r.bootstrap(); err != nil {
		return nil, err
	}
	return r, nil
}

// bootstrap creates the resort's six workloads: ticketing (the weekend
// hotspot), lift dispatch, cableway monitor plus their sidecars.
func (r *Runner) bootstrap() error {
	templates := []ContainerTemplate{
		{"ticketing-1", "闸机计票-1", false, types.Spec{
			Request: types.Resources{CPUMilli: 2000, MemBytes: 2 * GiB},
			Limit:   types.Resources{CPUMilli: 4000, MemBytes: 4 * GiB},
		}},
		{"ticketing-2", "闸机计票-2", false, types.Spec{
			Request: types.Resources{CPUMilli: 2000, MemBytes: 2 * GiB},
			Limit:   types.Resources{CPUMilli: 4000, MemBytes: 4 * GiB},
		}},
		{"lift-dispatch-1", "缆车调度-1", true, types.Spec{
			Request: types.Resources{CPUMilli: 1000, MemBytes: 1 * GiB},
			Limit:   types.Resources{CPUMilli: 1000, MemBytes: 1 * GiB}, // Guaranteed
		}},
		{"lift-dispatch-2", "缆车调度-2", true, types.Spec{
			Request: types.Resources{CPUMilli: 1000, MemBytes: 1 * GiB},
			Limit:   types.Resources{CPUMilli: 1000, MemBytes: 1 * GiB},
		}},
		{"cableway-mon-1", "索道监控-1", true, types.Spec{
			Request: types.Resources{CPUMilli: 500, MemBytes: 768 * MiB},
			Limit:   types.Resources{CPUMilli: 1500, MemBytes: 2 * GiB},
		}},
		{"gateway", "山脚网关", true, types.Spec{
			Request: types.Resources{CPUMilli: 500, MemBytes: 512 * MiB},
			Limit:   types.Resources{CPUMilli: 1000, MemBytes: 1 * GiB},
		}},
	}
	for _, t := range templates {
		c := &runtime.Container{
			ID: t.ID, Name: t.Name, ParentPath: parentSlice,
			CgroupPath:          fmt.Sprintf("%s/%s", parentSlice, t.ID),
			MemoryResizeAllowed: t.HotMemory,
			Declared:            t.Spec,
		}
		if err := r.rt.Create(c); err != nil {
			return err
		}
		if err := r.n.AddContainer(c); err != nil {
			return err
		}
		r.ctrs = append(r.ctrs, c)
	}
	return nil
}

const (
	MiB = 1024 * 1024
	GiB = 1024 * MiB
)

// Run executes the full scenario and returns the self-test report.
func (r *Runner) Run() (*Report, error) {
	rep := &Report{Seed: r.cfg.Seed, Ticks: r.cfg.Ticks, Containers: len(r.ctrs), ByStatus: map[controller.Status]int{}}

	// Restart tick schedule drawn up front from the seeded RNG.
	restartAt := map[int]bool{}
	for len(restartAt) < r.cfg.RestartTicks {
		t := 8 + r.rng.IntN(r.cfg.Ticks-16) // avoid the very first/last ticks
		restartAt[t] = true
	}
	// Surge windows: extra bursts inside the opening hour and once mid-day.
	// Each is followed by quieter ticks where shrink requests release the
	// capacity, so parked Temporary requests auto-recover and re-admit.
	r.surgeTicks = map[int]bool{}
	for _, t := range []int{5, 6, 12, 13, 40, 41} {
		r.surgeTicks[t] = true
	}
	// Impossible lane: a handful of requests that exceed the node total no
	// matter how free the node is.
	r.impossibleTicks = map[int]bool{}
	for _, t := range []int{3, 18, 45, 70} {
		r.impossibleTicks[t] = true
	}

	for tick := 0; tick < r.cfg.Ticks; tick++ {
		// 1. Morning-rush shaped traffic. The opening hour carries a heavy
		//    scale-up burst; scheduled "surge" ticks pile requests beyond
		//    current free capacity to exercise the Temporary/auto-retry
		//    path; the post-rush phase scales workloads back down.
		nReq := r.cfg.RequestsPerTick
		surge := r.surgeTicks[tick]
		if tick < r.cfg.Ticks/3 {
			nReq = r.cfg.RequestsPerTick * 3 // the 10x-pressure opening hour
		}
		if surge {
			nReq += 4
		}
		for i := 0; i < nReq; i++ {
			if err := r.generateRequest(tick, surge); err != nil {
				return nil, err
			}
		}
		// A few deliberately oversized requests prove the Impossible lane.
		if r.impossibleTicks[tick] {
			if err := r.generateImpossible(); err != nil {
				return nil, err
			}
		}

		// 2. Random agent restart.
		if restartAt[tick] {
			if err := r.ctl.AgentRestart(); err != nil {
				return nil, err
			}
			if fails := r.checkInvariants(tick); len(fails) > 0 {
				rep.InvariantFailures = append(rep.InvariantFailures, fails...)
			}
			rep.InvariantChecks++
		}

		// 3. One scheduling pass.
		r.ctl.Tick()

		// 4. Verify the books after every single tick.
		rep.InvariantChecks++
		if fails := r.checkInvariants(tick); len(fails) > 0 {
			rep.InvariantFailures = append(rep.InvariantFailures, fails...)
		}
		r.clk.Advance(r.cfg.TickInterval)
	}

	// Drain: keep ticking until everything that can finish has finished.
	for drain := 0; drain < 20; drain++ {
		r.ctl.Tick()
		r.clk.Advance(r.cfg.TickInterval)
		rep.InvariantChecks++
		if fails := r.checkInvariants(r.cfg.Ticks + drain); len(fails) > 0 {
			rep.InvariantFailures = append(rep.InvariantFailures, fails...)
		}
	}

	r.fillReport(rep)
	return rep, nil
}

// generateRequest synthesizes one legal, QoS-preserving desired spec.
// During a surge every generated request is a scale-up; otherwise the
// direction mixes, with net scale-down dominating after the opening hour.
func (r *Runner) generateRequest(tick int, surge bool) error {
	c := r.ctrs[r.rng.IntN(len(r.ctrs))]
	cur := c.Declared
	cls := cur.Classify()

	// Bias: scale up during the opening hour and on surge ticks; the
	// post-rush phase mostly shrinks so parked requests can recover.
	scaleUp := surge || tick < r.cfg.Ticks/3 || r.rng.IntN(100) < 35
	desired := r.mutateSpec(cur, cls, scaleUp)
	if err := desired.Validate(); err != nil {
		return err
	}
	req, err := r.ctl.Submit(c.ID, desired)
	if err != nil {
		return err
	}

	// Fault injection is armed ONLY for requests that actually reached the
	// queue (a rejected/impossible request never reaches Apply), so every
	// injected failure is guaranteed to be consumed and retried.
	if req.Status == controller.StatusQueued || req.Status == controller.StatusTemporary {
		if r.rng.IntN(100) < r.cfg.FailRatePct {
			if r.rng.IntN(2) == 0 {
				r.rt.FailNext(1)
			} else {
				r.k.FailNext(1)
			}
		}
	}
	return nil
}

// generateImpossible builds a QoS-preserving request whose target exceeds
// the node total: it lands in the Impossible lane and is never retried.
func (r *Runner) generateImpossible() error {
	c := r.ctrs[r.rng.IntN(len(r.ctrs))]
	cur := c.Declared
	overCPU := r.cfg.NodeCapacity.CPUMilli + int64(2000+r.rng.IntN(6000))
	overMem := r.cfg.NodeCapacity.MemBytes + int64(2+r.rng.IntN(6))*GiB
	desired := types.Spec{
		Request: types.Resources{CPUMilli: overCPU, MemBytes: overMem},
		Limit:   types.Resources{CPUMilli: overCPU, MemBytes: overMem},
	}
	if cur.Classify() == types.QoSBurstable {
		// Preserve the Burstable shape while still exceeding the total.
		desired.Request = types.Resources{
			CPUMilli: overCPU / 2,
			MemBytes: overMem / 2,
		}
	}
	if _, err := r.ctl.Submit(c.ID, desired); err != nil {
		return err
	}
	return nil
}

// mutateSpec moves the spec while preserving its QoS class and validity.
func (r *Runner) mutateSpec(cur types.Spec, cls types.QoSClass, up bool) types.Spec {
	next := cur
	factor := func() float64 {
		// 10%..60% steps.
		return 1.0 + float64(10+r.rng.IntN(51))/100.0
	}
	scaleCPU := func(v int64) int64 {
		if up {
			return int64(float64(v) * factor())
		}
		f := 1.0 - float64(10+r.rng.IntN(41))/100.0
		if f < 0.5 {
			f = 0.5
		}
		nv := int64(float64(v) * f)
		if nv < 50 {
			nv = 50
		}
		return nv
	}
	scaleMem := func(v int64) int64 {
		if up {
			return int64(float64(v) * factor())
		}
		f := 0.6 + float64(r.rng.IntN(30))/100.0
		nv := int64(float64(v) * f)
		if nv < 64*MiB {
			nv = 64 * MiB
		}
		return nv
	}

	next.Request.CPUMilli = scaleCPU(cur.Request.CPUMilli)
	next.Limit.CPUMilli = scaleCPU(cur.Limit.CPUMilli)
	next.Request.MemBytes = scaleMem(cur.Request.MemBytes)
	next.Limit.MemBytes = scaleMem(cur.Limit.MemBytes)

	switch cls {
	case types.QoSGuaranteed:
		// Keep request == limit on both dimensions at all times.
		next.Request.CPUMilli = next.Limit.CPUMilli
		next.Request.MemBytes = next.Limit.MemBytes
	case types.QoSBurstable:
		// Keep a strict request < limit relation.
		if next.Request.CPUMilli >= next.Limit.CPUMilli {
			next.Limit.CPUMilli = next.Request.CPUMilli * 2
		}
		if next.Request.MemBytes >= next.Limit.MemBytes {
			next.Limit.MemBytes = next.Request.MemBytes * 2
		}
	case types.QoSBestEffort:
		next = cur // nothing to resize for an undeclared container
	}

	// Hard cap so random walks don't run away; also produces some
	// Impossible requests against the 16C/32GiB node.
	capCPU := int64(24000)
	capMem := int64(40 * GiB)
	if next.Limit.CPUMilli > capCPU {
		next.Limit.CPUMilli = capCPU
	}
	if next.Limit.MemBytes > capMem {
		next.Limit.MemBytes = capMem
	}
	if cls == types.QoSGuaranteed {
		next.Request.CPUMilli = next.Limit.CPUMilli
		next.Request.MemBytes = next.Limit.MemBytes
	} else {
		if next.Request.CPUMilli > next.Limit.CPUMilli {
			next.Request.CPUMilli = next.Limit.CPUMilli / 2
		}
		if next.Request.MemBytes > next.Limit.MemBytes {
			next.Request.MemBytes = next.Limit.MemBytes / 2
		}
	}
	return next
}

// fillReport summarizes final state.
func (r *Runner) fillReport(rep *Report) {
	var totalWait, totalApply time.Duration
	var nEff int
	var downtime time.Duration
	var restarted, everTemporary int
	for _, req := range r.ctl.Requests() {
		rep.ByStatus[req.Status]++
		rep.Submitted++
		if req.EverTemporary > 0 {
			everTemporary++
		}
		if req.Status == controller.StatusEffective {
			nEff++
			totalWait += req.WaitDuration
			totalApply += req.ApplyDuration
		}
	}
	rep.EverTemporary = everTemporary
	for _, c := range r.rt.List() {
		downtime += c.CumulativeDowntime
		if c.RestartCount > 0 {
			restarted++
		}
	}
	st := r.ctl.Stats()
	if nEff > 0 {
		rep.AvgWait = totalWait / time.Duration(nEff)
	}
	rep.MaxWait = st.MaxWait
	rep.MaxApply = st.MaxApply
	rep.AgentRestarts = st.Restarts
	rep.InjectedFailures = st.InjectedFailures
	rep.TotalDowntime = downtime
	rep.RestartedContainers = restarted
}

// Controller exposes the controller to the web layer.
func (r *Runner) Controller() *controller.Controller { return r.ctl }
func (r *Runner) Node() *node.Node                   { return r.n }
func (r *Runner) Close()                             { r.wal.Close() }
