// Package runtime simulates the container runtime (the "runc/containerd"
// layer). It owns container lifecycle, the hot-resize declaration and
// restart accounting, and turns node-level adjustment plans into ordered
// kernel control-file writes.
package runtime

import (
	"fmt"
	"time"

	"skiagent/internal/clock"
	"skiagent/internal/kernel"
	"skiagent/internal/types"
)

type ContainerStatus string

const (
	StatusRunning   ContainerStatus = "Running"
	StatusRestarted ContainerStatus = "Restarting" // transient, during the几十秒断网
)

// Container is one workload the agent is managing. In the ski-resort story
// these are the ticketing, lift-dispatch and cableway-monitor services.
type Container struct {
	ID         string `json:"id"`
	Name       string `json:"name"`
	ParentPath string `json:"parentPath"`
	CgroupPath string `json:"cgroupPath"`
	// MemoryResizeAllowed is the container's own declaration: may memory be
	// resized without a restart? (rule 1)
	MemoryResizeAllowed bool            `json:"memoryResizeAllowed"`
	Declared            types.Spec      `json:"declared"` // last applied desired spec (pre-rounding view is kept by node)
	Status              ContainerStatus `json:"status"`
	RestartCount        int             `json:"restartCount"`
	CumulativeDowntime  time.Duration   `json:"cumulativeDowntime"`
	LastDowntime        time.Duration   `json:"lastDowntime"`
	CreatedAt           time.Time       `json:"createdAt"`
}

// NeedsRestart reports whether moving from old to new memory sizes requires
// bouncing the container, given its hot-resize declaration. CPU never needs
// a restart. Any memory change when hot resize is disallowed forces one.
func NeedsRestart(c *Container, oldMem, newMem types.Resources) bool {
	if !c.MemoryResizeAllowed && (oldMem.MemBytes != newMem.MemBytes) {
		return true
	}
	return false
}

// Runtime is the mock runtime.
type Runtime struct {
	k        *kernel.Kernel
	clk      clock.Clock
	ctrs     map[string]*Container
	failNext int // injected runtime-side failures (runc errors, shim down...)
	// failAfterN skips the next N adjustment batches and then fails the one
	// after that. It lets tests target phase 2 of the two-layer protocol.
	failAfterN int
}

func New(k *kernel.Kernel, clk clock.Clock) *Runtime {
	return &Runtime{k: k, clk: clk, ctrs: map[string]*Container{}}
}

// FailNext makes the next n Apply calls fail at the runtime boundary,
// before any kernel write happens.
func (r *Runtime) FailNext(n int) { r.failNext += n }

// FailAfterNextBatch arms a failure for the adjustment batch AFTER the next
// one — i.e. phase 2 when the node runs its standard two-batch protocol.
func (r *Runtime) FailAfterNextBatch() { r.failAfterN = 2 }

// Create registers a container and builds its cgroup directory.
func (r *Runtime) Create(c *Container) error {
	if _, exists := r.ctrs[c.ID]; exists {
		return fmt.Errorf("container %s already exists", c.ID)
	}
	if !r.k.PathExists(c.ParentPath) {
		return fmt.Errorf("parent slice %s missing for container %s", c.ParentPath, c.ID)
	}
	if err := r.k.Mkdir(c.CgroupPath, c.ParentPath); err != nil {
		return err
	}
	c.Status = StatusRunning
	c.CreatedAt = r.clk.Now()
	r.ctrs[c.ID] = c
	return nil
}

func (r *Runtime) Remove(id string) error {
	c, ok := r.ctrs[id]
	if !ok {
		return fmt.Errorf("no such container %s", id)
	}
	if err := r.k.Rmdir(c.CgroupPath); err != nil {
		return err
	}
	delete(r.ctrs, id)
	return nil
}

func (r *Runtime) Get(id string) (*Container, bool) {
	c, ok := r.ctrs[id]
	return c, ok
}

func (r *Runtime) List() []*Container {
	out := make([]*Container, 0, len(r.ctrs))
	for _, c := range r.ctrs {
		out = append(out, c)
	}
	return out
}

// Apply writes a batch of kernel ops on behalf of one container. The
// runtime fault injection fires here, before touching the kernel, so a
// failed call leaves every cgroup untouched.
func (r *Runtime) Apply(ops []kernel.Op) error {
	if r.failNext > 0 {
		r.failNext--
		return fmt.Errorf("injected runtime failure (shim unreachable)")
	}
	return r.k.Apply(ops)
}

// ApplyAdjustment is the container-resize entry point. Unlike plain Apply
// (used for bootstrap and post-restart reconciliation), it also consumes
// kernel-side injected faults, so failure injection only ever perturbs the
// adjustment path and never node bring-up or recovery.
func (r *Runtime) ApplyAdjustment(ops []kernel.Op) error {
	if r.failNext > 0 {
		r.failNext--
		return fmt.Errorf("injected runtime failure (shim unreachable)")
	}
	if r.failAfterN > 0 {
		// failAfterN counts the batches still to skip; when it reaches 1
		// the current batch is the target and fails. Arm value 1 therefore
		// means "fail the batch after the next one".
		if r.failAfterN == 1 {
			r.failAfterN = 0
			return fmt.Errorf("injected phase-2 runtime failure (shim unreachable)")
		}
		r.failAfterN--
	}
	return r.k.ApplyAdjustment(ops)
}

// Restart simulates bouncing the container: the turnstile loses network for
// the downtime window. The virtual clock advances by exactly that window.
func (r *Runtime) Restart(id string, downtime time.Duration) error {
	c, ok := r.ctrs[id]
	if !ok {
		return fmt.Errorf("no such container %s", id)
	}
	c.Status = StatusRestarted
	c.RestartCount++
	// In real life the process exits and the CRI pulls it back up after the
	// downtime; cgroup settings persist across the re-exec. We model the
	// elapsed wall time instead of actually destroying the cgroup.
	r.clk.Advance(downtime)
	c.Status = StatusRunning
	c.CumulativeDowntime += downtime
	c.LastDowntime = downtime
	return nil
}

// EffectiveSpec reads the installed cgroup limits and converts them back to
// the milli/byte view — this is what is truly in force after rounding.
func (r *Runtime) EffectiveSpec(id string) (types.Spec, error) {
	c, ok := r.ctrs[id]
	if !ok {
		return types.Spec{}, fmt.Errorf("no such container %s", id)
	}
	l, err := r.k.Read(c.CgroupPath)
	if err != nil {
		return types.Spec{}, err
	}
	return types.Spec{
		Request: types.Resources{
			CPUMilli: kernel.WeightToEffectiveRequest(l.CPUWeight),
			MemBytes: l.MemHigh,
		},
		Limit: types.Resources{
			CPUMilli: kernel.QuotaToEffectiveLimit(l.CPUQuota),
			MemBytes: l.MemMax,
		},
	}, nil
}
