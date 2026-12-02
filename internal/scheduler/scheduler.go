// Package scheduler answers capacity questions for the controller. In a
// real system this logic lives in a separate scheduler process; here it
// runs in the same process but behind its own interface, as the task asks.
package scheduler

import (
	"fmt"

	"skiagent/internal/node"
	"skiagent/internal/types"
)

// Verdict classifies an admission request against node capacity.
type Verdict int

const (
	VerdictAdmit Verdict = iota
	// VerdictTemporary: fits inside the node in principle, but free
	// capacity (including rule-5 in-flight reservations) is short now.
	VerdictTemporary
	// VerdictImpossible: even an idle node could not hold the target.
	VerdictImpossible
)

// Shortfall carries the exact missing amounts for the web UI.
type Shortfall struct {
	Verdict Verdict
	CPU     int64 // milli-cores short
	Mem     int64 // bytes short
	Reason  string
}

type Scheduler struct{}

func New() *Scheduler { return &Scheduler{} }

// Evaluate checks an admission request against node capacity.
//
// For the Impossible lane callers pass the target's *absolute* effective
// limit; for the Temporary lane they pass the additional *growth* need
// (max(old,new)-old), which is what the free-capacity comparison below
// consumes. The same two-branch verdict serves both call shapes.
func (s *Scheduler) Evaluate(l node.Ledger, need types.Resources) Shortfall {
	cpuOverTotal := need.CPUMilli > l.Capacity.CPUMilli
	memOverTotal := need.MemBytes > l.Capacity.MemBytes
	if cpuOverTotal || memOverTotal {
		sf := Shortfall{Verdict: VerdictImpossible}
		if cpuOverTotal {
			sf.CPU = need.CPUMilli - l.Capacity.CPUMilli
		}
		if memOverTotal {
			sf.Mem = need.MemBytes - l.Capacity.MemBytes
		}
		sf.Reason = fmt.Sprintf("目标规格超过节点总量(CPU差%dm, 内存差%s)",
			sf.CPU, types.FormatMiB(sf.Mem))
		return sf
	}
	free := l.Free()
	if need.CPUMilli <= free.CPUMilli && need.MemBytes <= free.MemBytes {
		return Shortfall{Verdict: VerdictAdmit}
	}
	sf := Shortfall{Verdict: VerdictTemporary}
	if need.CPUMilli > free.CPUMilli {
		sf.CPU = need.CPUMilli - free.CPUMilli
	}
	if need.MemBytes > free.MemBytes {
		sf.Mem = need.MemBytes - free.MemBytes
	}
	sf.Reason = fmt.Sprintf("节点剩余资源暂时不足(CPU差%dm, 内存差%s), 资源释放后自动重试",
		sf.CPU, types.FormatMiB(sf.Mem))
	return sf
}
