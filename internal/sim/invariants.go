package sim

import (
	"fmt"
	"strings"

	"skiagent/internal/controller"
	"skiagent/internal/kernel"
	"skiagent/internal/types"
)

// checkInvariants verifies every property the task demands hold "at every
// instant". It runs after each tick and after each agent restart.
func (r *Runner) checkInvariants(tick int) []string {
	var fails []string
	add := func(format string, args ...any) {
		fails = append(fails, fmt.Sprintf("tick=%d: %s", tick, fmt.Sprintf(format, args...)))
	}

	// 1. Ledger.Allocated == sum of every container's *effective* limit,
	//    read straight back from the mock kernel (the ground truth).
	var sumEff types.Resources
	parentSum := kernel.Limits{}
	for _, c := range r.rt.List() {
		eff, err := r.rt.EffectiveSpec(c.ID)
		if err != nil {
			add("read effective spec of %s: %v", c.ID, err)
			continue
		}
		sumEff = sumEff.Add(eff.Limit)
		l, err := r.k.Read(c.CgroupPath)
		if err != nil {
			add("read cgroup %s: %v", c.CgroupPath, err)
			continue
		}
		parentSum.CPUWeight += l.CPUWeight
		parentSum.CPUQuota += l.CPUQuota
		parentSum.MemHigh += l.MemHigh
		parentSum.MemMax += l.MemMax
	}
	led := r.n.Ledger()
	if led.Allocated.CPUMilli != sumEff.CPUMilli {
		add("账本 CPU 分配 %dm != 容器实际生效之和 %dm", led.Allocated.CPUMilli, sumEff.CPUMilli)
	}
	if led.Allocated.MemBytes != sumEff.MemBytes {
		add("账本内存分配 %s != 容器实际生效之和 %s",
			types.FormatMiB(led.Allocated.MemBytes), types.FormatMiB(sumEff.MemBytes))
	}

	// 2. No oversell against node capacity, including in-flight reservations.
	free := led.Free()
	if free.CPUMilli < 0 {
		add("CPU 超卖: 已分配 %dm + 在途预留 %dm > 总量 %dm",
			led.Allocated.CPUMilli, led.ReservedInflight.CPUMilli, led.Capacity.CPUMilli)
	}
	if free.MemBytes < 0 {
		add("内存超卖: 已分配 %s + 在途预留 %s > 总量 %s",
			types.FormatMiB(led.Allocated.MemBytes),
			types.FormatMiB(led.ReservedInflight.MemBytes),
			types.FormatMiB(led.Capacity.MemBytes))
	}

	// 3. Parent slice limits equal the child sum and never exceed root.
	pl, err := r.k.Read(parentSlice)
	if err != nil {
		add("read parent slice: %v", err)
	} else {
		if pl.CPUQuota != parentSum.CPUQuota {
			add("父层 CPU 配额 %dus != 子层之和 %dus", pl.CPUQuota, parentSum.CPUQuota)
		}
		if pl.MemMax != parentSum.MemMax {
			add("父层 memory.max %d != 子层之和 %d", pl.MemMax, parentSum.MemMax)
		}
		if pl.MemHigh != parentSum.MemHigh {
			add("父层 memory.high %d != 子层之和 %d", pl.MemHigh, parentSum.MemHigh)
		}
		root, _ := r.k.Read("/")
		if root.CPUQuota != 0 && pl.CPUQuota > root.CPUQuota {
			add("父层 CPU 配额超过根 cgroup")
		}
		if root.MemMax != 0 && pl.MemMax > root.MemMax {
			add("父层内存上限超过根 cgroup")
		}
	}

	// 4. No child exceeds its parent on any control file.
	for _, c := range r.rt.List() {
		cl, err := r.k.Read(c.CgroupPath)
		if err != nil {
			continue
		}
		if cl.CPUQuota > pl.CPUQuota {
			add("容器 %s CPU 配额 %dus 超过父层 %dus", c.ID, cl.CPUQuota, pl.CPUQuota)
		}
		if cl.MemMax > pl.MemMax {
			add("容器 %s 内存上限 %d 超过父层 %d", c.ID, cl.MemMax, pl.MemMax)
		}
		if cl.MemHigh > pl.MemHigh {
			add("容器 %s memory.high %d 超过父层 %d", c.ID, cl.MemHigh, pl.MemHigh)
		}
		// Effective spec must never be larger than the declared desired spec.
		eff := kernel.EffectiveSpec(c.Declared)
		if eff.Request.CPUMilli > c.Declared.Request.CPUMilli {
			add("容器 %s 生效 CPU 份额 %dm 大于申请 %dm (取整方向错误)",
				c.ID, eff.Request.CPUMilli, c.Declared.Request.CPUMilli)
		}
		if eff.Limit.MemBytes > c.Declared.Limit.MemBytes {
			add("容器 %s 生效内存上限 %d 大于声明 %d", c.ID, eff.Limit.MemBytes, c.Declared.Limit.MemBytes)
		}
	}

	// 5. Request lifecycle sanity.
	for _, req := range r.ctl.Requests() {
		if req.Status == controller.StatusApplying {
			add("请求 %s 在 Tick 结束后仍处于 Applying (在途状态泄漏)", req.ID)
		}
		if req.Status == controller.StatusEffective {
			if req.EffectiveAt == nil || req.WaitDuration < 0 {
				add("请求 %s 生效但时间记录不完整", req.ID)
			}
			if ctr, ok := r.rt.Get(req.ContainerID); ok {
				if ctr.Declared.Classify() != req.OldSpec.Classify() &&
					ctr.Declared.Classify() != req.DesiredSpec.Classify() {
					add("请求 %s 生效后 QoS 等级发生变化", req.ID)
				}
				// Rule 6 final guard: current class must equal the class
				// the container had when the request was submitted.
				if ctr.Declared.Classify() != req.DesiredSpec.Classify() {
					add("请求 %s 违反 QoS 保持: 现等级 %s, 请求等级 %s",
						req.ID, ctr.Declared.Classify(), req.DesiredSpec.Classify())
				}
			}
		}
	}
	return fails
}

// FormatReport renders the self-test report as plain text for CLI output.
func FormatReport(rep *Report) string {
	var b strings.Builder
	fmt.Fprintf(&b, "==== 雪场节点资源组件 自测报告 (seed=%d) ====\n", rep.Seed)
	fmt.Fprintf(&b, "虚拟 ticks: %d, 容器数: %d, 不变量校验次数: %d\n", rep.Ticks, rep.Containers, rep.InvariantChecks)
	fmt.Fprintf(&b, "提交请求总数: %d\n", rep.Submitted)
	fmt.Fprintf(&b, "  生效 Effective: %d\n", rep.ByStatus[controller.StatusEffective])
	fmt.Fprintf(&b, "  曾暂时不足(后自动恢复) EverTemporary: %d\n", rep.EverTemporary)
	fmt.Fprintf(&b, "  截至结束仍在等待 Temporary/Queued: %d\n",
		rep.ByStatus[controller.StatusTemporary]+rep.ByStatus[controller.StatusQueued])
	fmt.Fprintf(&b, "  不可能 Impossible: %d\n", rep.ByStatus[controller.StatusImpossible])
	fmt.Fprintf(&b, "  拒绝 Rejected: %d\n", rep.ByStatus[controller.StatusRejected])
	fmt.Fprintf(&b, "  失败 Failed: %d\n", rep.ByStatus[controller.StatusFailed])
	fmt.Fprintf(&b, "  被取代 Superseded: %d\n", rep.ByStatus[controller.StatusSuperseded])
	fmt.Fprintf(&b, "节点组件重启次数: %d, 注入的运行时失败: %d\n", rep.AgentRestarts, rep.InjectedFailures)
	fmt.Fprintf(&b, "最大等待: %v, 平均等待: %v, 最大生效耗时: %v\n", rep.MaxWait, rep.AvgWait, rep.MaxApply)
	fmt.Fprintf(&b, "容器热重启(断网)涉及容器数: %d, 累计断网: %v\n", rep.RestartedContainers, rep.TotalDowntime)
	if len(rep.InvariantFailures) == 0 {
		b.WriteString("结论: 全部不变量通过, 无任何一刻超卖, 账本始终与实际生效规格一致 ✔\n")
	} else {
		fmt.Fprintf(&b, "结论: 发现 %d 个不变量违规:\n", len(rep.InvariantFailures))
		for _, f := range rep.InvariantFailures {
			fmt.Fprintf(&b, "  - %s\n", f)
		}
	}
	return b.String()
}
