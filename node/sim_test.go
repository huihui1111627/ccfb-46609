package node

import (
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestMorningPeakSimulation 用固定种子模拟早高峰前后大量的调大调小请求,
// 中途随机重启节点组件、随机让运行时调整失败,全程核对:
//  1. 调度账本(在途取大)任何时刻都不超过节点总量 —— 不超卖;
//  2. 账本里每个非在途容器的"实际生效规格"与运行时/内核里的真实值一致;
//  3. 内核 cgroup 任何时刻下层不超过上层。
//
// 结束后核对所有请求到达终态,并统计每个请求的等待与生效时间。
func TestMorningPeakSimulation(t *testing.T) {
	rng := rand.New(rand.NewSource(20241207))
	k := NewKernel()
	rt := NewRuntime(k)
	rt.Latency = 300 * time.Microsecond
	store := NewStore()
	locks := NewPodLockSet()

	const Mi = int64(1) << 20
	const Gi = int64(1) << 30
	capacity := Resources{CPUMilli: 16000, MemBytes: 32 * Gi}

	var agentPtr atomic.Pointer[Agent]
	agentPtr.Store(NewAgent(store, rt, capacity, locks))

	// ---- 不变量核对:账本不超卖、账本与运行时一致、内核层级约束 ----
	var vmu sync.Mutex
	violations := map[string]int{}
	violate := func(format string, args ...any) {
		msg := fmt.Sprintf(format, args...)
		vmu.Lock()
		violations[msg]++
		n := violations[msg]
		vmu.Unlock()
		if n <= 3 {
			t.Errorf("不变量被违反: %s", msg)
		}
	}
	check := func() {
		snap := agentPtr.Load().Snapshot()
		if !snap.Counted.Leq(snap.Capacity) {
			violate("超卖: 账本计数 %s 超过节点总量 %s", snap.Counted, snap.Capacity)
		}
		for _, cv := range snap.Containers {
			if cv.InFlight != "" {
				continue // 在途容器正在切换,由内核层级约束兜底
			}
			kv, err := rt.GetContainer(cv.ID)
			if err != nil {
				continue // 正在创建中
			}
			if kv != cv.Kernel {
				violate("账本与运行时实际生效值不一致: %s 账本=%+v 实际=%+v", cv.ID, cv.Kernel, kv)
			}
		}
		for _, s := range k.CheckInvariants() {
			violate("%s", s)
		}
	}
	agentPtr.Load().SetOnChange(check)

	stopMon := make(chan struct{})
	defer close(stopMon)
	go func() { // 每一刻都在核对
		for {
			select {
			case <-stopMon:
				return
			default:
				check()
				time.Sleep(time.Millisecond)
			}
		}
	}()

	// ---- 初始容器:雪场的各种服务 ----
	type ctrSpec struct {
		pod, name string
		req, lim  Resources
		allowMem  bool
	}
	var specs []ctrSpec
	for i := 0; i < 8; i++ { // Guaranteed:缆车调度、索道监控一类
		cpu := int64(250 + rng.Intn(500))
		mem := int64(256+rng.Intn(512)) * Mi
		specs = append(specs, ctrSpec{
			pod: fmt.Sprintf("pod-guaranteed-%d", i), name: fmt.Sprintf("关键服务-%d", i),
			req: Resources{cpu, mem}, lim: Resources{cpu, mem}, allowMem: rng.Intn(2) == 0,
		})
	}
	for i := 0; i < 12; i++ { // Burstable:闸机计票一类
		cpu := int64(200 + rng.Intn(400))
		mem := int64(128+rng.Intn(384)) * Mi
		specs = append(specs, ctrSpec{
			pod: fmt.Sprintf("pod-burstable-%d", i), name: fmt.Sprintf("闸机计票-%d", i),
			req: Resources{cpu, mem}, lim: Resources{cpu * 2, mem * 2}, allowMem: rng.Intn(2) == 0,
		})
	}
	for i := 0; i < 4; i++ { // BestEffort
		specs = append(specs, ctrSpec{
			pod: fmt.Sprintf("pod-be-%d", i), name: fmt.Sprintf("边缘任务-%d", i),
			req: Resources{}, lim: Resources{},
		})
	}
	sched := NewScheduler(agentPtr.Load())
	ids := map[string]ctrSpec{} // id -> 创建时规格
	var allIDs []string
	for _, s := range specs {
		id, err := sched.Schedule(s.pod, s.name, s.req, s.lim, s.allowMem)
		if err != nil {
			t.Fatalf("初始调度失败 %s: %v", s.name, err)
		}
		ids[id] = s
		allIDs = append(allIDs, id)
	}
	t.Logf("初始容器 %d 个,账本 %v", len(allIDs), agentPtr.Load().Snapshot().Counted)

	// ---- 请求生成器 ----
	var submitOK, submitErr atomic.Int64
	submit := func(id string, nr, nl Resources) {
		if _, err := agentPtr.Load().SubmitResize(id, nr, nl); err != nil {
			submitErr.Add(1)
		} else {
			submitOK.Add(1)
		}
	}
	curView := func(id string) *ContainerView {
		snap := agentPtr.Load().Snapshot()
		for i := range snap.Containers {
			if snap.Containers[i].ID == id {
				return &snap.Containers[i]
			}
		}
		return nil
	}
	scaleRes := func(r Resources, f float64) Resources {
		out := Resources{int64(float64(r.CPUMilli) * f), int64(float64(r.MemBytes) * f)}
		if out.CPUMilli > 0 && out.CPUMilli < 50 {
			out.CPUMilli = 50
		}
		if out.MemBytes > 0 && out.MemBytes < 32*Mi {
			out.MemBytes = 32 * Mi
		}
		return out
	}
	// 生成一个保持 QoS 等级不变的调整;不允许原地调内存的容器只调 CPU(需求1)
	genQoSPreserving := func(cv *ContainerView, up bool) (Resources, Resources) {
		f := 0.5 + rng.Float64()*0.4 // 调小
		if up {
			f = 1.3 + rng.Float64()*1.2 // 调大
		}
		nr := scaleRes(cv.Request, f)
		nl := scaleRes(cv.Limit, f)
		if !cv.AllowInPlaceMem {
			nr.MemBytes = cv.Request.MemBytes
			nl.MemBytes = cv.Limit.MemBytes
		}
		switch cv.QoS {
		case QoSGuaranteed:
			nl = nr
		case QoSBurstable:
			if !nr.Leq(nl) {
				nl = nr
				nl.CPUMilli += 100 // 保持 request < limit
			}
			if nr == nl {
				nl.CPUMilli += 100
			}
		}
		return nr, nl
	}

	// ---- 混沌:随机重启节点组件、随机注入运行时故障 ----
	stopChaos := make(chan struct{})
	var chaosWg sync.WaitGroup
	chaosWg.Add(1)
	go func() {
		defer chaosWg.Done()
		crng := rand.New(rand.NewSource(99))
		flaky := false
		for {
			select {
			case <-stopChaos:
				rt.SetFailHook(nil)
				return
			default:
			}
			switch crng.Intn(10) {
			case 0, 1: // 重启节点组件
				old := agentPtr.Load()
				old.Stop()
				na := NewAgent(store, rt, capacity, locks)
				na.SetOnChange(check)
				agentPtr.Store(na)
			case 2, 3, 4: // 切换运行时故障注入
				flaky = !flaky
				if flaky {
					frng := rand.New(rand.NewSource(crng.Int63()))
					var fmu sync.Mutex
					rt.SetFailHook(func(op string) error {
						fmu.Lock()
						roll := frng.Float64()
						fmu.Unlock()
						if roll < 0.3 {
							return fmt.Errorf("模拟运行时故障: %s", op)
						}
						return nil
					})
				} else {
					rt.SetFailHook(nil)
				}
			}
			time.Sleep(time.Duration(50+crng.Intn(120)) * time.Millisecond)
		}
	}()

	// ---- 早高峰流量:开门前调大,高峰后调小 ----
	// 阶段1:开门,大量调大(故意超过节点总量,制造 Deferred)
	for i := 0; i < 70; i++ {
		id := allIDs[rng.Intn(len(allIDs))]
		if cv := curView(id); cv != nil && cv.QoS != QoSBestEffort {
			nr, nl := genQoSPreserving(cv, true)
			submit(id, nr, nl)
		}
		time.Sleep(time.Duration(3+rng.Intn(12)) * time.Millisecond)
	}
	// 阶段2:高峰中,混合调整 + 策略拒绝用例 + 不可能满足用例
	for i := 0; i < 50; i++ {
		id := allIDs[rng.Intn(len(allIDs))]
		cv := curView(id)
		if cv == nil {
			continue
		}
		switch i % 10 {
		case 3: // 会改变 QoS 的请求 → 应被拒绝
			nr := cv.Request
			nl := cv.Limit
			nl.CPUMilli += 500
			if cv.QoS == QoSGuaranteed { // Guaranteed 只改 limit → Burstable
				submit(id, nr, nl)
			} else { // Burstable 改成 request==limit → Guaranteed
				submit(id, Resources{1000, 1024 * Mi}, Resources{1000, 1024 * Mi})
			}
		case 6: // 超过节点总量 → 不可能满足
			submit(id, Resources{capacity.CPUMilli + 4000, cv.Request.MemBytes},
				Resources{capacity.CPUMilli + 8000, cv.Limit.MemBytes})
		case 8: // 不允许原地调内存的容器调内存 → 应被拒绝
			if !cv.AllowInPlaceMem && cv.QoS != QoSBestEffort {
				nr := cv.Request
				nr.MemBytes += 256 * Mi
				nl := cv.Limit
				nl.MemBytes += 256 * Mi
				submit(id, nr, nl)
			}
		default:
			if cv.QoS != QoSBestEffort {
				nr, nl := genQoSPreserving(cv, rng.Intn(2) == 0)
				submit(id, nr, nl)
			}
		}
		time.Sleep(time.Duration(3+rng.Intn(10)) * time.Millisecond)
	}
	// 阶段3:高峰过后,大量调小 + 容器扩缩容(调度器视角)
	for i := 0; i < 60; i++ {
		id := allIDs[rng.Intn(len(allIDs))]
		if cv := curView(id); cv != nil && cv.QoS != QoSBestEffort {
			nr, nl := genQoSPreserving(cv, false)
			submit(id, nr, nl)
		}
		time.Sleep(time.Duration(3+rng.Intn(10)) * time.Millisecond)
	}
	// 驱逐 2 个容器释放资源,再调度 2 个新的(验证需求5:在途未释放的不分给新容器)
	removed := 0
	for _, id := range allIDs {
		if removed >= 2 {
			break
		}
		if cv := curView(id); cv != nil && cv.QoS == QoSBurstable && cv.InFlight == "" {
			if err := agentPtr.Load().RemoveContainer(id); err == nil {
				removed++
			}
		}
	}
	for i := 0; i < 2; i++ {
		_, _ = NewScheduler(agentPtr.Load()).Schedule(
			fmt.Sprintf("pod-new-%d", i), fmt.Sprintf("新上线服务-%d", i),
			Resources{300, 256 * Mi}, Resources{600, 512 * Mi}, true)
	}

	// ---- 收尾:停掉混沌,加大节点容量让暂缓的请求全部放行 ----
	close(stopChaos)
	chaosWg.Wait()
	time.Sleep(50 * time.Millisecond)
	if err := agentPtr.Load().SetCapacity(Resources{CPUMilli: 64000, MemBytes: 128 * Gi}); err != nil {
		t.Fatalf("扩容失败: %v", err)
	}

	// 等所有请求到达终态
	deadline := time.Now().Add(60 * time.Second)
	for {
		snap := agentPtr.Load().Snapshot()
		nonTerminal := 0
		for _, r := range snap.Requests {
			if !Terminal(r.Status) {
				nonTerminal++
			}
		}
		if nonTerminal == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("还有 %d 个请求未到达终态", nonTerminal)
		}
		time.Sleep(50 * time.Millisecond)
	}

	// ---- 最终核对 ----
	// 再重启一次节点组件,验证干净状态下的恢复
	old := agentPtr.Load()
	old.Stop()
	final := NewAgent(store, rt, Resources{CPUMilli: 64000, MemBytes: 128 * Gi}, locks)
	agentPtr.Store(final)
	check()

	snap := final.Snapshot()
	if !snap.Counted.Leq(snap.Capacity) {
		t.Errorf("终态超卖: %s > %s", snap.Counted, snap.Capacity)
	}
	for _, cv := range snap.Containers {
		kv, err := rt.GetContainer(cv.ID)
		if err != nil {
			t.Errorf("容器 %s 在运行时里不存在", cv.ID)
			continue
		}
		if kv != cv.Kernel {
			t.Errorf("终态账本与运行时不一致: %s 账本=%+v 实际=%+v", cv.ID, cv.Kernel, kv)
		}
	}
	if bad := k.CheckInvariants(); len(bad) > 0 {
		t.Errorf("终态内核层级违规: %v", bad)
	}

	// 覆盖性断言:各类结果都要真实发生过
	counts := map[string]int{}
	everDeferredApplied := 0
	var waits, totals []int64
	for _, r := range snap.Requests {
		counts[r.Status]++
		if r.Status == StatusApplied && r.EverDeferred {
			everDeferredApplied++
		}
		if r.Status == StatusApplied {
			waits = append(waits, r.WaitMs)
			totals = append(totals, r.TotalMs)
		}
	}
	t.Logf("请求总数=%d 分布=%v", snap.Stats.Total, counts)
	t.Logf("提交成功=%d 提交失败(组件重启瞬间)=%d", submitOK.Load(), submitErr.Load())
	if counts[StatusApplied] == 0 {
		t.Error("没有任何调整生效")
	}
	if counts[StatusFailed] == 0 {
		t.Error("没有任何运行时失败(故障注入或重启中断未覆盖)")
	}
	if counts[StatusRejected] == 0 {
		t.Error("没有任何策略拒绝(QoS/内存策略用例未覆盖)")
	}
	if counts[StatusImpossible] == 0 {
		t.Error("没有任何不可能满足的请求")
	}
	if everDeferredApplied == 0 {
		t.Error("没有暂缓后重新放行的请求(自动重新判断未覆盖)")
	}

	// 等待与生效时间统计(需求7)
	if len(waits) > 0 {
		sort.Slice(waits, func(i, j int) bool { return waits[i] < waits[j] })
		sort.Slice(totals, func(i, j int) bool { return totals[i] < totals[j] })
		p := func(s []int64, q float64) int64 { return s[int(float64(len(s)-1)*q)] }
		t.Logf("已生效请求 %d 个:等待 p50=%dms p95=%dms max=%dms;生效 p50=%dms p95=%dms max=%dms",
			len(waits), p(waits, 0.5), p(waits, 0.95), waits[len(waits)-1],
			p(totals, 0.5), p(totals, 0.95), totals[len(totals)-1])
	}

	vmu.Lock()
	defer vmu.Unlock()
	if len(violations) > 0 {
		t.Errorf("共记录到 %d 类不变量违反", len(violations))
	}
}
