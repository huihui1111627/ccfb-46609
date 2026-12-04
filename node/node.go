package node

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

// 调整请求的状态机:
//
//	提交 → Pending(排队,如同一容器上一个调整未完成)
//	     → Deferred(暂时不能满足:节点剩余不足,资源变化时自动重新判断)
//	     → Impossible(不可能满足:申请超过节点总量,不再自动重试)
//	     → Rejected(违反策略:会改变 QoS 等级 / 内存不允许原地调整 / 参数非法)
//	     → Applying(已准入,正在写入内核 cgroup)→ Applied(已生效)
//	                                          └→ Failed(运行时错误,已回滚;或节点组件重启中断)
const (
	StatusPending    = "Pending"
	StatusDeferred   = "Deferred"
	StatusImpossible = "Impossible"
	StatusRejected   = "Rejected"
	StatusApplying   = "Applying"
	StatusApplied    = "Applied"
	StatusFailed     = "Failed"
)

// Terminal 判断请求是否已到终态。
func Terminal(status string) bool {
	switch status {
	case StatusApplied, StatusFailed, StatusRejected, StatusImpossible:
		return true
	}
	return false
}

var errAgentStopped = errors.New("节点组件已停止")

// Step 是请求处理经过中的一个脚印(需求:网页能看到每次调整从提出到生效的经过)。
type Step struct {
	At     time.Time `json:"at"`
	Op     string    `json:"op"`
	Detail string    `json:"detail"`
	Err    string    `json:"err,omitempty"`
}

// ResizeRequest 是一次容器规格调整请求。
type ResizeRequest struct {
	ID            string    `json:"id"`
	ContainerID   string    `json:"containerId"`
	ContainerName string    `json:"containerName"`
	OldRequest    Resources `json:"oldRequest"`
	OldLimit      Resources `json:"oldLimit"`
	NewRequest    Resources `json:"newRequest"`
	NewLimit      Resources `json:"newLimit"`
	Status        string    `json:"status"`
	Reason        string    `json:"reason,omitempty"`
	Deficit       Resources `json:"deficit"`      // Deferred 时的缺口(需求2)
	EverDeferred  bool      `json:"everDeferred"` // 是否经历过"暂时不能满足"
	SubmittedAt   time.Time `json:"submittedAt"`
	AdmittedAt    time.Time `json:"admittedAt"`
	FinishedAt    time.Time `json:"finishedAt"`
	Steps         []Step    `json:"steps,omitempty"`
}

// ContainerState 是节点组件账本里一个容器的状态。
type ContainerState struct {
	ID              string
	Name            string
	PodID           string
	AllowInPlaceMem bool   // 容器声明:是否允许不重启调整内存(需求1)
	QoS             string // 调整后不许改变(需求6)

	Request Resources // 账本里的申请值(已准入的目标值)
	Limit   Resources

	AppliedRequest Resources // 实际生效的申请值
	AppliedLimit   Resources // 实际生效的上限
	Kernel         KernelValues

	InFlight *ResizeRequest // 正在调整中的请求(未完成的)
}

// PodLockSet 串行化同一 pod 内上层 cgroup 的调整;跨节点组件重启共享。
type PodLockSet struct {
	mu sync.Mutex
	m  map[string]*sync.Mutex
}

func NewPodLockSet() *PodLockSet { return &PodLockSet{m: map[string]*sync.Mutex{}} }

func (s *PodLockSet) Get(pod string) *sync.Mutex {
	s.mu.Lock()
	defer s.mu.Unlock()
	l, ok := s.m[pod]
	if !ok {
		l = &sync.Mutex{}
		s.m[pod] = l
	}
	return l
}

// Agent 是节点上负责资源管理的组件:维护资源账本、准入调整请求、
// 按"先上后下/先下后上"的顺序把变更下发到容器运行时。
type Agent struct {
	mu         sync.Mutex
	store      *Store
	rt         *Runtime
	locks      *PodLockSet
	capacity   Resources
	containers map[string]*ContainerState
	requests   map[string]*ResizeRequest
	order      []string
	stopped    bool
	onChange   func()
	wg         sync.WaitGroup
	now        func() time.Time
}

// NewAgent 创建节点组件;若 store 里有上次运行的状态,则执行重启恢复。
func NewAgent(store *Store, rt *Runtime, capacity Resources, locks *PodLockSet) *Agent {
	a := &Agent{
		store:      store,
		rt:         rt,
		locks:      locks,
		capacity:   capacity,
		containers: map[string]*ContainerState{},
		requests:   map[string]*ResizeRequest{},
		now:        time.Now,
	}
	a.recover()
	return a
}

// Stop 停止组件(模拟节点组件重启);等待进行中的调整在安全点停下。
func (a *Agent) Stop() {
	a.mu.Lock()
	a.stopped = true
	a.mu.Unlock()
	a.wg.Wait()
}

func (a *Agent) SetOnChange(f func()) {
	a.mu.Lock()
	a.onChange = f
	a.mu.Unlock()
}

func (a *Agent) notify() {
	a.mu.Lock()
	f := a.onChange
	a.mu.Unlock()
	if f != nil {
		f()
	}
}

func (a *Agent) isStopped() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.stopped
}

func recordOf(cs *ContainerState) ContainerRecord {
	return ContainerRecord{
		ID: cs.ID, Name: cs.Name, PodID: cs.PodID,
		AllowInPlaceMem: cs.AllowInPlaceMem,
		Request:         cs.Request, Limit: cs.Limit, QoS: cs.QoS,
	}
}

func (a *Agent) appendStep(reqID, op, detail string, err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.stopped {
		return
	}
	req := a.requests[reqID]
	if req == nil {
		return
	}
	s := Step{At: a.now(), Op: op, Detail: detail}
	if err != nil {
		s.Err = err.Error()
	}
	req.Steps = append(req.Steps, s)
	a.store.SaveRequest(*req)
}

// countedOfLocked 返回容器在调度账本里的计数:正在调整中的按调大前后取大(需求5),
// 还没真正释放的资源不允许分给新容器。
func (a *Agent) countedOfLocked(cs *ContainerState) Resources {
	if cs.InFlight != nil {
		return MaxResources(cs.InFlight.OldRequest, cs.InFlight.NewRequest)
	}
	return cs.Request
}

func (a *Agent) countedLocked() Resources {
	sum := Resources{}
	for _, cs := range a.containers {
		sum = sum.Add(a.countedOfLocked(cs))
	}
	return sum
}

// ---------------- 准入 ----------------

// SubmitResize 提交一次规格调整请求。
func (a *Agent) SubmitResize(containerID string, newReq, newLim Resources) (string, error) {
	if newReq.CPUMilli < 0 || newReq.MemBytes < 0 || newLim.CPUMilli < 0 || newLim.MemBytes < 0 {
		return "", fmt.Errorf("规格不能为负")
	}
	a.mu.Lock()
	if a.stopped {
		a.mu.Unlock()
		return "", errAgentStopped
	}
	cs := a.containers[containerID]
	if cs == nil {
		a.mu.Unlock()
		return "", fmt.Errorf("容器不存在: %s", containerID)
	}
	req := &ResizeRequest{
		ID:            a.store.NextRequestID(),
		ContainerID:   containerID,
		ContainerName: cs.Name,
		OldRequest:    cs.Request,
		OldLimit:      cs.Limit,
		NewRequest:    newReq,
		NewLimit:      newLim,
		Status:        StatusPending,
		SubmittedAt:   a.now(),
	}
	req.Steps = append(req.Steps, Step{
		At: req.SubmittedAt, Op: "提交",
		Detail: fmt.Sprintf("申请 %s → %s;上限 %s → %s", cs.Request, newReq, cs.Limit, newLim),
	})
	a.requests[req.ID] = req
	a.order = append(a.order, req.ID)
	a.store.SaveRequest(*req)
	a.evaluateLocked()
	a.mu.Unlock()
	a.notify()
	return req.ID, nil
}

// evaluateLocked 遍历排队/暂缓队列,在节点资源允许的范围内尽量多满足(需求7):
// 按提交顺序扫描,放得下的立即准入,放不下的标 Deferred 跳过(不阻塞后面的小请求)。
func (a *Agent) evaluateLocked() {
	if a.stopped {
		return
	}
	for _, id := range a.order {
		req := a.requests[id]
		if req.Status != StatusPending && req.Status != StatusDeferred {
			continue
		}
		a.tryAdmitLocked(req)
	}
}

func (a *Agent) tryAdmitLocked(req *ResizeRequest) {
	cs := a.containers[req.ContainerID]
	if cs == nil {
		req.Status = StatusFailed
		req.Reason = "容器已不存在"
		req.FinishedAt = a.now()
		a.store.SaveRequest(*req)
		return
	}
	if cs.InFlight != nil {
		req.Status = StatusPending
		req.Reason = "等待该容器上一次调整完成"
		return
	}
	finish := func(status, reason string) {
		req.Status = status
		req.Reason = reason
		req.FinishedAt = a.now()
		req.Steps = append(req.Steps, Step{At: req.FinishedAt, Op: status, Detail: reason})
		a.store.SaveRequest(*req)
	}
	// 参数与策略校验
	if req.NewRequest == cs.Request && req.NewLimit == cs.Limit {
		finish(StatusRejected, "规格未变化")
		return
	}
	if !req.NewRequest.Leq(req.NewLimit) {
		finish(StatusRejected, "申请值不能大于上限")
		return
	}
	// 需求6:QoS 等级由申请和上限的关系决定,调整后不许改变
	if nq := QoSClass(req.NewRequest, req.NewLimit); nq != cs.QoS {
		finish(StatusRejected, fmt.Sprintf("会改变 QoS 等级(%s → %s),按策略拒绝", cs.QoS, nq))
		return
	}
	// 需求1:CPU 总是原地调整;内存按容器声明决定是否允许不重启调整
	memChanged := req.NewRequest.MemBytes != cs.Request.MemBytes || req.NewLimit.MemBytes != cs.Limit.MemBytes
	if memChanged && !cs.AllowInPlaceMem {
		finish(StatusRejected, "该容器声明不允许不重启调整内存(需要重启),已拒绝")
		return
	}
	// 需求2:超过节点总量 → 不可能满足
	if req.NewRequest.CPUMilli > a.capacity.CPUMilli || req.NewRequest.MemBytes > a.capacity.MemBytes {
		req.Deficit = SubPositive(req.NewRequest, a.capacity)
		finish(StatusImpossible, fmt.Sprintf("申请超过节点总量(总量 %s),不可能满足", a.capacity))
		return
	}
	// 需求2:剩余不够 → 暂时不能满足,写明差多少,资源变化时自动重新判断
	counted := a.countedLocked()
	newTotal := counted.Sub(a.countedOfLocked(cs)).Add(MaxResources(cs.Request, req.NewRequest))
	if !newTotal.Leq(a.capacity) {
		deficit := SubPositive(newTotal, a.capacity)
		if req.Status != StatusDeferred || req.Deficit != deficit {
			req.Steps = append(req.Steps, Step{
				At: a.now(), Op: "暂缓",
				Detail: fmt.Sprintf("暂时不能满足:节点剩余不足,还差 %s", deficit),
			})
		}
		req.Status = StatusDeferred
		req.EverDeferred = true
		req.Deficit = deficit
		req.Reason = fmt.Sprintf("暂时不能满足:节点剩余不足,还差 %s", deficit)
		a.store.SaveRequest(*req)
		return
	}
	// 准入:账本立即按调大前后取大预留,然后异步下发到运行时
	req.Status = StatusApplying
	req.AdmittedAt = a.now()
	req.OldRequest = cs.Request
	req.OldLimit = cs.Limit
	req.Deficit = Resources{}
	req.Steps = append(req.Steps, Step{
		At: req.AdmittedAt, Op: "准入",
		Detail: "账本按调大前后取大预留资源,开始下发到容器运行时",
	})
	cs.InFlight = req
	cs.Request = req.NewRequest
	cs.Limit = req.NewLimit
	a.store.SaveRequest(*req)
	a.store.SaveContainer(recordOf(cs))
	a.wg.Add(1)
	go a.apply(req.ID)
}

// ---------------- 下发到运行时 ----------------

// apply 执行一次已准入的调整。
func (a *Agent) apply(reqID string) {
	defer a.wg.Done()
	a.mu.Lock()
	if a.stopped {
		a.mu.Unlock()
		return
	}
	req := a.requests[reqID]
	cs := a.containers[req.ContainerID]
	from := cs.Kernel
	to := KernelValues{
		Weight:  MilliToWeight(req.NewRequest.CPUMilli),
		QuotaUs: MilliToQuotaUs(req.NewLimit.CPUMilli),
		MemMax:  MemToMax(req.NewLimit.MemBytes),
	}
	podID, ctrID := cs.PodID, cs.ID
	a.mu.Unlock()

	pl := a.locks.Get(podID)
	pl.Lock()
	defer pl.Unlock()

	step := func(op, detail string, err error) { a.appendStep(reqID, op, detail, err) }
	err := a.transition(podID, ctrID, from, to, step)
	if errors.Is(err, errAgentStopped) {
		return // 组件停止,恢复流程会对账
	}
	if err != nil {
		// 运行时调整失败:回滚到调整前的内核状态(失败则重试几次)
		for i := 0; i < 10; i++ {
			cur, gerr := a.rt.GetContainer(ctrID)
			if gerr != nil || cur == from {
				break
			}
			rb := a.transition(podID, ctrID, cur, from, func(op, detail string, e error) {
				a.appendStep(reqID, "回滚·"+op, detail, e)
			})
			if errors.Is(rb, errAgentStopped) {
				return
			}
		}
		a.mu.Lock()
		if a.stopped {
			a.mu.Unlock()
			return
		}
		finalKV, _ := a.rt.GetContainer(ctrID)
		cs.Request, cs.Limit = req.OldRequest, req.OldLimit
		cs.Kernel = finalKV
		cs.AppliedRequest = Resources{CPUMilli: WeightToMilli(finalKV.Weight), MemBytes: cs.Request.MemBytes}
		cs.AppliedLimit = Resources{CPUMilli: QuotaUsToMilli(finalKV.QuotaUs), MemBytes: max64(finalKV.MemMax, 0)}
		cs.InFlight = nil
		req.Status = StatusFailed
		req.FinishedAt = a.now()
		req.Reason = "运行时调整失败,已回滚: " + err.Error()
		a.store.SaveRequest(*req)
		a.store.SaveContainer(recordOf(cs))
		a.evaluateLocked()
		a.mu.Unlock()
		a.notify()
		return
	}
	a.mu.Lock()
	if a.stopped {
		a.mu.Unlock()
		return
	}
	cs.Kernel = to
	cs.AppliedRequest = req.NewRequest
	cs.AppliedLimit = req.NewLimit
	cs.InFlight = nil
	req.Status = StatusApplied
	req.FinishedAt = a.now()
	req.Steps = append(req.Steps, Step{At: req.FinishedAt, Op: "生效", Detail: "容器与上层 cgroup 限制均已写入内核"})
	a.store.SaveRequest(*req)
	a.store.SaveContainer(recordOf(cs))
	a.evaluateLocked() // 释放出的资源可能让暂缓的请求放行
	a.mu.Unlock()
	a.notify()
}

// transition 把容器 cgroup 从 from 调整到 to。调用者必须持有 pod 锁。
//
// 需求4 的顺序规则:
//   - 调大的维度:先改上层(pod cgroup)再改下层(容器 cgroup);
//   - 调小的维度:先改下层再改上层;
//   - 任何时刻下层不得超过上层(由模拟内核强制检查兜底)。
//
// 上层(pod)的限制始终收敛到所有下层之和。
func (a *Agent) transition(podID, ctrID string, from, to KernelValues, step func(op, detail string, err error)) error {
	if a.isStopped() {
		return errAgentStopped
	}
	podKV, err := a.rt.GetPod(podID)
	if err != nil {
		return err
	}
	// 1) 需要调大的维度:先抬高上层
	needQ, needM := a.rt.SumIfChild(podID, ctrID, &to)
	if greaterInf(needQ, podKV.QuotaUs) {
		if a.isStopped() {
			return errAgentStopped
		}
		e := a.rt.SetPodCPU(podID, needQ)
		step("上调上层CPU配额", fmt.Sprintf("pod %s cpu.max quota: %s → %s", podID, fmtQuota(podKV.QuotaUs), fmtQuota(needQ)), e)
		if e != nil {
			return e
		}
	}
	if greaterInf(needM, podKV.MemMax) {
		if a.isStopped() {
			return errAgentStopped
		}
		e := a.rt.SetPodMem(podID, needM)
		step("上调上层内存上限", fmt.Sprintf("pod %s memory.max: %s → %s", podID, fmtMemMax(podKV.MemMax), fmtMemMax(needM)), e)
		if e != nil {
			return e
		}
	}
	// 2) 改下层(容器自己的 cgroup)
	if a.isStopped() {
		return errAgentStopped
	}
	e := a.rt.SetContainerCPU(ctrID, to.Weight, to.QuotaUs)
	step("调整容器CPU", fmt.Sprintf("cpu.weight: %d → %d,cpu.max quota: %s → %s", from.Weight, to.Weight, fmtQuota(from.QuotaUs), fmtQuota(to.QuotaUs)), e)
	if e != nil {
		return e
	}
	if a.isStopped() {
		return errAgentStopped
	}
	e = a.rt.SetContainerMem(ctrID, to.MemMax)
	step("调整容器内存", fmt.Sprintf("memory.max: %s → %s", fmtMemMax(from.MemMax), fmtMemMax(to.MemMax)), e)
	if e != nil {
		return e
	}
	// 3) 需要调小的维度:最后压低上层,收敛到所有下层之和
	podKV2, err := a.rt.GetPod(podID)
	if err != nil {
		return err
	}
	sumQ, sumM := a.rt.SumIfChild(podID, "", nil)
	if greaterInf(podKV2.QuotaUs, sumQ) {
		if a.isStopped() {
			return errAgentStopped
		}
		e := a.rt.SetPodCPU(podID, sumQ)
		step("下调上层CPU配额", fmt.Sprintf("pod %s cpu.max quota: %s → %s", podID, fmtQuota(podKV2.QuotaUs), fmtQuota(sumQ)), e)
		if e != nil {
			return e
		}
	}
	if greaterInf(podKV2.MemMax, sumM) {
		if a.isStopped() {
			return errAgentStopped
		}
		e := a.rt.SetPodMem(podID, sumM)
		step("下调上层内存上限", fmt.Sprintf("pod %s memory.max: %s → %s", podID, fmtMemMax(podKV2.MemMax), fmtMemMax(sumM)), e)
		if e != nil {
			return e
		}
	}
	return nil
}

// ---------------- 容器与节点管理(调度器入口) ----------------

// AddContainer 是调度器放置容器的入口。需求5:判断节点剩余资源时,
// 正在调整中的容器按调大前后取大计数,不能把还没真正释放的资源分给新容器。
func (a *Agent) AddContainer(podID, name string, req, lim Resources, allowMem bool) (string, error) {
	if !req.Leq(lim) {
		return "", fmt.Errorf("申请值不能大于上限")
	}
	qos := QoSClass(req, lim)
	kv := KernelValues{
		Weight:  MilliToWeight(req.CPUMilli),
		QuotaUs: MilliToQuotaUs(lim.CPUMilli),
		MemMax:  MemToMax(lim.MemBytes),
	}
	a.mu.Lock()
	if a.stopped {
		a.mu.Unlock()
		return "", errAgentStopped
	}
	counted := a.countedLocked()
	if !counted.Add(req).Leq(a.capacity) {
		remaining := a.capacity.Sub(counted)
		a.mu.Unlock()
		return "", fmt.Errorf("节点剩余不足(调度视角含在途调整取大):需要 %s,剩余 %s", req, remaining)
	}
	id := a.store.NextContainerID()
	cs := &ContainerState{
		ID: id, Name: name, PodID: podID, AllowInPlaceMem: allowMem, QoS: qos,
		Request: req, Limit: lim, AppliedRequest: req, AppliedLimit: lim, Kernel: kv,
	}
	a.containers[id] = cs
	a.store.SaveContainer(recordOf(cs))
	a.mu.Unlock()

	pl := a.locks.Get(podID)
	pl.Lock()
	err := a.rt.EnsurePod(podID)
	if err == nil {
		// 先把上层收敛到"现有下层之和 + 新下层",再创建下层。
		// 新建 pod 的上层初始是 max(不限),这里必须显式设置到位,
		// 保证任何时刻下层都不超过上层。
		needQ, needM := a.rt.SumIfChild(podID, id, &kv)
		podKV, _ := a.rt.GetPod(podID)
		if needQ != podKV.QuotaUs {
			err = a.rt.SetPodCPU(podID, needQ)
		}
		if err == nil && needM != podKV.MemMax {
			err = a.rt.SetPodMem(podID, needM)
		}
		if err == nil {
			err = a.rt.CreateContainer(podID, id, name, kv)
		}
	}
	pl.Unlock()
	if err != nil {
		a.mu.Lock()
		delete(a.containers, id)
		a.store.DeleteContainer(id)
		a.mu.Unlock()
		a.notify()
		return "", err
	}
	a.notify()
	return id, nil
}

// RemoveContainer 删除容器并释放账本资源;释放后自动重新判断暂缓的请求(需求2)。
func (a *Agent) RemoveContainer(id string) error {
	a.mu.Lock()
	cs, ok := a.containers[id]
	if !ok {
		a.mu.Unlock()
		return fmt.Errorf("容器不存在: %s", id)
	}
	if cs.InFlight != nil {
		a.mu.Unlock()
		return fmt.Errorf("容器 %s 正在调整中,不能删除", id)
	}
	delete(a.containers, id)
	a.store.DeleteContainer(id)
	a.evaluateLocked()
	a.mu.Unlock()

	pl := a.locks.Get(cs.PodID)
	pl.Lock()
	_ = a.rt.RemoveContainer(id)
	needQ, needM := a.rt.SumIfChild(cs.PodID, "", nil)
	if podKV, err := a.rt.GetPod(cs.PodID); err == nil {
		if greaterInf(podKV.QuotaUs, needQ) {
			_ = a.rt.SetPodCPU(cs.PodID, needQ)
		}
		if greaterInf(podKV.MemMax, needM) {
			_ = a.rt.SetPodMem(cs.PodID, needM)
		}
	}
	a.rt.RemovePodIfEmpty(cs.PodID)
	pl.Unlock()
	a.notify()
	return nil
}

// SetCapacity 修改节点总资源;不允许低于当前已分配(含在途取大)。
// 资源变化时自动重新判断暂缓的请求(需求2)。
func (a *Agent) SetCapacity(cap Resources) error {
	a.mu.Lock()
	counted := a.countedLocked()
	if !counted.Leq(cap) {
		a.mu.Unlock()
		return fmt.Errorf("新容量 %s 低于当前已分配(含在途取大)%s", cap, counted)
	}
	a.capacity = cap
	a.evaluateLocked()
	a.mu.Unlock()
	a.notify()
	return nil
}

// ---------------- 重启恢复 ----------------

// recover 从 Store 恢复期望状态,与运行时实际状态对账:
//   - 上次崩溃时正在 Applying 的请求标记为失败,并把只执行了一半的内核状态
//     按顺序规则回滚到调整前规格;
//   - 排队/暂缓的请求重新进入评估。
func (a *Agent) recover() {
	ctrRecs, reqRecs := a.store.Load()
	a.mu.Lock()
	interrupted := map[string]string{} // containerID -> requestID
	for i := range reqRecs {
		req := reqRecs[i]
		if req.Status == StatusApplying {
			req.Status = StatusFailed
			req.FinishedAt = a.now()
			req.Reason = "节点组件重启,调整中断,已回滚到调整前规格"
			req.Steps = append(req.Steps, Step{At: req.FinishedAt, Op: "中断", Detail: "节点组件重启"})
			interrupted[req.ContainerID] = req.ID
		}
		a.requests[req.ID] = &req
		a.order = append(a.order, req.ID)
		a.store.SaveRequest(req)
	}
	for _, rec := range ctrRecs {
		kv, err := a.rt.GetContainer(rec.ID)
		if err != nil {
			continue // 容器已不在运行时里
		}
		cs := &ContainerState{
			ID: rec.ID, Name: rec.Name, PodID: rec.PodID,
			AllowInPlaceMem: rec.AllowInPlaceMem, QoS: rec.QoS,
			Request: rec.Request, Limit: rec.Limit, Kernel: kv,
		}
		cs.AppliedLimit = Resources{CPUMilli: QuotaUsToMilli(kv.QuotaUs), MemBytes: max64(kv.MemMax, 0)}
		cs.AppliedRequest = Resources{CPUMilli: WeightToMilli(kv.Weight), MemBytes: rec.Request.MemBytes}
		if reqID, ok := interrupted[rec.ID]; ok {
			cs.InFlight = a.requests[reqID] // 恢复回滚期间按在途处理
		}
		a.containers[rec.ID] = cs
	}
	a.mu.Unlock()

	// 回滚被中断的调整(可能只执行了一半)
	for ctrID, reqID := range interrupted {
		a.mu.Lock()
		cs := a.containers[ctrID]
		req := a.requests[reqID]
		a.mu.Unlock()
		if cs == nil || req == nil {
			continue
		}
		target := KernelValues{
			Weight:  MilliToWeight(req.OldRequest.CPUMilli),
			QuotaUs: MilliToQuotaUs(req.OldLimit.CPUMilli),
			MemMax:  MemToMax(req.OldLimit.MemBytes),
		}
		pl := a.locks.Get(cs.PodID)
		pl.Lock()
		for i := 0; i < 20; i++ {
			cur, err := a.rt.GetContainer(ctrID)
			if err != nil || cur == target {
				break
			}
			_ = a.transition(cs.PodID, ctrID, cur, target, func(op, detail string, e error) {
				a.appendStep(reqID, "重启恢复·"+op, detail, e)
			})
		}
		a.mu.Lock()
		cs.Request, cs.Limit = req.OldRequest, req.OldLimit
		cs.Kernel = target
		cs.AppliedRequest, cs.AppliedLimit = req.OldRequest, req.OldLimit
		cs.InFlight = nil
		a.store.SaveContainer(recordOf(cs))
		a.mu.Unlock()
		pl.Unlock()
	}

	a.mu.Lock()
	a.evaluateLocked()
	a.mu.Unlock()
}

// ---------------- 快照(网页 / 自测核对) ----------------

// ContainerView 是网页上每个容器的一行。
type ContainerView struct {
	ID              string       `json:"id"`
	Name            string       `json:"name"`
	PodID           string       `json:"podId"`
	QoS             string       `json:"qos"`
	AllowInPlaceMem bool         `json:"allowInPlaceMem"`
	Request         Resources    `json:"request"`
	Limit           Resources    `json:"limit"`
	AppliedRequest  Resources    `json:"appliedRequest"`
	AppliedLimit    Resources    `json:"appliedLimit"`
	Kernel          KernelValues `json:"kernel"`
	EffectiveMilli  int64        `json:"effectiveMilli"` // 生效权重换算回的 millicore
	DiffMilli       int64        `json:"diffMilli"`      // 生效份额 - 申请值(需求3)
	InFlight        string       `json:"inFlight,omitempty"`
}

// RequestView 在请求记录上附带等待/生效耗时(需求7)。
type RequestView struct {
	ResizeRequest
	WaitMs  int64 `json:"waitMs"`  // 提交 → 准入(或终结)
	TotalMs int64 `json:"totalMs"` // 提交 → 终态(未终结则为至今已等待)
}

// Stats 是请求统计。
type Stats struct {
	Total     int            `json:"total"`
	ByStatus  map[string]int `json:"byStatus"`
	AvgWaitMs int64          `json:"avgWaitMs"`
	MaxWaitMs int64          `json:"maxWaitMs"`
}

// Snapshot 是节点某一时刻的完整视图。
type Snapshot struct {
	Capacity   Resources       `json:"capacity"`
	Counted    Resources       `json:"counted"`    // 调度视角已分配(在途取大)
	Remaining  Resources       `json:"remaining"`  // 调度视角剩余
	AppliedSum Resources       `json:"appliedSum"` // 实际生效的申请之和
	Containers []ContainerView `json:"containers"`
	Requests   []RequestView   `json:"requests"`
	Stats      Stats           `json:"stats"`
	Conversion string          `json:"conversion"`
}

func (a *Agent) Snapshot() Snapshot {
	a.mu.Lock()
	defer a.mu.Unlock()
	now := a.now()
	snap := Snapshot{
		Capacity:   a.capacity,
		Conversion: ConversionDoc,
		Stats:      Stats{ByStatus: map[string]int{}},
	}
	counted := Resources{}
	applied := Resources{}
	for _, cs := range a.containers {
		counted = counted.Add(a.countedOfLocked(cs))
		applied = applied.Add(cs.AppliedRequest)
		eff := WeightToMilli(cs.Kernel.Weight)
		cv := ContainerView{
			ID: cs.ID, Name: cs.Name, PodID: cs.PodID, QoS: cs.QoS,
			AllowInPlaceMem: cs.AllowInPlaceMem,
			Request:         cs.Request, Limit: cs.Limit,
			AppliedRequest: cs.AppliedRequest, AppliedLimit: cs.AppliedLimit,
			Kernel: cs.Kernel, EffectiveMilli: eff, DiffMilli: eff - cs.Request.CPUMilli,
		}
		if cs.InFlight != nil {
			cv.InFlight = cs.InFlight.ID
		}
		snap.Containers = append(snap.Containers, cv)
	}
	sort.Slice(snap.Containers, func(i, j int) bool { return snap.Containers[i].ID < snap.Containers[j].ID })
	snap.Counted = counted
	snap.Remaining = a.capacity.Sub(counted)
	snap.AppliedSum = applied

	var waitSum, waitMax int64
	var terminal int
	for _, id := range a.order {
		req := a.requests[id]
		rv := RequestView{ResizeRequest: *req}
		basis := req.AdmittedAt
		if basis.IsZero() {
			basis = req.FinishedAt
		}
		if basis.IsZero() {
			basis = now
		}
		rv.WaitMs = basis.Sub(req.SubmittedAt).Milliseconds()
		if req.FinishedAt.IsZero() {
			rv.TotalMs = now.Sub(req.SubmittedAt).Milliseconds()
		} else {
			rv.TotalMs = req.FinishedAt.Sub(req.SubmittedAt).Milliseconds()
		}
		snap.Requests = append(snap.Requests, rv)
		snap.Stats.ByStatus[req.Status]++
		if Terminal(req.Status) {
			terminal++
			waitSum += rv.WaitMs
			if rv.WaitMs > waitMax {
				waitMax = rv.WaitMs
			}
		}
	}
	snap.Stats.Total = len(a.order)
	if terminal > 0 {
		snap.Stats.AvgWaitMs = waitSum / int64(terminal)
	}
	snap.Stats.MaxWaitMs = waitMax
	return snap
}

// ---------------- 小工具 ----------------

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func fmtQuota(q int64) string {
	if q < 0 {
		return "max"
	}
	return fmt.Sprintf("%dµs", q)
}

func fmtMemMax(m int64) string {
	if m < 0 {
		return "max"
	}
	return fmt.Sprintf("%dMi", m>>20)
}
