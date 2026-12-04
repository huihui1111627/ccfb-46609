package node

import (
	"fmt"
	"sort"
	"sync"
	"time"
)

// RuntimeContainer 是模拟容器运行时里的一个容器。
type RuntimeContainer struct {
	ID    string `json:"id"`
	Name  string `json:"name"`
	PodID string `json:"podId"`
	Path  string `json:"path"` // 容器自己的 cgroup 路径(下层)
}

// Runtime 是模拟的容器运行时:把资源调整请求翻译成内核 cgroup 写操作。
// 支持注入操作耗时和随机故障(用于自测)。
type Runtime struct {
	mu       sync.Mutex
	k        *Kernel
	ctrs     map[string]*RuntimeContainer
	pods     map[string]map[string]bool // podID -> containerID 集合
	Latency  time.Duration              // 单次操作的模拟耗时
	failHook func(op string) error      // 故障注入钩子(自测用)
}

func NewRuntime(k *Kernel) *Runtime {
	return &Runtime{
		k:    k,
		ctrs: map[string]*RuntimeContainer{},
		pods: map[string]map[string]bool{},
	}
}

// PodCgroupPath 是 pod(上层)cgroup 的路径。
func PodCgroupPath(podID string) string { return "/pod_" + podID }

func ctrCgroupPath(podID, id string) string { return PodCgroupPath(podID) + "/ctr_" + id }

// SetFailHook 设置故障注入钩子;每次更新类操作前调用,返回非 nil 则本次操作失败。
func (rt *Runtime) SetFailHook(h func(op string) error) {
	rt.mu.Lock()
	rt.failHook = h
	rt.mu.Unlock()
}

// gate 模拟操作耗时并触发故障注入。
func (rt *Runtime) gate(op string) error {
	if rt.Latency > 0 {
		time.Sleep(rt.Latency)
	}
	rt.mu.Lock()
	h := rt.failHook
	rt.mu.Unlock()
	if h != nil {
		return h(op)
	}
	return nil
}

// EnsurePod 确保 pod 的上层 cgroup 存在。
func (rt *Runtime) EnsurePod(podID string) error {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if _, ok := rt.pods[podID]; ok {
		return nil
	}
	if _, err := rt.k.Create("/", "pod_"+podID); err != nil {
		return err
	}
	rt.pods[podID] = map[string]bool{}
	return nil
}

// CreateContainer 创建容器 cgroup 并写入初始限制。调用前上层必须已抬高到位。
func (rt *Runtime) CreateContainer(podID, id, name string, kv KernelValues) error {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if _, ok := rt.pods[podID]; !ok {
		return fmt.Errorf("pod 不存在: %s", podID)
	}
	p, err := rt.k.Create(PodCgroupPath(podID), "ctr_"+id)
	if err != nil {
		return err
	}
	if err := rt.k.SetCPU(p, kv.Weight, kv.QuotaUs); err != nil {
		return err
	}
	if err := rt.k.SetMem(p, kv.MemMax); err != nil {
		return err
	}
	rt.ctrs[id] = &RuntimeContainer{ID: id, Name: name, PodID: podID, Path: p}
	rt.pods[podID][id] = true
	return nil
}

func (rt *Runtime) RemoveContainer(id string) error {
	rt.mu.Lock()
	c, ok := rt.ctrs[id]
	if ok {
		delete(rt.ctrs, id)
		delete(rt.pods[c.PodID], id)
	}
	rt.mu.Unlock()
	if !ok {
		return fmt.Errorf("容器不存在: %s", id)
	}
	return rt.k.Remove(c.Path)
}

func (rt *Runtime) RemovePodIfEmpty(podID string) {
	rt.mu.Lock()
	empty := len(rt.pods[podID]) == 0
	if empty {
		delete(rt.pods, podID)
	}
	rt.mu.Unlock()
	if empty {
		_ = rt.k.Remove(PodCgroupPath(podID))
	}
}

// SetContainerCPU 更新容器(下层)的 cpu.weight 与 cpu.max。
func (rt *Runtime) SetContainerCPU(id string, weight, quotaUs int64) error {
	rt.mu.Lock()
	c, ok := rt.ctrs[id]
	rt.mu.Unlock()
	if !ok {
		return fmt.Errorf("容器不存在: %s", id)
	}
	if err := rt.gate("设置容器CPU " + id); err != nil {
		return err
	}
	return rt.k.SetCPU(c.Path, weight, quotaUs)
}

// SetContainerMem 更新容器(下层)的 memory.max。
func (rt *Runtime) SetContainerMem(id string, memMax int64) error {
	rt.mu.Lock()
	c, ok := rt.ctrs[id]
	rt.mu.Unlock()
	if !ok {
		return fmt.Errorf("容器不存在: %s", id)
	}
	if err := rt.gate("设置容器内存 " + id); err != nil {
		return err
	}
	return rt.k.SetMem(c.Path, memMax)
}

// SetPodCPU 更新 pod(上层)的 cpu.max quota。
func (rt *Runtime) SetPodCPU(podID string, quotaUs int64) error {
	if err := rt.gate("设置上层CPU " + podID); err != nil {
		return err
	}
	p := PodCgroupPath(podID)
	w, _, _, err := rt.k.Get(p)
	if err != nil {
		return err
	}
	return rt.k.SetCPU(p, w, quotaUs)
}

// SetPodMem 更新 pod(上层)的 memory.max。
func (rt *Runtime) SetPodMem(podID string, memMax int64) error {
	if err := rt.gate("设置上层内存 " + podID); err != nil {
		return err
	}
	return rt.k.SetMem(PodCgroupPath(podID), memMax)
}

func (rt *Runtime) kvOfPath(p string) (KernelValues, error) {
	w, q, m, err := rt.k.Get(p)
	if err != nil {
		return KernelValues{}, err
	}
	return KernelValues{Weight: w, QuotaUs: q, MemMax: m}, nil
}

// GetContainer 读取容器当前实际生效的内核值。
func (rt *Runtime) GetContainer(id string) (KernelValues, error) {
	rt.mu.Lock()
	c, ok := rt.ctrs[id]
	rt.mu.Unlock()
	if !ok {
		return KernelValues{}, fmt.Errorf("容器不存在: %s", id)
	}
	return rt.kvOfPath(c.Path)
}

// GetPod 读取 pod 上层 cgroup 的当前值。
func (rt *Runtime) GetPod(podID string) (KernelValues, error) {
	return rt.kvOfPath(PodCgroupPath(podID))
}

// SumIfChild 计算 pod 内所有下层 cgroup 的限制之和(上层应收敛到这个值)。
// override 非空时,把 ctrID 这个下层按 override 的值计入(即使它还不存在)。
func (rt *Runtime) SumIfChild(podID, ctrID string, override *KernelValues) (quotaUs, memMax int64) {
	rt.mu.Lock()
	var ids []string
	for id := range rt.pods[podID] {
		if id != ctrID {
			ids = append(ids, id)
		}
	}
	rt.mu.Unlock()
	var q, m int64
	for _, id := range ids {
		kv, err := rt.GetContainer(id)
		if err != nil {
			continue
		}
		q = addInf(q, kv.QuotaUs)
		m = addInf(m, kv.MemMax)
	}
	if override != nil {
		q = addInf(q, override.QuotaUs)
		m = addInf(m, override.MemMax)
	}
	return q, m
}

// addInf 带"无限"语义的加法:任一侧为 -1(max)则结果为 -1。
func addInf(sum, v int64) int64 {
	if sum < 0 || v < 0 {
		return -1
	}
	return sum + v
}

// ListContainers 列出运行时里的全部容器(按 ID 排序)。
func (rt *Runtime) ListContainers() []RuntimeContainer {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	out := make([]RuntimeContainer, 0, len(rt.ctrs))
	for _, c := range rt.ctrs {
		out = append(out, *c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}
