package node

import (
	"fmt"
	"sort"
	"sync"
)

// Cgroup 模拟内核 cgroup v2 的一个目录节点。
type Cgroup struct {
	Name     string
	Path     string
	Parent   *Cgroup
	Weight   int64 // cpu.weight
	QuotaUs  int64 // cpu.max 的 quota,-1 = max
	PeriodUs int64 // cpu.max 的 period
	MemMax   int64 // memory.max,-1 = max
	Children map[string]*Cgroup
}

// Kernel 是模拟内核,维护 cgroup 层级并强制执行层级约束:
// 任何时刻下层的 quota / memory.max 都不得超过上层(需求4的底线由内核兜底)。
type Kernel struct {
	mu     sync.Mutex
	Root   *Cgroup
	byPath map[string]*Cgroup
	Ops    int64 // 写操作计数,用于观察
}

func NewKernel() *Kernel {
	root := &Cgroup{Name: "root", Path: "/", Weight: 100, QuotaUs: -1, PeriodUs: CPUPeriodUs, MemMax: -1, Children: map[string]*Cgroup{}}
	return &Kernel{Root: root, byPath: map[string]*Cgroup{"/": root}}
}

// exceeds 判断下层值 a 是否超过上层值 b;-1 表示无限。
func exceeds(a, b int64) bool {
	if b < 0 {
		return false // 上层无限
	}
	if a < 0 {
		return true // 下层无限 > 有限上层
	}
	return a > b
}

// greaterInf 判断 a 是否大于 b;-1 表示无限。
func greaterInf(a, b int64) bool {
	if a == b {
		return false
	}
	if a < 0 {
		return true
	}
	if b < 0 {
		return false
	}
	return a > b
}

func (k *Kernel) Create(parentPath, name string) (string, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	p, ok := k.byPath[parentPath]
	if !ok {
		return "", fmt.Errorf("父 cgroup 不存在: %s", parentPath)
	}
	path := parentPath + name
	if parentPath != "/" {
		path = parentPath + "/" + name
	} else {
		path = "/" + name
	}
	if _, exists := k.byPath[path]; exists {
		return "", fmt.Errorf("cgroup 已存在: %s", path)
	}
	c := &Cgroup{Name: name, Path: path, Parent: p, Weight: 100, QuotaUs: -1, PeriodUs: CPUPeriodUs, MemMax: -1, Children: map[string]*Cgroup{}}
	p.Children[name] = c
	k.byPath[path] = c
	return path, nil
}

func (k *Kernel) Remove(path string) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	c, ok := k.byPath[path]
	if !ok {
		return fmt.Errorf("cgroup 不存在: %s", path)
	}
	if len(c.Children) > 0 {
		return fmt.Errorf("cgroup 非空: %s", path)
	}
	delete(c.Parent.Children, c.Name)
	delete(k.byPath, path)
	return nil
}

// SetCPU 设置 cpu.weight 与 cpu.max 的 quota。
// 约束:下层 quota 不得超过上层;调低上层时也不得低于任何一个下层。
func (k *Kernel) SetCPU(path string, weight, quotaUs int64) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	c, ok := k.byPath[path]
	if !ok {
		return fmt.Errorf("cgroup 不存在: %s", path)
	}
	if p := c.Parent; p != nil {
		if exceeds(quotaUs, p.QuotaUs) {
			return fmt.Errorf("违反 cgroup 层级约束: %s quota(%d) 超过上层 %s(%d)", path, quotaUs, p.Path, p.QuotaUs)
		}
	}
	for _, ch := range c.Children {
		if exceeds(ch.QuotaUs, quotaUs) {
			return fmt.Errorf("违反 cgroup 层级约束: 下层 %s quota(%d) 将超过 %s 新值(%d)", ch.Path, ch.QuotaUs, path, quotaUs)
		}
	}
	c.Weight = weight
	c.QuotaUs = quotaUs
	k.Ops++
	return nil
}

// SetMem 设置 memory.max,约束同 SetCPU。
func (k *Kernel) SetMem(path string, memMax int64) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	c, ok := k.byPath[path]
	if !ok {
		return fmt.Errorf("cgroup 不存在: %s", path)
	}
	if p := c.Parent; p != nil {
		if exceeds(memMax, p.MemMax) {
			return fmt.Errorf("违反 cgroup 层级约束: %s memory.max(%d) 超过上层 %s(%d)", path, memMax, p.Path, p.MemMax)
		}
	}
	for _, ch := range c.Children {
		if exceeds(ch.MemMax, memMax) {
			return fmt.Errorf("违反 cgroup 层级约束: 下层 %s memory.max(%d) 将超过 %s 新值(%d)", ch.Path, ch.MemMax, path, memMax)
		}
	}
	c.MemMax = memMax
	k.Ops++
	return nil
}

// Get 读取一个 cgroup 的当前值。
func (k *Kernel) Get(path string) (weight, quotaUs, memMax int64, err error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	c, ok := k.byPath[path]
	if !ok {
		return 0, 0, 0, fmt.Errorf("cgroup 不存在: %s", path)
	}
	return c.Weight, c.QuotaUs, c.MemMax, nil
}

// CheckInvariants 校验整棵 cgroup 树:任何下层不得超过上层。返回违规描述列表。
func (k *Kernel) CheckInvariants() []string {
	k.mu.Lock()
	defer k.mu.Unlock()
	var bad []string
	for _, c := range k.byPath {
		for _, ch := range c.Children {
			if exceeds(ch.QuotaUs, c.QuotaUs) {
				bad = append(bad, fmt.Sprintf("层级违规: %s quota(%d) 超过上层 %s(%d)", ch.Path, ch.QuotaUs, c.Path, c.QuotaUs))
			}
			if exceeds(ch.MemMax, c.MemMax) {
				bad = append(bad, fmt.Sprintf("层级违规: %s memory.max(%d) 超过上层 %s(%d)", ch.Path, ch.MemMax, c.Path, c.MemMax))
			}
		}
	}
	sort.Strings(bad)
	return bad
}
