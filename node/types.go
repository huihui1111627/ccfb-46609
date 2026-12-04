package node

import "fmt"

// Resources 描述一份资源规格:CPU 单位是 millicore(1000m = 1 核),内存单位是字节。
type Resources struct {
	CPUMilli int64 `json:"cpuMilli"`
	MemBytes int64 `json:"memBytes"`
}

func (r Resources) String() string {
	return fmt.Sprintf("CPU %dm / 内存 %dMi", r.CPUMilli, r.MemBytes>>20)
}

func (r Resources) Add(o Resources) Resources {
	return Resources{CPUMilli: r.CPUMilli + o.CPUMilli, MemBytes: r.MemBytes + o.MemBytes}
}

func (r Resources) Sub(o Resources) Resources {
	return Resources{CPUMilli: r.CPUMilli - o.CPUMilli, MemBytes: r.MemBytes - o.MemBytes}
}

// Leq 逐维度小于等于。
func (r Resources) Leq(o Resources) bool {
	return r.CPUMilli <= o.CPUMilli && r.MemBytes <= o.MemBytes
}

func (r Resources) IsZero() bool { return r.CPUMilli == 0 && r.MemBytes == 0 }

// MaxResources 逐维度取大。调度账本对"正在调整中"的容器按调大前后取大计数(需求5)。
func MaxResources(a, b Resources) Resources {
	if b.CPUMilli > a.CPUMilli {
		a.CPUMilli = b.CPUMilli
	}
	if b.MemBytes > a.MemBytes {
		a.MemBytes = b.MemBytes
	}
	return a
}

// SubPositive 逐维度 max(0, r-o),用于表示资源缺口。
func SubPositive(r, o Resources) Resources {
	d := r.Sub(o)
	if d.CPUMilli < 0 {
		d.CPUMilli = 0
	}
	if d.MemBytes < 0 {
		d.MemBytes = 0
	}
	return d
}

// QoS 等级:由申请值(request)与上限(limit)的关系决定(需求6)。
const (
	QoSGuaranteed = "Guaranteed" // CPU、内存都设置了且 request == limit
	QoSBurstable  = "Burstable"  // 设置了但request != limit
	QoSBestEffort = "BestEffort" // 什么都没设置
)

// QoSClass 根据 request/limit 关系推导服务质量等级。
func QoSClass(req, lim Resources) string {
	switch {
	case req.IsZero() && lim.IsZero():
		return QoSBestEffort
	case req.CPUMilli > 0 && req.MemBytes > 0 && req == lim:
		return QoSGuaranteed
	default:
		return QoSBurstable
	}
}

// KernelValues 是换算后真正写进(模拟)内核 cgroup 的值。
type KernelValues struct {
	Weight  int64 `json:"weight"`  // cpu.weight,调度权重
	QuotaUs int64 `json:"quotaUs"` // cpu.max 的 quota(µs),-1 表示 max(不限)
	MemMax  int64 `json:"memMax"`  // memory.max(字节),-1 表示 max(不限)
}
