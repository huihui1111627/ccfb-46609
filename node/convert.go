package node

// CPU 申请值/上限 换算成内核调度权重和周期配额的规则(需求3,cgroup v2 语义):
//
//	申请值 request(millicore)→ cpu.weight(调度权重):
//	  shares = ceil(milliCPU * 1024 / 1000),夹在 [2, 262144]
//	  weight = 1 + (shares-2) * 9999 / 262142   (整数除法,向下取整),夹在 [1, 10000]
//	  因为 1024/1000 的比例和两次整数取整,生效权重换算回 millicore 后
//	  可能略高于申请值,网页上会显示每个容器"实际生效份额 - 申请值"的差。
//
//	上限值 limit(millicore)→ cpu.max(周期配额):
//	  period 固定 100000µs;quota = milliLimit * 100 (µs),整数精确、无取整;
//	  milliLimit = 0 表示不设限,内核里写作 "max"(本组件用 -1 表示)。
//
//	内存:
//	  request 不进内核,只参与节点调度账本;
//	  limit 直接作为 memory.max 的字节数,无取整;0 表示不设限(-1)。
const (
	CPUPeriodUs = 100000 // cpu.max 的 period,固定 100ms
	MinShares   = 2
	MaxShares   = 262144
	MinWeight   = 1
	MaxWeight   = 10000
)

// MilliToShares 把 millicore 换算成 cgroup v1 风格的 shares,向上取整(宁可多给不可少给)。
func MilliToShares(m int64) int64 {
	if m <= 0 {
		return MinShares
	}
	s := (m*1024 + 999) / 1000
	if s < MinShares {
		s = MinShares
	}
	if s > MaxShares {
		s = MaxShares
	}
	return s
}

// SharesToWeight 把 shares 线性映射到 cpu.weight [1,10000],向下取整。
func SharesToWeight(s int64) int64 {
	if s <= MinShares {
		return MinWeight
	}
	w := 1 + (s-MinShares)*(MaxWeight-1)/(MaxShares-MinShares)
	if w < MinWeight {
		w = MinWeight
	}
	if w > MaxWeight {
		w = MaxWeight
	}
	return w
}

// MilliToWeight 是 request(millicore)→ cpu.weight 的完整换算。
func MilliToWeight(m int64) int64 { return SharesToWeight(MilliToShares(m)) }

// WeightToMilli 把 cpu.weight 近似换算回 millicore,用于展示"实际生效的份额"。
func WeightToMilli(w int64) int64 {
	if w <= MinWeight {
		return 0
	}
	s := MinShares + (w-MinWeight)*(MaxShares-MinShares)/(MaxWeight-1)
	return s * 1000 / 1024
}

// MilliToQuotaUs 把 limit(millicore)换算成 cpu.max 的 quota(µs),精确无取整。
// 返回 -1 表示 "max"(不限制)。
func MilliToQuotaUs(m int64) int64 {
	if m <= 0 {
		return -1
	}
	return m * (CPUPeriodUs / 1000)
}

// QuotaUsToMilli 是 MilliToQuotaUs 的逆换算;-1(max)映射回 0(无上限)。
func QuotaUsToMilli(q int64) int64 {
	if q < 0 {
		return 0
	}
	return q / (CPUPeriodUs / 1000)
}

// MemToMax 把内存 limit(字节)换算成 memory.max;0 表示不设限(-1)。
func MemToMax(b int64) int64 {
	if b <= 0 {
		return -1
	}
	return b
}

// ConversionDoc 是展示在网页上的换算规则说明。
const ConversionDoc = `CPU 申请(request)→ cpu.weight(调度权重):
  shares = ceil(milli × 1024 / 1000),夹在 [2, 262144]
  weight = 1 + (shares − 2) × 9999 / 262142,整数除法向下取整,夹在 [1, 10000]
CPU 上限(limit)→ cpu.max(周期配额):
  period 固定 100000µs,quota = milli × 100(µs),精确无取整;0 → max(不限)
内存:
  request 只进节点调度账本,不写内核;limit 直接写入 memory.max(字节,无取整);0 → max
说明:
  由于 shares 的 1024/1000 比例和两次整数取整,实际生效的权重换算回 millicore
  后可能与申请值有小幅偏差,容器表中的"生效≈ / 差值"两列展示的就是这个偏差。`
