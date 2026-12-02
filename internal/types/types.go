// Package types contains the value objects shared by every layer of the
// node agent: resource specs, the two cgroup-derived resource views and the
// QoS classification.
package types

import "fmt"

// QoSClass mirrors the Kubernetes-style quality of service classification,
// which here is derived purely from the relation between request and limit.
type QoSClass string

const (
	QoSGuaranteed QoSClass = "Guaranteed" // request == limit on both dimensions
	QoSBurstable  QoSClass = "Burstable"  // at least one request/limit is set and not equal
	QoSBestEffort QoSClass = "BestEffort" // nothing declared
)

// Resources is an amount of schedulable capacity.
// CPU is expressed in milli-cores (1000 = one full processor).
// Mem is expressed in bytes.
type Resources struct {
	CPUMilli int64 `json:"cpuMilli"`
	MemBytes int64 `json:"memBytes"`
}

func (r Resources) Add(o Resources) Resources {
	return Resources{CPUMilli: r.CPUMilli + o.CPUMilli, MemBytes: r.MemBytes + o.MemBytes}
}

func (r Resources) Sub(o Resources) Resources {
	return Resources{CPUMilli: r.CPUMilli - o.CPUMilli, MemBytes: r.MemBytes - o.MemBytes}
}

func (r Resources) Max(o Resources) Resources {
	return Resources{CPUMilli: max(r.CPUMilli, o.CPUMilli), MemBytes: max(r.MemBytes, o.MemBytes)}
}

func (r Resources) AnyNegative() bool { return r.CPUMilli < 0 || r.MemBytes < 0 }

// Spec is a container's declared and capped resource shape.
type Spec struct {
	Request Resources `json:"request"`
	Limit   Resources `json:"limit"`
}

// Classify derives the QoS class from request/limit equality.
func (s Spec) Classify() QoSClass {
	noRequests := s.Request.CPUMilli == 0 && s.Request.MemBytes == 0
	noLimits := s.Limit.CPUMilli == 0 && s.Limit.MemBytes == 0
	if noRequests && noLimits {
		return QoSBestEffort
	}
	if s.Request.CPUMilli == s.Limit.CPUMilli && s.Request.MemBytes == s.Limit.MemBytes {
		return QoSGuaranteed
	}
	return QoSBurstable
}

// Validate checks structural sanity. Zero limit means "unbounded at the
// container layer" and is only legal for BestEffort-ish declarations; the
// agent itself always runs with explicit limits in this simulation.
func (s Spec) Validate() error {
	if s.Request.CPUMilli < 0 || s.Request.MemBytes < 0 ||
		s.Limit.CPUMilli < 0 || s.Limit.MemBytes < 0 {
		return fmt.Errorf("negative resource in spec")
	}
	if s.Limit.CPUMilli != 0 && s.Request.CPUMilli > s.Limit.CPUMilli {
		return fmt.Errorf("cpu request %dm exceeds cpu limit %dm", s.Request.CPUMilli, s.Limit.CPUMilli)
	}
	if s.Limit.MemBytes != 0 && s.Request.MemBytes > s.Limit.MemBytes {
		return fmt.Errorf("mem request %d exceeds mem limit %d", s.Request.MemBytes, s.Limit.MemBytes)
	}
	return nil
}

// SameClass reports whether the two specs produce the same QoS class.
// Rule 6: an adjustment that would move a container between classes is
// rejected up front.
func SameClass(a, b Spec) bool { return a.Classify() == b.Classify() }

// FormatMiB renders a byte count as MiB for the web UI and logs.
func FormatMiB(b int64) string {
	if b == 0 {
		return "0"
	}
	return fmt.Sprintf("%.1fMiB", float64(b)/(1024*1024))
}
