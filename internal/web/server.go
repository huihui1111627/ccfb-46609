// Package web serves the operator dashboard: node ledger, per-container
// declared/effective/in-flight specs, request lifecycle with timing, and
// the conversion-rule reference. It also hosts the interactive controls
// used to drive the live simulation.
package web

import (
	"embed"
	"encoding/json"
	"io/fs"
	"net/http"
	"sync/atomic"
	"time"

	"skiagent/internal/controller"
	"skiagent/internal/kernel"
	"skiagent/internal/node"
	"skiagent/internal/runtime"
	"skiagent/internal/types"
)

//go:embed static/*
var staticFS embed.FS

// Server is the HTTP layer. The simulation runner is injected so the same
// process serves both API and simulated node/scheduler.
type Server struct {
	ctl *controller.Controller
	n   *node.Node

	pauseFlag atomic.Bool
	sse       *broker
}

func NewServer(ctl *controller.Controller, n *node.Node) *Server {
	s := &Server{ctl: ctl, n: n, sse: newBroker()}
	return s
}

// ContainerView is one row of the container table.
type ContainerView struct {
	ID                 string                  `json:"id"`
	Name               string                  `json:"name"`
	Status             runtime.ContainerStatus `json:"status"`
	HotMemory          bool                    `json:"hotMemory"`
	QoS                types.QoSClass          `json:"qos"`
	Declared           types.Spec              `json:"declared"`
	Effective          types.Spec              `json:"effective"`
	RoundingDelta      RoundingDelta           `json:"roundingDelta"`
	Inflight           bool                    `json:"inflight"`
	InflightTarget     *types.Spec             `json:"inflightTarget,omitempty"`
	RestartCount       int                     `json:"restartCount"`
	CumulativeDowntime time.Duration           `json:"cumulativeDowntime"`
	Kernel             kernel.Limits           `json:"kernel"`
}

// RoundingDelta shows request vs. what the kernel actually installs (rule 3).
type RoundingDelta struct {
	CPURequestMilliDelta int64 `json:"cpuRequestMilliDelta"` // effective - requested (always <= 0)
	CPULimitMilliDelta   int64 `json:"cpuLimitMilliDelta"`
	MemRequestByteDelta  int64 `json:"memRequestByteDelta"`
	MemLimitByteDelta    int64 `json:"memLimitByteDelta"`
}

// LedgerView mirrors node.Ledger with an explicit free row.
type LedgerView struct {
	Capacity         types.Resources `json:"capacity"`
	Allocated        types.Resources `json:"allocated"`
	ReservedInflight types.Resources `json:"reservedInflight"`
	Free             types.Resources `json:"free"`
}

// Snapshot is the full payload the dashboard polls/subscribes to.
type Snapshot struct {
	At         string                     `json:"at"`
	Ledger     LedgerView                 `json:"ledger"`
	Containers []ContainerView            `json:"containers"`
	Requests   []*controller.Request      `json:"requests"`
	Timeline   []controller.TimelineEvent `json:"timeline"`
	Stats      controller.Stats           `json:"stats"`
	Rules      RulesView                  `json:"rules"`
	Paused     bool                       `json:"paused"`
}

// RulesView documents the conversion formulas on the page itself.
type RulesView struct {
	WeightFormula      string `json:"weightFormula"`
	QuotaFormula       string `json:"quotaFormula"`
	QuotaGranularityUS int64  `json:"quotaGranularityUs"`
	CFSPeriodUS        int64  `json:"cfsPeriodUs"`
	MemPageSize        int64  `json:"memPageSize"`
	WeightMin          int64  `json:"weightMin"`
	WeightMax          int64  `json:"weightMax"`
}

func rules() RulesView {
	return RulesView{
		WeightFormula:      "cpu.weight = clamp(floor(CPU申请毫核 / 10), 1, 10000)；生效份额 = weight × 10m",
		QuotaFormula:       "raw = CPU上限毫核 × 100000 / 1000；cpu.max 配额 = raw 向下取整到 1000us 的整数倍",
		QuotaGranularityUS: kernel.QuotaGranularityUS,
		CFSPeriodUS:        kernel.CFSPeriodUS,
		MemPageSize:        kernel.MemPageSize,
		WeightMin:          kernel.WeightMin,
		WeightMax:          kernel.WeightMax,
	}
}

func (s *Server) buildSnapshot() Snapshot {
	led := s.n.Ledger()
	snap := Snapshot{
		At: s.n.Clock().Now().Format("2006-01-02 15:04:05.000"),
		Ledger: LedgerView{
			Capacity:         led.Capacity,
			Allocated:        led.Allocated,
			ReservedInflight: led.ReservedInflight,
			Free:             led.Free(),
		},
		Requests: s.ctl.Requests(),
		Timeline: s.ctl.Timeline(120),
		Stats:    s.ctl.Stats(),
		Rules:    rules(),
		Paused:   s.pauseFlag.Load(),
	}
	inflight := map[string]*types.Spec{}
	for _, r := range snap.Requests {
		if r.Status == controller.StatusApplying {
			t := r.DesiredSpec
			inflight[r.ContainerID] = &t
		}
	}
	for _, c := range s.n.Runtime().List() {
		eff, _ := s.n.Runtime().EffectiveSpec(c.ID)
		kl, _ := s.n.Kernel().Read(c.CgroupPath)
		decl := c.Declared
		snap.Containers = append(snap.Containers, ContainerView{
			ID: c.ID, Name: c.Name, Status: c.Status, HotMemory: c.MemoryResizeAllowed,
			QoS:       decl.Classify(),
			Declared:  decl,
			Effective: eff,
			RoundingDelta: RoundingDelta{
				CPURequestMilliDelta: eff.Request.CPUMilli - decl.Request.CPUMilli,
				CPULimitMilliDelta:   eff.Limit.CPUMilli - decl.Limit.CPUMilli,
				MemRequestByteDelta:  eff.Request.MemBytes - decl.Request.MemBytes,
				MemLimitByteDelta:    eff.Limit.MemBytes - decl.Limit.MemBytes,
			},
			Inflight:           inflight[c.ID] != nil,
			InflightTarget:     inflight[c.ID],
			RestartCount:       c.RestartCount,
			CumulativeDowntime: c.CumulativeDowntime,
			Kernel:             kl,
		})
	}
	return snap
}

func (s *Server) handleSnapshot(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(s.buildSnapshot())
}

func (s *Server) handleEvents(w http.ResponseWriter, r *http.Request) {
	// SSE stream; the simulator ticks roughly once a second in web mode and
	// each tick pushes one snapshot.
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	fl, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	ch, id := s.sse.subscribe()
	defer s.sse.unsubscribe(id)
	// Initial frame immediately.
	if raw, err := json.Marshal(s.buildSnapshot()); err == nil {
		_, _ = w.Write(append([]byte("data: "), append(raw, '\n', '\n')...))
		fl.Flush()
	}
	ctx := r.Context()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ch:
			raw, err := json.Marshal(s.buildSnapshot())
			if err != nil {
				return
			}
			if _, err := w.Write(append([]byte("data: "), append(raw, '\n', '\n')...)); err != nil {
				return
			}
			fl.Flush()
		case <-time.After(30 * time.Second):
			// Keep-alive comment so proxies don't reap the stream.
			_, _ = w.Write([]byte(": keepalive\n\n"))
			fl.Flush()
		}
	}
}

// Push is called by the simulation driver after every tick.
func (s *Server) Push() { s.sse.publish() }

func (s *Server) SetPaused(p bool) { s.pauseFlag.Store(p) }
func (s *Server) Paused() bool     { return s.pauseFlag.Load() }

// Routes registers every HTTP route.
func (s *Server) Routes(mux *http.ServeMux, extra ...ExtraRoute) {
	mux.HandleFunc("GET /api/snapshot", s.handleSnapshot)
	mux.HandleFunc("GET /api/events", s.handleEvents)
	mux.HandleFunc("POST /api/pause", func(w http.ResponseWriter, r *http.Request) {
		s.SetPaused(true)
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /api/resume", func(w http.ResponseWriter, r *http.Request) {
		s.SetPaused(false)
		w.WriteHeader(http.StatusNoContent)
	})
	for _, e := range extra {
		mux.HandleFunc(e.Pattern, e.Handler)
	}
	sub, err := fs.Sub(staticFS, "static")
	if err != nil {
		panic(err)
	}
	mux.Handle("GET /", http.FileServer(http.FS(sub)))
}

// ExtraRoute lets main attach sim-specific POST endpoints (inject failure,
// restart agent, submit manual request) without circular imports.
type ExtraRoute struct {
	Pattern string
	Handler http.HandlerFunc
}
