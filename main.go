// snowops:雪场山脚机房的容器资源管理演示。
// 节点组件、调度器、模拟容器运行时、模拟内核都在同一个进程里。
package main

import (
	_ "embed"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"snowops/node"
)

//go:embed web/index.html
var indexHTML string

const (
	Mi = int64(1) << 20
	Gi = int64(1) << 30
)

type server struct {
	mu       sync.RWMutex
	agent    *node.Agent
	rt       *node.Runtime
	store    *node.Store
	locks    *node.PodLockSet
	capacity node.Resources
	demoOn   int32
	flaky    int32
}

func (s *server) getAgent() *node.Agent {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.agent
}

func main() {
	addr := flag.String("addr", ":8080", "网页监听地址")
	latency := flag.Duration("latency", 40*time.Millisecond, "模拟运行时单次操作耗时")
	demo := flag.Bool("demo", true, "启动早高峰模拟流量")
	flag.Parse()

	k := node.NewKernel()
	rt := node.NewRuntime(k)
	rt.Latency = *latency
	store := node.NewStore()
	locks := node.NewPodLockSet()
	capacity := node.Resources{CPUMilli: 8000, MemBytes: 16 * Gi}

	s := &server{rt: rt, store: store, locks: locks, capacity: capacity}
	s.agent = node.NewAgent(store, rt, capacity, locks)
	seedWorkloads(s.getAgent())
	if *demo {
		atomic.StoreInt32(&s.demoOn, 1)
	}
	go s.demoLoop()

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		fmt.Fprint(w, indexHTML)
	})
	http.HandleFunc("/api/state", s.handleState)
	http.HandleFunc("/api/resize", s.handleResize)
	http.HandleFunc("/api/capacity", s.handleCapacity)
	http.HandleFunc("/api/restart", s.handleRestart)
	http.HandleFunc("/api/flaky", s.handleFlaky)
	http.HandleFunc("/api/demo", s.handleDemo)

	log.Printf("雪场节点资源管理: http://localhost%s", *addr)
	log.Fatal(http.ListenAndServe(*addr, nil))
}

// seedWorkloads 创建雪场的初始服务容器。
func seedWorkloads(agent *node.Agent) {
	sched := node.NewScheduler(agent)
	type w struct {
		pod, name string
		req, lim  node.Resources
		allowMem  bool
	}
	for _, x := range []w{
		{"pod-ticket-1", "闸机计票-1", node.Resources{CPUMilli: 500, MemBytes: 512 * Mi}, node.Resources{CPUMilli: 1000, MemBytes: 1 * Gi}, true},
		{"pod-ticket-2", "闸机计票-2", node.Resources{CPUMilli: 500, MemBytes: 512 * Mi}, node.Resources{CPUMilli: 1000, MemBytes: 1 * Gi}, true},
		{"pod-ticket-3", "闸机计票-3", node.Resources{CPUMilli: 500, MemBytes: 512 * Mi}, node.Resources{CPUMilli: 1000, MemBytes: 1 * Gi}, false},
		{"pod-lift", "缆车调度", node.Resources{CPUMilli: 1000, MemBytes: 1 * Gi}, node.Resources{CPUMilli: 1000, MemBytes: 1 * Gi}, true},
		{"pod-cablemon", "索道监控", node.Resources{CPUMilli: 500, MemBytes: 512 * Mi}, node.Resources{CPUMilli: 500, MemBytes: 512 * Mi}, true},
		{"pod-stats", "客流统计", node.Resources{CPUMilli: 250, MemBytes: 256 * Mi}, node.Resources{CPUMilli: 500, MemBytes: 512 * Mi}, false},
		{"pod-weather", "天气推送", node.Resources{}, node.Resources{}, false},
	} {
		if _, err := sched.Schedule(x.pod, x.name, x.req, x.lim, x.allowMem); err != nil {
			log.Printf("初始调度 %s 失败: %v", x.name, err)
		}
	}
}

// demoLoop 模拟早高峰:开门那一小时计票服务调大,高峰过后调小。
func (s *server) demoLoop() {
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	tick := 0
	for {
		if atomic.LoadInt32(&s.demoOn) == 1 {
			tick++
			up := (tick/30)%2 == 0 // 约 12s 一轮:先调大再调小
			agent := s.getAgent()
			snap := agent.Snapshot()
			var candidates []node.ContainerView
			for _, c := range snap.Containers {
				if c.QoS != node.QoSBestEffort {
					candidates = append(candidates, c)
				}
			}
			if len(candidates) > 0 {
				cv := candidates[rng.Intn(len(candidates))]
				nr, nl := genResize(rng, cv, up)
				if _, err := agent.SubmitResize(cv.ID, nr, nl); err != nil {
					log.Printf("模拟请求提交失败: %v", err)
				}
			}
		}
		time.Sleep(400 * time.Millisecond)
	}
}

func genResize(rng *rand.Rand, cv node.ContainerView, up bool) (node.Resources, node.Resources) {
	f := 0.55 + rng.Float64()*0.3
	if up {
		f = 1.4 + rng.Float64()*1.1
	}
	scale := func(r node.Resources) node.Resources {
		out := node.Resources{CPUMilli: int64(float64(r.CPUMilli) * f), MemBytes: int64(float64(r.MemBytes) * f)}
		if out.CPUMilli > 0 && out.CPUMilli < 50 {
			out.CPUMilli = 50
		}
		if out.MemBytes > 0 && out.MemBytes < 32*Mi {
			out.MemBytes = 32 * Mi
		}
		return out
	}
	nr, nl := scale(cv.Request), scale(cv.Limit)
	if !cv.AllowInPlaceMem { // 不允许原地调内存的容器只调 CPU
		nr.MemBytes = cv.Request.MemBytes
		nl.MemBytes = cv.Limit.MemBytes
	}
	if cv.QoS == node.QoSGuaranteed {
		nl = nr
	} else {
		if !nr.Leq(nl) {
			nl = nr
		}
		if nr == nl {
			nl.CPUMilli += 100
		}
	}
	return nr, nl
}

// ---------------- HTTP 接口 ----------------

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, err error) {
	w.WriteHeader(http.StatusBadRequest)
	writeJSON(w, map[string]string{"error": err.Error()})
}

func (s *server) handleState(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, s.getAgent().Snapshot())
}

func (s *server) handleResize(w http.ResponseWriter, r *http.Request) {
	var body struct {
		ContainerID string `json:"containerId"`
		CPUReq      int64  `json:"cpuReq"` // millicore
		CPULim      int64  `json:"cpuLim"` // millicore
		MemReq      int64  `json:"memReq"` // MiB
		MemLim      int64  `json:"memLim"` // MiB
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, err)
		return
	}
	id, err := s.getAgent().SubmitResize(body.ContainerID,
		node.Resources{CPUMilli: body.CPUReq, MemBytes: body.MemReq * Mi},
		node.Resources{CPUMilli: body.CPULim, MemBytes: body.MemLim * Mi})
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, map[string]string{"requestId": id})
}

func (s *server) handleCapacity(w http.ResponseWriter, r *http.Request) {
	var body struct {
		CPUMilli int64 `json:"cpuMilli"`
		MemMi    int64 `json:"memMi"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, err)
		return
	}
	cap := node.Resources{CPUMilli: body.CPUMilli, MemBytes: body.MemMi * Mi}
	if err := s.getAgent().SetCapacity(cap); err != nil {
		writeErr(w, err)
		return
	}
	s.mu.Lock()
	s.capacity = cap
	s.mu.Unlock()
	writeJSON(w, map[string]string{"ok": "true"})
}

// handleRestart 模拟节点组件重启:期望状态从本地持久化恢复,与运行时对账。
func (s *server) handleRestart(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	old := s.agent
	s.mu.Unlock()
	old.Stop()
	s.mu.Lock()
	s.agent = node.NewAgent(s.store, s.rt, s.capacity, s.locks)
	s.mu.Unlock()
	log.Printf("节点组件已重启,状态已恢复")
	writeJSON(w, map[string]string{"ok": "true"})
}

// handleFlaky 开关运行时故障注入。
func (s *server) handleFlaky(w http.ResponseWriter, r *http.Request) {
	var body struct {
		On bool `json:"on"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, err)
		return
	}
	if body.On {
		atomic.StoreInt32(&s.flaky, 1)
		rng := rand.New(rand.NewSource(time.Now().UnixNano()))
		var mu sync.Mutex
		s.rt.SetFailHook(func(op string) error {
			mu.Lock()
			roll := rng.Float64()
			mu.Unlock()
			if roll < 0.3 {
				return fmt.Errorf("模拟运行时故障: %s", op)
			}
			return nil
		})
	} else {
		atomic.StoreInt32(&s.flaky, 0)
		s.rt.SetFailHook(nil)
	}
	writeJSON(w, map[string]string{"ok": "true"})
}

func (s *server) handleDemo(w http.ResponseWriter, r *http.Request) {
	var body struct {
		On bool `json:"on"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, err)
		return
	}
	if body.On {
		atomic.StoreInt32(&s.demoOn, 1)
	} else {
		atomic.StoreInt32(&s.demoOn, 0)
	}
	writeJSON(w, map[string]string{"ok": "true"})
}
