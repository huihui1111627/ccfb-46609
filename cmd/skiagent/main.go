// Command skiagent runs the ski-resort node resource agent either as a
// one-shot deterministic self-test (-selftest) or as a live web dashboard
// with an in-process simulated node + scheduler (-web, default).
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"skiagent/internal/sim"
	"skiagent/internal/types"
	"skiagent/internal/web"
)

func main() {
	mode := flag.String("mode", "web", "web: 启动仪表盘; selftest: 跑固定种子自测后退出")
	seed := flag.Uint64("seed", 20261203, "模拟随机种子 (固定种子保证可复现)")
	addr := flag.String("addr", ":8080", "web 模式监听地址")
	walPath := flag.String("wal", "", "WAL 文件路径 (默认临时目录)")
	flag.Parse()

	path := *walPath
	if path == "" {
		path = filepath.Join(os.TempDir(), fmt.Sprintf("skiagent-%d.wal", *seed))
	}
	// A fresh journal per run keeps the self-test deterministic; the
	// restart-recovery path is exercised in-process via AgentRestart().
	_ = os.Remove(path)

	cfg := sim.DefaultConfig()
	cfg.Seed = *seed
	cfg.WALPath = path

	runner, err := sim.New(cfg)
	if err != nil {
		fatal("bootstrap: %v", err)
	}
	defer runner.Close()

	if *mode == "selftest" {
		runSelfTest(runner)
		return
	}
	runWeb(runner, *addr)
}

func runSelfTest(runner *sim.Runner) {
	rep, err := runner.Run()
	if err != nil {
		fatal("simulation: %v", err)
	}
	fmt.Print(sim.FormatReport(rep))
	if len(rep.InvariantFailures) > 0 {
		os.Exit(1)
	}
}

func runWeb(runner *sim.Runner, addr string) {
	srv := web.NewServer(runner.Controller(), runner.Node())
	mux := http.NewServeMux()
	srv.Routes(mux,
		web.ExtraRoute{Pattern: "POST /api/step", Handler: stepHandler(runner, srv)},
		web.ExtraRoute{Pattern: "POST /api/inject-failure", Handler: injectHandler(runner)},
		web.ExtraRoute{Pattern: "POST /api/agent-restart", Handler: restartHandler(runner, srv)},
		web.ExtraRoute{Pattern: "POST /api/request", Handler: requestHandler(runner)},
	)

	// One virtual tick per second of wall time; pause freezes the loop but
	// the snapshot endpoint keeps serving.
	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for range ticker.C {
			if srv.Paused() {
				continue
			}
			runner.WebTick()
			srv.Push()
		}
	}()

	fmt.Printf("雪场节点资源管理面板已启动: http://localhost%s\n", addr)
	if err := http.ListenAndServe(addr, mux); err != nil {
		fatal("http: %v", err)
	}
}

func stepHandler(runner *sim.Runner, srv *web.Server) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		srv.SetPaused(true)
		runner.WebTick()
		srv.Push()
		w.WriteHeader(http.StatusNoContent)
	}
}

func injectHandler(runner *sim.Runner) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// Alternate runtime/kernel fault; both surface the same retry path.
		runner.InjectFailure()
		w.WriteHeader(http.StatusNoContent)
	}
}

func restartHandler(runner *sim.Runner, srv *web.Server) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if err := runner.Controller().AgentRestart(); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		srv.Push()
		w.WriteHeader(http.StatusNoContent)
	}
}

type manualRequest struct {
	ContainerID   string `json:"containerId"`
	CPUReqMilli   int64  `json:"cpuReqMilli"`
	CPULimitMilli int64  `json:"cpuLimitMilli"`
	MemReqMiB     int64  `json:"memReqMiB"`
	MemLimitMiB   int64  `json:"memLimitMiB"`
}

func requestHandler(runner *sim.Runner) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var in manualRequest
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		spec := types.Spec{
			Request: types.Resources{CPUMilli: in.CPUReqMilli, MemBytes: in.MemReqMiB * 1024 * 1024},
			Limit:   types.Resources{CPUMilli: in.CPULimitMilli, MemBytes: in.MemLimitMiB * 1024 * 1024},
		}
		req, err := runner.Controller().Submit(in.ContainerID, spec)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if req.Status == "Rejected" || req.Status == "Impossible" {
			reason := req.Reason
			if reason == "" && req.Shortfall != nil {
				reason = req.Shortfall.Reason
			}
			writeJSON(w, http.StatusUnprocessableEntity, map[string]string{
				"id": req.ID, "error": reason, "status": string(req.Status),
			})
			return
		}
		writeJSON(w, http.StatusAccepted, map[string]string{"id": req.ID, "status": string(req.Status)})
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func fatal(format string, args ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
	os.Exit(1)
}
