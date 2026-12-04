package node

import (
	"fmt"
	"sync"
)

// ContainerRecord 是容器期望状态的持久化记录。
type ContainerRecord struct {
	ID              string    `json:"id"`
	Name            string    `json:"name"`
	PodID           string    `json:"podId"`
	AllowInPlaceMem bool      `json:"allowInPlaceMem"`
	Request         Resources `json:"request"`
	Limit           Resources `json:"limit"`
	QoS             string    `json:"qos"`
}

// Store 模拟节点组件的本地持久化(类似 kubelet 的 checkpoint 文件)。
// 节点组件重启后从它恢复期望状态,再与运行时实际状态对账。
// 自测中它在多次"重启"之间共享,扮演磁盘的角色。
type Store struct {
	mu         sync.Mutex
	Containers map[string]ContainerRecord
	Requests   map[string]ResizeRequest
	Order      []string // 请求 ID,按提交顺序
	reqSeq     int64
	ctrSeq     int64
}

func NewStore() *Store {
	return &Store{
		Containers: map[string]ContainerRecord{},
		Requests:   map[string]ResizeRequest{},
	}
}

func (s *Store) NextRequestID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reqSeq++
	return fmt.Sprintf("R%04d", s.reqSeq)
}

func (s *Store) NextContainerID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ctrSeq++
	return fmt.Sprintf("c%03d", s.ctrSeq)
}

func (s *Store) SaveContainer(rec ContainerRecord) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Containers[rec.ID] = rec
}

func (s *Store) DeleteContainer(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.Containers, id)
}

// SaveRequest 保存请求记录(深拷贝 Steps)。
func (s *Store) SaveRequest(r ResizeRequest) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := r
	cp.Steps = append([]Step(nil), r.Steps...)
	if _, ok := s.Requests[r.ID]; !ok {
		s.Order = append(s.Order, r.ID)
	}
	s.Requests[r.ID] = cp
}

// Load 读出全部持久化状态;请求按提交顺序返回。
func (s *Store) Load() (map[string]ContainerRecord, []ResizeRequest) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ctrs := make(map[string]ContainerRecord, len(s.Containers))
	for k, v := range s.Containers {
		ctrs[k] = v
	}
	reqs := make([]ResizeRequest, 0, len(s.Order))
	for _, id := range s.Order {
		r := s.Requests[id]
		r.Steps = append([]Step(nil), r.Steps...)
		reqs = append(reqs, r)
	}
	return ctrs, reqs
}
