package node

// Scheduler 是进程内的简易调度器:把新容器放到节点上。
// 它判断节点剩余资源时,账本对正在调整中的容器按调大前后取大计数(需求5),
// 所以还没真正释放的资源不会分给新容器。
type Scheduler struct {
	Agent *Agent
}

func NewScheduler(a *Agent) *Scheduler { return &Scheduler{Agent: a} }

// Schedule 尝试把容器调度到节点上;资源不足时返回错误(真实系统里会重新排队)。
func (s *Scheduler) Schedule(podID, name string, req, lim Resources, allowInPlaceMem bool) (string, error) {
	return s.Agent.AddContainer(podID, name, req, lim, allowInPlaceMem)
}

// Evict 驱逐(删除)一个容器。
func (s *Scheduler) Evict(containerID string) error {
	return s.Agent.RemoveContainer(containerID)
}

// NodeRemaining 返回调度视角的节点剩余资源。
func (s *Scheduler) NodeRemaining() Resources {
	return s.Agent.Snapshot().Remaining
}
