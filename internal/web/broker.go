package web

import "sync"

// broker fans snapshot-ping events out to SSE subscribers. It carries no
// payload (clients pull the full snapshot themselves) so a slow consumer
// can never block the simulator.
type broker struct {
	mu   sync.Mutex
	next int64
	subs map[int64]chan struct{}
}

func newBroker() *broker { return &broker{subs: map[int64]chan struct{}{}} }

func (b *broker) subscribe() (<-chan struct{}, int64) {
	ch := make(chan struct{}, 1)
	b.mu.Lock()
	id := b.next
	b.next++
	b.subs[id] = ch
	b.mu.Unlock()
	return ch, id
}

func (b *broker) unsubscribe(id int64) {
	b.mu.Lock()
	if ch, ok := b.subs[id]; ok {
		delete(b.subs, id)
		close(ch)
	}
	b.mu.Unlock()
}

func (b *broker) publish() {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, ch := range b.subs {
		select {
		case ch <- struct{}{}:
		default: // consumer already has a pending ping; drop this one
		}
	}
}
