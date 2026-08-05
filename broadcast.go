package main

import (
	"context"
	"sync"
	"time"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

const (
	batchSize = 4
	batchWait = 500 * time.Millisecond
)

type broadcaster struct {
	node    *maelstrom.Node
	ctx     context.Context
	records safeRecord
	pending chan int
}

func newBroadcaster(node *maelstrom.Node, ctx context.Context) *broadcaster {
	broadcast := &broadcaster{
		node:    node,
		ctx:     ctx,
		pending: make(chan int, batchSize),
	}
	go broadcast.runBatcher()
	return broadcast
}

func (b *broadcaster) Broadcast(message int) {
	if !b.records.Add(message) {
		return
	}

	select {
	case b.pending <- message:
	case <-b.ctx.Done():
	}
}

func (b *broadcaster) ReceiveReplication(messages []int) {
	for _, message := range messages {
		b.records.Add(message)
	}
}

func (b *broadcaster) runBatcher() {
	for {
		batch := make([]int, 0, batchSize)

		select {
		case message := <-b.pending:
			batch = append(batch, message)
		case <-b.ctx.Done():
			return
		}

		timer := time.NewTimer(batchWait)

	collect:
		for len(batch) < batchSize {
			select {
			case message := <-b.pending:
				batch = append(batch, message)
			case <-timer.C:
				break collect
			case <-b.ctx.Done():
				timer.Stop()
				return
			}
		}

		timer.Stop()
		b.fanOut(batch)
	}
}

func (b *broadcaster) fanOut(batch []int) {
	for _, nodeID := range b.node.NodeIDs() {
		if nodeID == b.node.ID() {
			continue
		}
		go b.replicate(nodeID, batch)
	}
}

func (b *broadcaster) Messages() []int {
	return b.records.Snapshot()
}

type safeRecord struct {
	lock    sync.RWMutex
	numbers []int
	seen    map[int]struct{}
}

func (s *safeRecord) Add(number int) bool {
	s.lock.Lock()
	defer s.lock.Unlock()
	if s.seen == nil {
		s.seen = make(map[int]struct{})
	}
	if _, exists := s.seen[number]; exists {
		return false
	}
	s.seen[number] = struct{}{}
	s.numbers = append(s.numbers, number)
	return true
}

func (s *safeRecord) Snapshot() []int {
	s.lock.RLock()
	defer s.lock.RUnlock()
	numbers := make([]int, len(s.numbers))
	copy(numbers, s.numbers)
	return numbers
}
