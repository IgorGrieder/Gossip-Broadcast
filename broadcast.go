package main

import (
	"context"
	"sync"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

type broadcaster struct {
	node    *maelstrom.Node
	ctx     context.Context
	records safeRecord
}

func newBroadcaster(node *maelstrom.Node, ctx context.Context) *broadcaster {
	return &broadcaster{
		node: node,
		ctx:  ctx,
	}
}

func (b *broadcaster) Broadcast(message int) {
	if !b.records.Add(message) {
		return
	}

	centerID := b.centerID()
	if b.node.ID() != centerID {
		go b.replicate(centerID, message)
		return
	}

	b.replicateFromCenter(message, "")
}

func (b *broadcaster) ReceiveReplication(message int, source string) {
	if !b.records.Add(message) {
		return
	}

	if b.node.ID() == b.centerID() {
		b.replicateFromCenter(message, source)
	}
}

func (b *broadcaster) centerID() string {
	return b.node.NodeIDs()[0]
}

func (b *broadcaster) replicateFromCenter(message int, source string) {
	for _, nodeID := range b.node.NodeIDs() {
		if nodeID == b.node.ID() || nodeID == source {
			continue
		}
		go b.replicate(nodeID, message)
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
