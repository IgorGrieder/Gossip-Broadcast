package main

import (
	"context"
	"sync"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

type broadcaster struct {
	node             *maelstrom.Node
	ctx              context.Context
	records          safeRecord
	topology         topology
	acknowledgements acknowledgements
}

func (b *broadcaster) SetTopology(nodes map[string][]string) {
	b.topology.Set(nodes)
}

func (b *broadcaster) Receive(message int, source string) {
	if !b.records.Add(message) {
		return
	}

	for _, neighbor := range b.topology.Neighbors(b.node.ID()) {
		if neighbor == source {
			continue
		}
		go b.replicate(neighbor, message)
	}
}

func (b *broadcaster) Messages() []int {
	return b.records.Snapshot()
}

func (b *broadcaster) acknowledge(deliveryID int64) {
	b.acknowledgements.confirm(deliveryID)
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

type topology struct {
	lock  sync.RWMutex
	nodes map[string][]string
}

func (t *topology) Set(nodes map[string][]string) {
	t.lock.Lock()
	defer t.lock.Unlock()
	t.nodes = nodes
}

func (t *topology) Neighbors(nodeID string) []string {
	t.lock.RLock()
	defer t.lock.RUnlock()

	neighbors := t.nodes[nodeID]
	result := make([]string, len(neighbors))
	copy(result, neighbors)
	return result
}
