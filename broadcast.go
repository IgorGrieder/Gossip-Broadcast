package main

import "sync"

type messageSender interface {
	ID() string
	Send(destination string, body any) error
}

type broadcaster struct {
	sender   messageSender
	records  messageSet
	topology topology
}

func newBroadcaster(sender messageSender) *broadcaster {
	return &broadcaster{sender: sender}
}

func (b *broadcaster) SetTopology(nodes map[string][]string) {
	b.topology.Set(nodes)
}

func (b *broadcaster) Receive(message int, source string) error {
	if !b.records.Add(message) {
		return nil
	}

	for _, neighbor := range b.topology.Neighbors(b.sender.ID()) {
		if neighbor == source {
			continue
		}
		if err := b.sender.Send(neighbor, replicateRequest{
			Type:    "replicate",
			Message: message,
		}); err != nil {
			return err
		}
	}

	return nil
}

func (b *broadcaster) Messages() []int {
	return b.records.Snapshot()
}

type messageSet struct {
	lock    sync.RWMutex
	numbers []int
	seen    map[int]struct{}
}

func (s *messageSet) Add(number int) bool {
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

func (s *messageSet) Snapshot() []int {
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
	return append([]string(nil), t.nodes[nodeID]...)
}
