package main

import (
	"encoding/json"
	"log"
	"sync"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

type safeRecord struct {
	lock    sync.RWMutex
	numbers []int
}

func (s *safeRecord) Append(number int) {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.numbers = append(s.numbers, number)
}

func (s *safeRecord) Snapshot() []int {
	s.lock.RLock()
	defer s.lock.RUnlock()
	numbers := make([]int, len(s.numbers))
	copy(numbers, s.numbers)
	return numbers
}

type safeMap struct {
	lock    sync.RWMutex
	nodeMap map[string][]string
}

func (s *safeMap) AddNodes(nodes map[string][]string) {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.nodeMap = nodes
}

type broadcastRequest struct {
	Type    string `json:"type"`
	Message int    `json:"message"`
}

type readRequest struct {
	Type string `json:"type"`
}

type topologyRequest struct {
	Type     string              `json:"type"`
	Topology map[string][]string `json:"topology"`
}

type broadcastResponse struct {
	Type string `json:"type"`
}

type readResponse struct {
	Type     string `json:"type"`
	Messages []int  `json:"messages"`
}

type topologyResponse struct {
	Type string `json:"type"`
}

func decodeBody[T any](msg maelstrom.Message) (T, error) {
	var body T
	err := json.Unmarshal(msg.Body, &body)
	return body, err
}

func main() {
	n := maelstrom.NewNode()

	records := &safeRecord{numbers: make([]int, 0)}
	nodes := &safeMap{nodeMap: make(map[string][]string)}

	// Broadcast handling
	n.Handle("broadcast", func(msg maelstrom.Message) error {
		body, err := decodeBody[broadcastRequest](msg)
		if err != nil {
			return err
		}

		records.Append(body.Message)

		return n.Reply(msg, broadcastResponse{Type: "broadcast_ok"})
	})

	n.Handle("read", func(msg maelstrom.Message) error {
		if _, err := decodeBody[readRequest](msg); err != nil {
			return err
		}

		return n.Reply(msg, readResponse{
			Type:     "read_ok",
			Messages: records.Snapshot(),
		})
	})

	n.Handle("topology", func(msg maelstrom.Message) error {
		body, err := decodeBody[topologyRequest](msg)
		if err != nil {
			return err
		}

		nodes.AddNodes(body.Topology)

		return n.Reply(msg, topologyResponse{Type: "topology_ok"})
	})

	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}
