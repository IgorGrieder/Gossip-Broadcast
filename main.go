package main

import (
	"encoding/json"
	"errors"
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

type safeMap struct {
	lock    sync.RWMutex
	nodeMap map[string][]string
}

func (s *safeMap) AddNodes(nodes map[string][]string) {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.nodeMap = nodes
}

func main() {
	n := maelstrom.NewNode()

	records := &safeRecord{numbers: make([]int, 0), lock: sync.RWMutex{}}
	nodes := &safeMap{nodeMap: make(map[string][]string), lock: sync.RWMutex{}}

	// Broadcast handling
	n.Handle("broadcast", func(msg maelstrom.Message) error {
		// Unmarshal the message body as an loosely-typed map.
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		// Append to the array
		records.Append(body["message"].(int))

		// Update the message type to return back.
		body["type"] = "broadcast_ok"

		// Return the message to the callee
		return n.Reply(msg, body)
	})

	n.Handle("read", func(msg maelstrom.Message) error {
		// Unmarshal the message body as an loosely-typed map.
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		// Append to the array
		records.Append(body["message"].(int))

		// Update the message type to return back.
		body["type"] = "read_ok"
		body["messages"] = records.numbers

		// Return the message to the callee
		return n.Reply(msg, body)
	})

	n.Handle("topology", func(msg maelstrom.Message) error {
		// Unmarshal the message body as an loosely-typed map.
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		val, ok := body["topology"].(map[string][]string)
		if !ok {
			return errors.New("failed to convert")
		}

		nodes.AddNodes(val)

		// Update the message type to return back.
		body["type"] = "topology_ok"

		// Return the message to the callee
		return n.Reply(msg, body)
	})

	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}
