package main

import (
	"bytes"
	"context"
	"encoding/json"
	"reflect"
	"sort"
	"testing"
	"time"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

func TestJitterStaysWithinTheDelay(t *testing.T) {
	for _, delay := range []time.Duration{
		100 * time.Millisecond,
		200 * time.Millisecond,
		400 * time.Millisecond,
		800 * time.Millisecond,
		time.Second,
	} {
		for range 100 {
			got := withJitter(delay)
			if got < delay/2 || got > delay {
				t.Fatalf("delay %s outside [%s, %s]", got, delay/2, delay)
			}
		}
	}
}

func TestBroadcasterForwardsOnlyNewMessages(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	output := &messageWriter{messages: make(chan []byte, 10)}
	node := maelstrom.NewNode()
	node.Init("n0", []string{"n0", "n1", "n2"})
	node.Stdout = output

	broadcast := &broadcaster{node: node, ctx: ctx}
	broadcast.SetTopology(map[string][]string{
		"n0": {"n1", "n2"},
	})

	broadcast.Receive(42, "c0")
	sent := []sentMessage{
		readSentMessage(t, output.messages),
		readSentMessage(t, output.messages),
	}

	broadcast.Receive(42, "n1")
	broadcast.Receive(99, "n1")
	sent = append(sent, readSentMessage(t, output.messages))
	cancel()

	for index := range sent {
		if sent[index].messageID == 0 {
			t.Fatal("replication RPC does not have a message ID")
		}
		sent[index].messageID = 0
	}

	sort.Slice(sent, func(i, j int) bool {
		if sent[i].message == sent[j].message {
			return sent[i].destination < sent[j].destination
		}
		return sent[i].message < sent[j].message
	})

	want := []sentMessage{
		{destination: "n1", message: 42},
		{destination: "n2", message: 42},
		{destination: "n2", message: 99},
	}
	if !reflect.DeepEqual(sent, want) {
		t.Fatalf("sent = %v, want %v", sent, want)
	}

	select {
	case message := <-output.messages:
		t.Fatalf("unexpected extra message: %s", message)
	case <-time.After(20 * time.Millisecond):
	}
}

func TestBroadcasterRetriesAfterTimeout(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	output := &messageWriter{messages: make(chan []byte, 10)}
	node := maelstrom.NewNode()
	node.Init("n0", []string{"n0", "n1"})
	node.Stdout = output

	broadcast := &broadcaster{node: node, ctx: ctx}
	broadcast.SetTopology(map[string][]string{
		"n0": {"n1"},
	})

	broadcast.Receive(42, "c0")
	first := readSentMessage(t, output.messages)
	retry := readSentMessage(t, output.messages)
	cancel()

	if first.destination != retry.destination || first.message != retry.message {
		t.Fatalf("retry = %v, want the same destination and message as %v", retry, first)
	}
	if first.messageID == 0 || retry.messageID == 0 || first.messageID == retry.messageID {
		t.Fatalf("RPC message IDs were not renewed: first=%d retry=%d", first.messageID, retry.messageID)
	}
}

type sentMessage struct {
	destination string
	message     int
	messageID   int
}

type messageWriter struct {
	messages chan []byte
}

func (w *messageWriter) Write(data []byte) (int, error) {
	written := len(data)
	data = bytes.TrimSpace(data)
	if len(data) == 0 {
		return written, nil
	}

	message := make([]byte, len(data))
	copy(message, data)
	w.messages <- message
	return written, nil
}

func readSentMessage(t *testing.T, messages <-chan []byte) sentMessage {
	t.Helper()

	select {
	case data := <-messages:
		var envelope maelstrom.Message
		if err := json.Unmarshal(data, &envelope); err != nil {
			t.Fatal(err)
		}

		var body struct {
			Message   int `json:"message"`
			MessageID int `json:"msg_id"`
		}
		if err := json.Unmarshal(envelope.Body, &body); err != nil {
			t.Fatal(err)
		}

		return sentMessage{
			destination: envelope.Dest,
			message:     body.Message,
			messageID:   body.MessageID,
		}
	case <-time.After(800 * time.Millisecond):
		t.Fatal("timed out waiting for replication message")
		return sentMessage{}
	}
}
