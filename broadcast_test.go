package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"reflect"
	"testing"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

func TestBroadcasterForwardsOnlyNewMessages(t *testing.T) {
	var output bytes.Buffer
	node := maelstrom.NewNode()
	node.Init("n0", []string{"n0", "n1", "n2"})
	node.Stdout = &output

	broadcast := &broadcaster{node: node}
	broadcast.SetTopology(map[string][]string{
		"n0": {"n1", "n2"},
	})

	if err := broadcast.Receive(42, "c0"); err != nil {
		t.Fatal(err)
	}
	firstSendSize := output.Len()

	if err := broadcast.Receive(42, "n1"); err != nil {
		t.Fatal(err)
	}
	if output.Len() != firstSendSize {
		t.Fatal("duplicate message was forwarded")
	}

	if err := broadcast.Receive(99, "n1"); err != nil {
		t.Fatal(err)
	}

	type sentMessage struct {
		destination string
		message     int
	}
	var sent []sentMessage
	decoder := json.NewDecoder(&output)
	for {
		var envelope maelstrom.Message
		if err := decoder.Decode(&envelope); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		body, err := decodeBody[replicateRequest](envelope)
		if err != nil {
			t.Fatal(err)
		}
		sent = append(sent, sentMessage{envelope.Dest, body.Message})
	}

	want := []sentMessage{{"n1", 42}, {"n2", 42}, {"n2", 99}}
	if !reflect.DeepEqual(sent, want) {
		t.Fatalf("sent = %v, want %v", sent, want)
	}
}
