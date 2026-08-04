package main

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"testing"
	"time"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

func TestSyncRPCLateReplyDoesNotBlockNode(t *testing.T) {
	if os.Getenv("RUN_KNOWN_FAILURE") == "" {
		t.Skip("set RUN_KNOWN_FAILURE=1 to reproduce the timed-out SyncRPC callback failure")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	input, replies := io.Pipe()
	output := &messageWriter{messages: make(chan []byte, 10)}
	node := maelstrom.NewNode()
	node.Init("n0", []string{"n0", "n1"})
	node.Stdin = input
	node.Stdout = output

	runDone := make(chan error, 1)
	go func() {
		runDone <- node.Run()
	}()

	broadcast := &broadcaster{node: node, ctx: ctx}
	broadcast.SetTopology(map[string][]string{
		"n0": {"n1"},
	})
	broadcast.Receive(42, "c0")

	first := readSentMessage(t, output.messages)
	_ = readSentMessage(t, output.messages)
	cancel()

	body, err := json.Marshal(map[string]any{
		"type":        "replicate_ok",
		"in_reply_to": first.messageID,
	})
	if err != nil {
		t.Fatal(err)
	}
	reply, err := json.Marshal(maelstrom.Message{
		Src:  "n1",
		Dest: "n0",
		Body: body,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := replies.Write(append(reply, '\n')); err != nil {
		t.Fatal(err)
	}
	if err := replies.Close(); err != nil {
		t.Fatal(err)
	}

	select {
	case err := <-runDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(250 * time.Millisecond):
		t.Fatal("Node.Run remained blocked after a late reply reached a timed-out SyncRPC")
	}
}
