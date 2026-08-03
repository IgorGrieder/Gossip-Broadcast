package main

import (
	"encoding/json"
	"reflect"
	"testing"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

func TestDecodeBroadcastRequest(t *testing.T) {
	msg := maelstrom.Message{Body: json.RawMessage(`{"type":"broadcast","message":42}`)}

	body, err := decodeBody[broadcastRequest](msg)
	if err != nil {
		t.Fatalf("decode broadcast request: %v", err)
	}
	if body.Type != "broadcast" {
		t.Fatalf("type = %q, want broadcast", body.Type)
	}
	if body.Message != 42 {
		t.Fatalf("message = %d, want 42", body.Message)
	}
}

func TestDecodeReadRequest(t *testing.T) {
	msg := maelstrom.Message{Body: json.RawMessage(`{"type":"read"}`)}

	body, err := decodeBody[readRequest](msg)
	if err != nil {
		t.Fatalf("decode read request: %v", err)
	}
	if body.Type != "read" {
		t.Fatalf("type = %q, want read", body.Type)
	}
}

func TestDecodeTopologyRequest(t *testing.T) {
	msg := maelstrom.Message{Body: json.RawMessage(`{"type":"topology","topology":{"n0":[]}}`)}

	body, err := decodeBody[topologyRequest](msg)
	if err != nil {
		t.Fatalf("decode topology request: %v", err)
	}
	want := map[string][]string{"n0": {}}
	if !reflect.DeepEqual(body.Topology, want) {
		t.Fatalf("topology = %#v, want %#v", body.Topology, want)
	}
}

func TestSafeRecordEmptySnapshotSerializesAsArray(t *testing.T) {
	records := &safeRecord{}

	got, err := json.Marshal(readResponse{
		Type:     "read_ok",
		Messages: records.Snapshot(),
	})
	if err != nil {
		t.Fatalf("marshal read response: %v", err)
	}
	want := `{"type":"read_ok","messages":[]}`
	if string(got) != want {
		t.Fatalf("response = %s, want %s", got, want)
	}
}
