package main

import (
	"reflect"
	"testing"
)

type sentMessage struct {
	destination string
	body        any
}

type fakeSender struct {
	id   string
	sent []sentMessage
}

func (s *fakeSender) ID() string {
	return s.id
}

func (s *fakeSender) Send(destination string, body any) error {
	s.sent = append(s.sent, sentMessage{destination: destination, body: body})
	return nil
}

func TestPropagateMessageForwardsOnlyNewValues(t *testing.T) {
	sender := &fakeSender{id: "n0"}
	records := &safeRecord{}
	topology := &safeMap{}
	topology.AddNodes(map[string][]string{
		"n0": {"n1", "n2"},
		"n1": {"n0"},
		"n2": {"n0"},
	})

	if err := propagateMessage(sender, records, topology, 42, "c0"); err != nil {
		t.Fatalf("propagate new message: %v", err)
	}
	wantFirst := []sentMessage{
		{destination: "n1", body: replicateRequest{Type: "replicate", Message: 42}},
		{destination: "n2", body: replicateRequest{Type: "replicate", Message: 42}},
	}
	if !reflect.DeepEqual(sender.sent, wantFirst) {
		t.Fatalf("sent = %#v, want %#v", sender.sent, wantFirst)
	}

	if err := propagateMessage(sender, records, topology, 42, "n1"); err != nil {
		t.Fatalf("propagate duplicate message: %v", err)
	}
	if !reflect.DeepEqual(sender.sent, wantFirst) {
		t.Fatalf("duplicate was forwarded: %#v", sender.sent)
	}

	if err := propagateMessage(sender, records, topology, 99, "n1"); err != nil {
		t.Fatalf("propagate message from neighbor: %v", err)
	}
	wantAll := append(wantFirst, sentMessage{
		destination: "n2",
		body:        replicateRequest{Type: "replicate", Message: 99},
	})
	if !reflect.DeepEqual(sender.sent, wantAll) {
		t.Fatalf("sent after neighbor message = %#v, want %#v", sender.sent, wantAll)
	}

	if got, want := records.Snapshot(), []int{42, 99}; !reflect.DeepEqual(got, want) {
		t.Fatalf("records = %v, want %v", got, want)
	}
}
