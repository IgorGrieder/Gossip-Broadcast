package main

import (
	"encoding/json"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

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

type replicateRequest struct {
	Type     string `json:"type"`
	Messages []int  `json:"messages"`
}

type broadcastResponse struct {
	Type string `json:"type"`
}

type replicateResponse struct {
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
