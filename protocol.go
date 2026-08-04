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
	Type       string `json:"type"`
	Message    int    `json:"message"`
	DeliveryID int64  `json:"delivery_id"`
}

type broadcastResponse struct {
	Type string `json:"type"`
}

type replicateResponse struct {
	Type       string `json:"type"`
	DeliveryID int64  `json:"delivery_id"`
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
