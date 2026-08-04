package main

import maelstrom "github.com/jepsen-io/maelstrom/demo/go"

func registerHandlers(node *maelstrom.Node, broadcast *broadcaster) {
	node.Handle("broadcast", func(msg maelstrom.Message) error {
		body, err := decodeBody[broadcastRequest](msg)
		if err != nil {
			return err
		}

		broadcast.Receive(body.Message, msg.Src)

		return node.Reply(msg, broadcastResponse{Type: "broadcast_ok"})
	})

	node.Handle("replicate", func(msg maelstrom.Message) error {
		body, err := decodeBody[replicateRequest](msg)
		if err != nil {
			return err
		}

		broadcast.Receive(body.Message, msg.Src)
		return node.Send(msg.Src, replicateResponse{
			Type:       "replicate_ok",
			DeliveryID: body.DeliveryID,
		})
	})

	node.Handle("replicate_ok", func(msg maelstrom.Message) error {
		body, err := decodeBody[replicateResponse](msg)
		if err != nil {
			return err
		}

		broadcast.acknowledge(body.DeliveryID)
		return nil
	})

	node.Handle("read", func(msg maelstrom.Message) error {
		if _, err := decodeBody[readRequest](msg); err != nil {
			return err
		}

		return node.Reply(msg, readResponse{
			Type:     "read_ok",
			Messages: broadcast.Messages(),
		})
	})

	node.Handle("topology", func(msg maelstrom.Message) error {
		body, err := decodeBody[topologyRequest](msg)
		if err != nil {
			return err
		}

		broadcast.SetTopology(body.Topology)

		return node.Reply(msg, topologyResponse{Type: "topology_ok"})
	})
}
