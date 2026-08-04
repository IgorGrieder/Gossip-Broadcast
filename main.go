package main

import (
	"log"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

func main() {
	node := maelstrom.NewNode()
	broadcast := &broadcaster{node: node}
	registerHandlers(node, broadcast)

	if err := node.Run(); err != nil {
		log.Fatal(err)
	}
}
