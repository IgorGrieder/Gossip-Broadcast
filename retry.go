package main

import (
	"context"
	"math/rand/v2"
	"time"
)

const (
	initialRetryDelay  = 100 * time.Millisecond
	maximumRetryDelay  = time.Second
	replicationTimeout = 500 * time.Millisecond
)

func (b *broadcaster) replicate(neighbor string, messages []int) {
	delay := initialRetryDelay
	for {
		ctx, cancel := context.WithTimeout(b.ctx, replicationTimeout)
		_, err := b.node.SyncRPC(ctx, neighbor, replicateRequest{
			Type:     "replicate",
			Messages: messages,
		})
		cancel()

		if err == nil {
			return
		}

		timer := time.NewTimer(withJitter(delay))
		select {
		case <-b.ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}

		delay = min(delay*2, maximumRetryDelay)
	}
}

func withJitter(delay time.Duration) time.Duration {
	return delay/2 + time.Duration(rand.Int64N(int64(delay/2)))
}
