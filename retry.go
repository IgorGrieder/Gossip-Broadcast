package main

import (
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"
)

const (
	initialRetryDelay = 100 * time.Millisecond
	maximumRetryDelay = time.Second
)

func (b *broadcaster) replicate(neighbor string, message int) {
	deliveryID, acknowledged := b.acknowledgements.register()
	defer b.acknowledgements.remove(deliveryID)

	request := replicateRequest{
		Type:       "replicate",
		Message:    message,
		DeliveryID: deliveryID,
	}
	delay := initialRetryDelay
	for {
		_ = b.node.Send(neighbor, request)

		timer := time.NewTimer(withJitter(delay))
		select {
		case <-b.ctx.Done():
			timer.Stop()
			return
		case <-acknowledged:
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

type acknowledgements struct {
	nextID  atomic.Int64
	lock    sync.Mutex
	waiting map[int64]chan struct{}
}

func (a *acknowledgements) register() (int64, <-chan struct{}) {
	deliveryID := a.nextID.Add(1)
	acknowledged := make(chan struct{})

	a.lock.Lock()
	defer a.lock.Unlock()
	if a.waiting == nil {
		a.waiting = make(map[int64]chan struct{})
	}
	a.waiting[deliveryID] = acknowledged
	return deliveryID, acknowledged
}

func (a *acknowledgements) confirm(deliveryID int64) {
	a.lock.Lock()
	defer a.lock.Unlock()

	acknowledged := a.waiting[deliveryID]
	if acknowledged == nil {
		return
	}

	delete(a.waiting, deliveryID)
	close(acknowledged)
}

func (a *acknowledgements) remove(deliveryID int64) {
	a.lock.Lock()
	defer a.lock.Unlock()
	delete(a.waiting, deliveryID)
}
