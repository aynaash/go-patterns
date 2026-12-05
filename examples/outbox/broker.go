package main

import (
	"context"
	"errors"
	"sync/atomic"
)

// Message is what travels over the broker. ID is the outbox event_id: it is
// assigned once, when the business transaction commits, and it stays the same
// on every redelivery. That stability is what lets consumers deduplicate.
type Message struct {
	ID      string
	Type    string
	Payload []byte
}

// Publisher is the only thing the relay needs from a broker. Swap the
// in-memory implementation for NATS, Kafka, RabbitMQ or SQS without touching
// the relay.
type Publisher interface {
	Publish(ctx context.Context, m Message) error
}

// ErrBrokerDown is returned while a MemoryBroker is marked unavailable.
var ErrBrokerDown = errors.New("broker unavailable")

// MemoryBroker is a stand-in broker backed by a buffered channel. Publish
// returning nil means "the broker has the message", which is the contract a
// real broker's publish acknowledgement gives you.
type MemoryBroker struct {
	ch        chan Message
	down      atomic.Bool
	published atomic.Int64
}

func NewMemoryBroker(buffer int) *MemoryBroker {
	return &MemoryBroker{ch: make(chan Message, buffer)}
}

func (b *MemoryBroker) Publish(ctx context.Context, m Message) error {
	if b.down.Load() {
		return ErrBrokerDown
	}
	select {
	case b.ch <- m:
		b.published.Add(1)
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Messages is the subscription side.
func (b *MemoryBroker) Messages() <-chan Message { return b.ch }

// Close ends the subscription once all publishers are done.
func (b *MemoryBroker) Close() { close(b.ch) }

// SetDown simulates a broker outage.
func (b *MemoryBroker) SetDown(down bool) { b.down.Store(down) }

// Published reports how many messages the broker has accepted, duplicates
// included.
func (b *MemoryBroker) Published() int64 { return b.published.Load() }
