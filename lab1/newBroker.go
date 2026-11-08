package main

import (
	"slices"
	"strings"
	"sync"
	"time"
)

type Subscriber struct {
	subId    int
	topic    string
	messages chan Message
	done     chan struct{}
}

type Message struct {
	Sequence int
	Body     string
}

type Broker struct {
	subscribers map[int]*Subscriber
	topics      map[string][]int
	nextID      int
	sequence    int
	mu          sync.Mutex
}

func NewBroker() *Broker {

	brokerSubcriber := Broker{
		subscribers: make(map[int]*Subscriber),
		topics:      make(map[string][]int),
		nextID:      1,
		sequence:    0,
	}
	return &brokerSubcriber

}

// subscribe to a specific topic

func (b *Broker) Subscribe(topic string) *Subscriber {

	topic = strings.TrimSpace(topic)

	if topic == "" {
		return nil
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	id := b.nextID
	b.nextID++

	sub := &Subscriber{
		subId:    id,
		topic:    topic,
		messages: make(chan Message, 10),
		done:     make(chan struct{}),
	}

	b.subscribers[id] = sub
	b.topics[topic] = append(b.topics[topic], id)

	return sub
}

// unsubscribe to a specific topic
func (b *Broker) Unsubscribe(topic string, id int) bool {

	b.mu.Lock()
	defer b.mu.Unlock()

	sub, ok := b.subscribers[id]
	if !ok {
		return false
	}

	// Verify that the subscriber belongs to this topic.
	if sub.topic != topic {

		return false
	}

	close(sub.done)
	ids := b.topics[sub.topic]

	if i := slices.Index(ids, id); i != -1 {
		b.topics[sub.topic] = slices.Delete(ids, i, i+1)
	}

	delete(b.subscribers, id)

	if len(b.topics[sub.topic]) == 0 {
		delete(b.topics, sub.topic)
	}

	return true
}

func (b *Broker) Publish(topic string, body string) {

	b.mu.Lock()
	defer b.mu.Unlock()

	subIDs, exists := b.topics[topic]
	if !exists {
		return
	}

	b.sequence++

	message := Message{
		Sequence: b.sequence,
		Body:     body,
	}
	for _, id := range subIDs {

		sub, ok := b.subscribers[id]
		if !ok {
			continue
		}

		select {
		case sub.messages <- message:
			// Message successfully added

		default:
			// Channel is full, skip this subscriber
		}
	}
}

func (b *Broker) ReceiveWithTimeout(id int, timeout time.Duration) (Message, bool, bool) {

	b.mu.Lock()

	sub, ok := b.subscribers[id]
	if !ok {
		b.mu.Unlock()
		return Message{}, false, true
	}

	messages := sub.messages
	done := sub.done

	b.mu.Unlock()

	select {
	case msg := <-messages:

		b.mu.Lock()
		_, stillSubscribed := b.subscribers[id]
		b.mu.Unlock()

		if !stillSubscribed {
			return Message{}, false, true
		}

		return msg, true, false

	case <-done:
		return Message{}, false, true

	case <-time.After(timeout):
		return Message{}, false, false
	}
}

func (b *Broker) HasSubscriber(topic string, id int) bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	sub, exists := b.subscribers[id]

	if !exists {
		return false
	}

	if sub.topic != topic {
		return false
	}

	return true
}
