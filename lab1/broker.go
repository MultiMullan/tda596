package main

import (
	"slices"
	"strings"
	"sync"
	"time"
)

// Subscriber represents a client subscribed to a topic.
type Subscriber struct {
	subId    int
	topic    string
	messages chan Message
	done     chan struct{}
}

// Message represents a published message.
type Message struct {
	Sequence int
	Body     string
}

// Broker manages topics, subscribers and messages.
type Broker struct {
	subscribers map[int]*Subscriber // Stores subscribers by ID.
	topics      map[string][]int    // Stores subscriber IDs for each topic.
	nextID      int                 // Generates unique subscriber IDs.
	sequence    int                 // Tracks the message sequence.
	mu          sync.Mutex          // Protects shared data.
}

// NewBroker creates and initializes a new broker.
func NewBroker() *Broker {

	brokerSubcriber := Broker{
		subscribers: make(map[int]*Subscriber),
		topics:      make(map[string][]int),
		nextID:      1,
		sequence:    0,
	}
	return &brokerSubcriber

}

// Subscribe registers a new subscriber for a topic.
func (b *Broker) Subscribe(topic string) *Subscriber {

	topic = strings.TrimSpace(topic)

	if topic == "" {
		return nil
	}

	// Lock the broker before modifying shared data.
	b.mu.Lock()
	defer b.mu.Unlock()

	id := b.nextID
	b.nextID++

	// Create a subscriber with buffered message and done channels.
	sub := &Subscriber{
		subId:    id,
		topic:    topic,
		messages: make(chan Message, 10),
		done:     make(chan struct{}),
	}

	// Register the subscriber in both maps.
	b.subscribers[id] = sub
	b.topics[topic] = append(b.topics[topic], id)

	return sub
}

// Unsubscribe removes a subscriber from a topic.
func (b *Broker) Unsubscribe(topic string, id int) bool {

	// Lock the broker before modifying shared data.
	b.mu.Lock()
	defer b.mu.Unlock()

	// Find the subscriber by ID.
	sub, ok := b.subscribers[id]
	if !ok {
		return false
	}

	// Check that the subscriber belongs to the topic.
	if sub.topic != topic {
		return false
	}

	// Notify the receiver that the subscriber has unsubscribed.
	close(sub.done)

	// Find the subscriber ID in the topic's list.
	ids := b.topics[sub.topic]

	// Remove the subscriber ID from the list.
	if i := slices.Index(ids, id); i != -1 {
		b.topics[sub.topic] = slices.Delete(ids, i, i+1)
	}

	// Remove the subscriber from the broker.
	delete(b.subscribers, id)

	// Delete the topic if no subscribers remain.
	if len(b.topics[sub.topic]) == 0 {
		delete(b.topics, sub.topic)
	}

	return true
}

// Publish sends a message to all subscribers of a topic.
func (b *Broker) Publish(topic string, body string) {

	// Lock the broker before accessing shared data.
	b.mu.Lock()
	defer b.mu.Unlock()

	// Get all subscriber IDs for this topic.
	subIDs, exists := b.topics[topic]
	if !exists {
		return
	}

	// Generate the next message sequence number.
	b.sequence++

	// Create the message.
	message := Message{
		Sequence: b.sequence,
		Body:     body,
	}

	// Send the message to each subscriber.
	for _, id := range subIDs {

		// Find the subscriber by ID.
		sub, ok := b.subscribers[id]
		if !ok {
			continue
		}

		// Send without blocking if the channel is full.
		select {
		case sub.messages <- message:
			// Message successfully added.

		default:
			// Drop the message if the channel is full.
		}
	}
}

// ReceiveWithTimeout waits for a message or a timeout.
func (b *Broker) ReceiveWithTimeout(id int, timeout time.Duration) (Message, bool, bool) {

	// Lock the broker to find the subscriber.
	b.mu.Lock()

	sub, ok := b.subscribers[id]
	if !ok {
		b.mu.Unlock()
		return Message{}, false, true
	}

	// Save the channels before releasing the lock.
	messages := sub.messages
	done := sub.done

	b.mu.Unlock()

	// Wait for a message, unsubscribe signal or timeout.
	select {
	case msg := <-messages:

		// Check whether the subscriber is still registered.
		b.mu.Lock()
		_, stillSubscribed := b.subscribers[id]
		b.mu.Unlock()

		if !stillSubscribed {
			return Message{}, false, true
		}

		return msg, true, false

	case <-done:
		// Subscriber has unsubscribed.
		return Message{}, false, true

	case <-time.After(timeout):
		// No message arrived before the timeout.
		return Message{}, false, false
	}
}

// HasSubscriber checks whether a subscriber belongs to a topic.
func (b *Broker) HasSubscriber(topic string, id int) bool {

	// Lock the broker before accessing shared data.
	b.mu.Lock()
	defer b.mu.Unlock()

	// Find the subscriber by ID.
	sub, exists := b.subscribers[id]

	if !exists {
		return false
	}

	// Check whether the subscriber belongs to this topic.
	if sub.topic != topic {
		return false
	}

	return true
}
