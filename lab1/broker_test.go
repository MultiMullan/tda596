package main

import (
	"fmt"
	"sync"
	"testing"
)

func TestConcurrentPublish(t *testing.T) {
	broker := NewBroker()

	sub1 := broker.Subscribe("sports")
	sub2 := broker.Subscribe("sports")

	const numberOfPublishers = 10
	const messagesPerPublisher = 10
	const totalMessages = numberOfPublishers * messagesPerPublisher

	// Increase channel capacity for this test.
	sub1.messages = make(chan Message, totalMessages)
	sub2.messages = make(chan Message, totalMessages)

	var wg sync.WaitGroup

	// Start multiple publishers concurrently.
	for i := 0; i < numberOfPublishers; i++ {
		wg.Add(1)

		go func(publisherID int) {
			defer wg.Done()

			for j := 0; j < messagesPerPublisher; j++ {
				message := fmt.Sprintf("Publisher %d message %d", publisherID, j)
				broker.Publish("sports", message)
			}
		}(i)
	}

	// Wait until all publishers have finished.
	wg.Wait()

	// Check that both subscribers received all messages.
	for i := 0; i < totalMessages; i++ {
		msg1 := <-sub1.messages
		msg2 := <-sub2.messages

		if msg1.Sequence != i+1 {
			t.Fatalf("Subscriber 1: expected sequence %d, got %d", i+1, msg1.Sequence)
		}

		if msg2.Sequence != i+1 {
			t.Fatalf("Subscriber 2: expected sequence %d, got %d", i+1, msg2.Sequence)
		}

		if msg1.Sequence != msg2.Sequence || msg1.Body != msg2.Body {
			t.Fatal("Subscribers received different messages or ordering")
		}
	}
}
