package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const ioTimeout = 10 * time.Second // Timeout for I/O operations to prevent hanging connections.

const rootDir = "www" // Root directory for serving files.

const maxConcurrent = 10 // Maximum number of concurrent connections allowed.

const queueSize = 16 // Maximum messages waiting per subscription.

const pollTimeout = 30 * time.Second

// Map of file extensions to their corresponding content types for serving static files.
var contentTypes = map[string]string{
	".html": "text/html",
	".css":  "text/css",
	".txt":  "text/plain",
	".jpg":  "image/jpeg",
	".jpeg": "image/jpeg",
	".gif":  "image/gif",
}

var (
	locksMu   sync.Mutex                       // Mutex for the map itself
	fileLocks = make(map[string]*sync.RWMutex) // One read/write lock per file path
)

func main() {

	// Check if the user provided a port number as a command-line argument. If not, print usage information and exit.
	if len(os.Args) < 2 {
		fmt.Fprintf(os.Stderr, "Usage: %s <port>\n", os.Args[0])
		os.Exit(1)
	}

	// Create the root directory if it doesn't exist. This is where the server will look for files to serve.
	if err := os.MkdirAll(rootDir, 0755); err != nil {
		log.Fatalf("failed to create root directory: %v", err)
	}

	// Get the port number from the command-line arguments.
	port := os.Args[1]

	// Start listening for incoming TCP connections on the specified port.
	listener, err := net.Listen("tcp", ":"+port)
	if err != nil {
		log.Fatalf("could not listen on port %s: %v", port, err)
	}
	log.Printf("listening on :%s", port)

	// Create a buffered channel to limit the number of concurrent connections.
	tokenChannel := make(chan struct{}, maxConcurrent)

	// Enter an infinite loop to accept incoming connections.
	for {
		tokenChannel <- struct{}{} // Acquire a token from the channel.

		conn, err := listener.Accept()
		if err != nil {
			log.Printf("failed to accept connection: %v", err)
			<-tokenChannel // Release the token back to the channel.
			// Accept can fail repeatedly and instantly (e.g. EMFILE: out of file descriptors).
			// Back off briefly instead of retrying in a tight loop that burns CPU and floods the log.
			time.Sleep(100 * time.Millisecond)
			continue
		}
		// Handle the connection in a new goroutine to allow multiple connections to be processed concurrently.
		go handle(conn, tokenChannel)
	}
}

func handle(conn net.Conn, tokenChannel chan struct{}) {

	released := false
	release := func() {
		if !released { // only the first call does anything
			released = true
			<-tokenChannel
		}
	}
	defer release()    // Ensure that the token is released back to the channel when the function returns.
	defer conn.Close() // Ensure that the connection is closed when the function returns.

	// Set a deadline for I/O operations to prevent hanging connections.
	conn.SetReadDeadline(time.Now().Add(ioTimeout))

	/*wraps the connection in a buffered reader.
	It grabs bytes from the socket in chunks, so the parser
	can read line by line without a system call per byte.*/
	reader := bufio.NewReader(conn)

	/*Reads a single HTTP request from the connection.
	Returns a pointer to the parsed request and an error, if any.*/
	req, err := http.ReadRequest(reader)
	if err != nil {
		log.Printf("failed to read request: %v", err)
		writeStatus(conn, http.StatusBadRequest) // Send a 400 Bad Request response if the request is malformed.
		return
	}

	log.Printf("received request: %s %s", req.Method, req.URL.Path) //See what request we got

	switch req.Method {
	case http.MethodGet:
		handleGet(conn, req)
	case http.MethodPost:
		handlePost(conn, req)
	default:
		writeStatus(conn, http.StatusNotImplemented) // Send a 501 Not Implemented response for unsupported methods.
	}

	switch req.URL.Path {
	case "/subscribe", "/unsubscribe", "/publish", "/events":
		handleBroker(conn, req, release) // Handle pub/sub broker requests.
	}

}

func writeStatus(conn net.Conn, code int) {
	writeResponse(conn, code, "text/plain", []byte(http.StatusText(code)))
}

func writeResponse(conn net.Conn, code int, contentType string, body []byte) {
	conn.SetWriteDeadline(time.Now().Add(ioTimeout))
	response := fmt.Sprintf("HTTP/1.1 %d %s\r\nContent-Type: %s\r\nContent-Length: %d\r\n\r\n", code, http.StatusText(code), contentType, len(body))
	_, err := conn.Write([]byte(response))
	if err != nil {
		log.Printf("failed to write response headers: %v", err)
		return
	}

	_, err = conn.Write(body)
	if err != nil {
		log.Printf("failed to write response body: %v", err)
	}
}

func getLock(filePath string) *sync.RWMutex {
	locksMu.Lock()
	defer locksMu.Unlock()

	lock, exists := fileLocks[filePath]
	if !exists {
		lock = &sync.RWMutex{}
		fileLocks[filePath] = lock
	}
	return lock
}

/*
We defer right before the disk read which is exactly what we want mutex for.
When the function returns, the defer statement will release the read lock.
*/
func readFileLocked(filePath string) ([]byte, error) {
	lock := getLock(filePath)
	lock.RLock()

	defer lock.RUnlock() // runs when readFileLocked returns, i.e after ReadFile, releasing the read lock.
	return os.ReadFile(filePath)
}

/*
We defer right before the disk write which is exactly what we want mutex for.
When the function returns, the defer statement will release the write lock.
*/
func writeFileLocked(filePath string, data []byte) error {
	lock := getLock(filePath)
	lock.Lock()

	defer lock.Unlock()
	return os.WriteFile(filePath, data, 0644)
}

func handleGet(conn net.Conn, req *http.Request) {
	contentType, ok := checkFileExt(conn, req)
	if !ok {
		return // If the file extension is not supported, return early.
	}

	// Clean the requested file path to prevent directory traversal attacks and construct the full file path.
	filePath := filepath.Join(rootDir, filepath.Clean("/"+req.URL.Path))

	// Read the file from the specified path with a read lock to prevent concurrent writes while reading.
	data, err := readFileLocked(filePath)

	if err != nil {
		/* asks "is this error somewhere inside the  'file doesn't exist' error)"
		Go errors can wrap other errors so you can test with errors.Is */
		if errors.Is(err, fs.ErrNotExist) {
			writeStatus(conn, http.StatusNotFound) // Send a 404 Not Found response if the file does not exist.
		} else {
			writeStatus(conn, http.StatusBadRequest) // Send a 400 Bad Request response for other errors.
		}
		return
	}

	writeResponse(conn, http.StatusOK, contentType, data)
}

func handlePost(conn net.Conn, req *http.Request) {
	_, ok := checkFileExt(conn, req)
	if !ok {
		return // If the file extension is not supported, return early.
	}

	// Clean the requested file path to prevent directory traversal attacks and construct the full file path.
	filePath := filepath.Join(rootDir, filepath.Clean("/"+req.URL.Path))

	// Read the request body
	body, err := io.ReadAll(req.Body)
	if err != nil {
		writeStatus(conn, http.StatusBadRequest) // Send a 400 Bad Request response if reading the request body fails.
		return
	}

	err = writeFileLocked(filePath, body)
	if err != nil {
		writeStatus(conn, http.StatusBadRequest) // Send a 400 Bad Request response if writing to the file fails.
		return
	}

	writeStatus(conn, http.StatusOK) // Send a 200 OK response if the file was written successfully.
}

func checkFileExt(conn net.Conn, req *http.Request) (string, bool) {
	ext := filepath.Ext(req.URL.Path)
	ext = strings.ToLower(ext) // Normalize the file extension to lowercase for consistent matching.
	contentType, ok := contentTypes[ext]
	if !ok {
		writeStatus(conn, http.StatusBadRequest) // Send a 400 Bad Request response if the file extension is not supported.
		return "", false
	}
	return contentType, true
}

//------------------------------ pub sub broker --------------------------------------------

type message struct {
	seq  int    // Sequence number of the message
	body []byte // Body of the message
}

type subscriber struct {
	queue chan message // Buffered channel to hold messages for the subscriber
}

type topic struct {
	subs    map[int]*subscriber // Map of subscriber IDs to subscriber instances for this topic
	nextSeq int                 // Next sequence number to assign to a message for this topic
}

type broker struct {
	mu      sync.Mutex                     // One lock for the whole broker
	topics  map[string]map[int]*subscriber // Map of topics to their subscribers, where each topic has a map of subscriber IDs to subscriber instances.
	nextID  int                            // Next subscriber ID to hand out
	nextSeq int                            // Next sequence number to assign to a message
}

// Global broker instance for managing topics and subscribers.
var pubsub = &broker{topics: make(map[string]map[int]*subscriber)}

func (b *broker) subscribe(topic string) int {
	b.mu.Lock()
	defer b.mu.Unlock()

	// Create a new subscriber with a buffered channel for messages.
	sub := &subscriber{queue: make(chan message, queueSize)}

	// Initialize the topic if it doesn't exist.
	if _, exists := b.topics[topic]; !exists {
		b.topics[topic] = make(map[int]*subscriber)
	}

	// Assign a unique ID to the subscriber and add it to the topic's subscriber map.
	id := b.nextID
	b.nextID++
	b.topics[topic][id] = sub

	return id
}

func (b *broker) unsubscribe(topic string, id int) bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	// Check if the topic exists and if the subscriber ID is valid.
	if subs, exists := b.topics[topic]; exists {
		if sub, ok := subs[id]; ok {
			close(sub.queue) // Close the subscriber's message queue to signal that no more messages will be sent.
			delete(subs, id) // Remove the subscriber from the topic's subscriber map.

			if len(subs) == 0 {
				delete(b.topics, topic) // If there are no more subscribers for the topic, remove the topic from the broker.
			}

			return true // Return true to indicate successful unsubscription.
		}
	}
	return false // Return false if the subscriber ID does not exist for the topic.

}

func (b *broker) publish(topic string, body []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()

	// Increment the sequence number for the new message.
	b.nextSeq++
	msg := message{seq: b.nextSeq, body: body}

	// Send the message to all subscribers of the topic.
	if subs, exists := b.topics[topic]; exists {
		for _, sub := range subs {
			select {
			case sub.queue <- msg: // Try to send the message to the subscriber's queue.
			default:
				// If the subscriber's queue is full, drop the message for that subscriber.
				log.Printf("subscriber queue full, dropping message for topic %s", topic)
			}
		}
	}
}

func (b *broker) queueFor(topic string, id int) (chan message, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	// Check if the topic exists and if the subscriber ID is valid.
	if subs, exists := b.topics[topic]; exists {
		if sub, ok := subs[id]; ok {
			return sub.queue, true // Return the subscriber's message queue.
		}
	}
	return nil, false // Return false if the topic or subscriber ID does not exist.
}

func checkHTTPMethodPost(conn net.Conn, req *http.Request) bool {
	if req.Method != http.MethodPost {
		writeStatus(conn, http.StatusNotImplemented) // Send a 501 Not Implemented response if the method is not POST.
		return false
	}
	return true
}

func handleBroker(conn net.Conn, req *http.Request, release func()) {
	q := req.URL.Query() // Parse the query parameters from the request URL like "topic=news&id=1"
	topic := q.Get("topic")
	if topic == "" {
		writeStatus(conn, http.StatusBadRequest) // Send a 400 Bad Request response if the topic parameter is missing.
		return
	}

	switch req.URL.Path {
	case "/subscribe": // Method must be POST
		if !checkHTTPMethodPost(conn, req) {
			return
		}

		id := pubsub.subscribe(topic)
		writeResponse(conn, http.StatusOK, "text/plain", []byte(fmt.Sprintf("%d", id))) // Return the subscriber ID to the client.

	case "/unsubscribe":
		if !checkHTTPMethodPost(conn, req) {
			return
		}
		idStr := q.Get("id")
		if idStr == "" {
			writeStatus(conn, http.StatusBadRequest) // Send a 400 Bad Request response if the id parameter is missing.
			return
		}
		var id int
		fmt.Sscanf(idStr, "%d", &id) // Parse the subscriber ID from the query parameter.
		if pubsub.unsubscribe(topic, id) {
			writeStatus(conn, http.StatusOK) // Send a 200 OK response if unsubscription was successful.
		} else {
			writeStatus(conn, http.StatusNotFound) // Send a 404 Not Found response if the subscriber ID does not exist for the topic.
		}

	case "/publish": // Method must be POST
		if !checkHTTPMethodPost(conn, req) {
			return
		}

		body, err := io.ReadAll(req.Body)
		if err != nil {
			writeStatus(conn, http.StatusBadRequest) // Send a 400 Bad Request response if reading the request body fails.
			return
		}
		pubsub.publish(topic, body)
		writeStatus(conn, http.StatusOK) // Send a 200 OK response after publishing the message.

	case "/events": // Method must be GET
		if req.Method != http.MethodGet {
			writeStatus(conn, http.StatusNotImplemented) // Send a 501 Not Implemented response if the method is not GET.
			return
		}

		idStr := q.Get("id")
		if idStr == "" {
			writeStatus(conn, http.StatusBadRequest) // Send a 400 Bad Request response if the id parameter is missing.
			return
		}
		var id int
		fmt.Sscanf(idStr, "%d", &id)           // Parse the subscriber ID from the query parameter.
		handleEvents(conn, topic, id, release) // Handle the event polling for the subscriber.

	default:
		writeStatus(conn, http.StatusNotFound) // Send a 404 Not Found response for unsupported paths.
	}
}

func handleEvents(conn net.Conn, topic string, id int, release func()) {
	queue, ok := pubsub.queueFor(topic, id)
	if !ok {
		writeStatus(conn, http.StatusNotFound) // Send a 404 Not Found response if the subscriber ID does not exist for the topic.
		return
	}

	release() // From here we only wait, so release the token

	select {
	case msg, ok := <-queue:
		if !ok {
			writeStatus(conn, http.StatusGone) // Send a 410 Gone response if the subscriber's queue has been closed.
			return
		}
		writeResponse(conn, http.StatusOK, "text/plain", msg.body) // Send the message body to the client.

	case <-time.After(pollTimeout):
		writeStatus(conn, http.StatusNoContent) // Send a 204 No Content response if no messages are received within the poll timeout.
	}
}
