package main

import (
	"bufio"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"time"
)

const rootDir = "www" // Root directory for serving files.

const maxConcurrent = 10 // Maximum number of concurrent connections allowed.

// Map of file extensions to their corresponding content types for serving static files.
var contentTypes = map[string]string{
	".html": "text/html",
	".css":  "text/css",
	".txt":  "text/plain",
	".jpg":  "image/jpeg",
	".jpeg": "image/jpeg",
	".gif":  "image/gif",
}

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

	defer func() { <-tokenChannel }() // Release the token back to the channel.
	defer conn.Close()                // Ensure that the connection is closed when the function returns.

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

}

func writeStatus(conn net.Conn, code int) {
	writeResponse(conn, code, "text/plain", []byte(http.StatusText(code)))
}

func writeResponse(conn net.Conn, code int, contentType string, body []byte) {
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

func handleGet(conn net.Conn, req *http.Request) {
	ext := filepath.Ext(req.URL.Path)
	contentType, ok := contentTypes[ext]
	if !ok {
		writeStatus(conn, http.StatusBadRequest) // Send a 400 Bad Request response if the file extension is not supported.
		return
	}

	// Clean the requested file path to prevent directory traversal attacks and construct the full file path.
	filePath := filepath.Join(rootDir, filepath.Clean("/"+req.URL.Path))
	data, err := os.ReadFile(filePath)

	if err != nil {
		/* asks "is this error somewhere inside the  'file doesn't exist' error)"
		Go errors can wrap other errors so you can test with errors.Is */
		if errors.Is(err, fs.ErrNotExist) {
			writeStatus(conn, http.StatusNotFound) // Send a 404 Not Found response if the file does not exist.
		} else {
			writeStatus(conn, http.StatusInternalServerError) // Send a 500 Internal Server Error response for other errors.
		}
		return
	}

	writeResponse(conn, http.StatusOK, contentType, data)
}

func handlePost(conn net.Conn, req *http.Request) {
	writeStatus(conn, http.StatusOK) // Send a 200 OK response for POST requests.
}

/*
text := http.StatusText(code)
	response := fmt.Sprintf("HTTP/1.1 %d %s\r\nContent-Type: text/plain\r\nContent-Length: %d\r\n\r\n%s", code, text, len(text), text)
	_, err := conn.Write([]byte(response))
	if err != nil {
		log.Printf("failed to write status response: %v", err)
	}


	// HTTP response to send back to the client. It includes the status line, headers, and body.
	// We use \r & \n to terminate lines in the HTTP response, as per the HTTP specification.
	response := "HTTP/1.1 200 OK\r\n" +
		"Content-Type: text/plain\r\n" +
		"Content-Length: 6\r\n" +
		"\r\n" +
		"hello\n"*/
