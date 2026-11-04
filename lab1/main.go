package main

import (
	"fmt"
	"log"
	"net"
	"os"
	"time"
)

const maxConcurrent = 10 // Maximum number of concurrent connections allowed.

func main() {

	// Check if the user provided a port number as a command-line argument. If not, print usage information and exit.
	if len(os.Args) < 2 {
		fmt.Fprintf(os.Stderr, "Usage: %s <port>\n", os.Args[0])
		os.Exit(1)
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
			/*Sleep for 100 milliseconds before retrying to avoid busy looping on errors.
			A little overkill for only maximum 10 connections but if all accepts fail instantly
			you could run out of file descriptors (EMFILE)*/
			time.Sleep(100 * time.Millisecond)
			continue
		}
		// Handle the connection in a new goroutine to allow multiple connections to be processed concurrently.
		go handle(conn, tokenChannel)
	}
}

func handle(conn net.Conn, tokenChannel chan struct{}) {

	defer conn.Close()                // Ensure that the connection is closed when the function returns.
	defer func() { <-tokenChannel }() // Release the token back to the channel.

	time.Sleep(5 * time.Second) // TEMP: test the limit, remove later

	// HTTP response to send back to the client. It includes the status line, headers, and body.
	// We use \r & \n to terminate lines in the HTTP response, as per the HTTP specification.
	response := "HTTP/1.1 200 OK\r\n" +
		"Content-Type: text/plain\r\n" +
		"Content-Length: 6\r\n" +
		"\r\n" +
		"hello\n"

	// Write the response to the connection. If there is an error while writing, log the error.
	// The response is converted to a byte slice before being sent.
	// Returns the number of bytes written and an error value. We ignore the number of bytes written here with "_".
	_, err := conn.Write([]byte(response))
	if err != nil {
		log.Printf("failed to write response: %v", err)
	}
}
