package main

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"bufio"
	"net/http"
	
)

const maxClients = 10


// handleConnection(): Handles one connected client.
func handleConnection(conn net.Conn) {

    defer conn.Close()

    fmt.Println("New client connected:", conn.RemoteAddr())

    // NewReader(): Creates a reader for incoming client data.
    reader := bufio.NewReader(conn)

    // ReadRequest(): Parses the HTTP request.
    request, err := http.ReadRequest(reader)

    // if: Handles invalid HTTP requests.
    if err != nil {
        fmt.Println("Error parsing HTTP request:", err)

        sendResponse(
            conn,
            http.StatusBadRequest,
            "text/plain",
            []byte("Bad Request"),
        )
        return
    }

    defer request.Body.Close()

    // Prints request information.
    fmt.Println("HTTP method:", request.Method)
    fmt.Println("Requested path:", request.URL.Path)
    fmt.Println("Request headers:", request.Header)

    // switch: Selects the appropriate action based on the HTTP method.
    switch request.Method {

    case http.MethodGet:
        fmt.Println("GET request received")

        // sendResponse(): Sends a successful HTTP response.
		sendResponse(
			conn, http.StatusOK,
			"text/plain",
            []byte("Hello! Your server is working."),
		)
    case http.MethodPost:
        fmt.Println("POST request received")

		// sendResponse(): Sends a successful response to the POST request.
        sendResponse(
            conn,
            http.StatusOK,
            "text/plain",
            []byte("POST request received."),
        )


    default:
        sendResponse(
            conn,
            http.StatusNotImplemented,
            "text/plain",
            []byte("Not Implemented"),
        )
        return
    }
}
// sendResponse(): Sends an HTTP response to the connected client.
func sendResponse(conn net.Conn, status int, contentType string, body []byte) {

    // NewWriter(): Creates a buffered writer to send data through the TCP connection.
    writer := bufio.NewWriter(conn)

    // StatusText(): Gets the description of the HTTP status code.
    // Fprintf(): Writes the HTTP status line.
    // Example: HTTP/1.1 200 OK
    fmt.Fprintf(writer, "HTTP/1.1 %d %s\r\n", status, http.StatusText(status))

    // Fprintf(): Adds the Content-Type header.
    fmt.Fprintf(writer, "Content-Type: %s\r\n", contentType)

    // Fprintf(): Adds the Content-Length header.
    // len(body): Calculates the size of the response body in bytes.
    fmt.Fprintf(writer, "Content-Length: %d\r\n", len(body))

    // Fprintf(): Tells the client that the connection will close after the response.
    fmt.Fprintf(writer, "Connection: close\r\n")

    // Writes an empty line to indicate that the HTTP headers have finished.
    fmt.Fprintf(writer, "\r\n")

    // Write(): Writes the actual response body.
    writer.Write(body)

    // Flush(): Sends all buffered data to the client.
    writer.Flush()
}

func main() {

    // Args: Checks whether the user provided a port number.
    if len(os.Args) < 2 {
        fmt.Println("Usage: go run main.go <port>")
        return
    }

    // Args[1]: Reads the port provided by the user.
    port := os.Args[1]

    // Atoi(): Converts the port from a string into an integer.
    portNumber, err := strconv.Atoi(port)
    if err != nil {
        fmt.Println("Error: Port must be a number.")
        return
    }

    // if: Checks whether the port is within the valid range.
    if portNumber < 1 || portNumber > 65535 {
        fmt.Println("Error: Port must be between 1 and 65535.")
        return
    }

    // Listen(): Starts a TCP server on the specified port.
    listener, err := net.Listen("tcp", ":"+port)
    if err != nil {
        fmt.Println("Error starting server:", err)
        return
    }

    // defer: Closes the listener when main finishes.
    defer listener.Close()

	fmt.Printf("Server running at: http://localhost:%d\n", portNumber)
    // make(): Creates a buffered channel allowing 10 concurrent clients.
    semaphore := make(chan struct{}, maxClients)

    // for: Continuously accepts new client connections.
    for {

        // Accept(): Waits for a new client connection.
        conn, err := listener.Accept()
        if err != nil {
            fmt.Println("Error accepting connection:", err)
            continue
        }

        // Adds a token to the channel.
        semaphore <- struct{}{}

        // go: Starts a new goroutine for the connected client.
        go func(conn net.Conn) {

            // defer: Releases the semaphore slot when the goroutine finishes.
            defer func() {
                <-semaphore
            }()

            // Calls the function that handles the HTTP request.
            handleConnection(conn)

        }(conn)
    }
}