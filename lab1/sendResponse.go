package main

import (
	"bufio"
	"fmt"
	"net"
	"net/http"
)

func sendResponse(conn net.Conn, status int, contentType string, body []byte) error {

	writer := bufio.NewWriter(conn)

	// Write the HTTP status line.
	// Status line: "HTTP/1.1 200 OK"
	_, err := fmt.Fprintf(writer, "HTTP/1.1 %d %s\r\n", status, http.StatusText(status))

	if err != nil {
		return err
	}

	// Headers (each line ends with \r\n)
	_, err = fmt.Fprintf(writer, "Content-Type: %s\r\n", contentType)
	if err != nil {
		return err
	}

	// Content-Length: size of the body in bytes
	_, err = fmt.Fprintf(writer, "Content-Length: %d\r\n", len(body))
	if err != nil {
		return err
	}

	// Optional but polite: tell the client we will close the connection
	_, err = fmt.Fprint(writer, "Connection: close\r\n")
	if err != nil {
		return err
	}

	// Empty line = end of headers
	_, err = fmt.Fprint(writer, "\r\n")
	if err != nil {
		return err
	}

	// Body
	_, err = writer.Write(body)
	if err != nil {
		return err
	}

	// Flush: bufio holds data in memory until you do this
	return writer.Flush()

}
