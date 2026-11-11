package main

import (
	"bufio"
	"fmt"
	"net"
	"net/http"
	"time"
)

func sendResponse(conn net.Conn, status int, contentType string, body []byte) error {

	conn.SetWriteDeadline(time.Now().Add(ioTimeout)) // Set a write deadline for the response
	writer := bufio.NewWriter(conn)

	// Write HTTP status line.
	_, err := fmt.Fprintf(writer, "HTTP/1.1 %d %s\r\n",
		status, http.StatusText(status))
	if err != nil {
		return err
	}

	// 204 No Content must not contain a body.
	if status != http.StatusNoContent {

		_, err = fmt.Fprintf(writer, "Content-Type: %s\r\n", contentType)
		if err != nil {
			return err
		}

		_, err = fmt.Fprintf(writer, "Content-Length: %d\r\n", len(body))
		if err != nil {
			return err
		}
	}

	_, err = fmt.Fprint(writer, "Connection: close\r\n")
	if err != nil {
		return err
	}

	// End of headers.
	_, err = fmt.Fprint(writer, "\r\n")
	if err != nil {
		return err
	}

	// Write body only if status is not 204.
	if status != http.StatusNoContent {
		_, err = writer.Write(body)
		if err != nil {
			return err
		}
	}

	return writer.Flush()
}
