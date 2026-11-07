package main

import (
	"net"
	"os"
)

func handleGet(conn net.Conn, filePath string, mimeType string) {

	// Read the requested file.
	readFile, err := os.ReadFile(filePath)
	if err != nil {
		if os.IsNotExist(err) {
			sendResponse(conn, 404, "text/plain", []byte("Not Found\n"))

		} else {
			sendResponse(conn, 400, "text/plain", []byte("Bad Request\n"))
		}
		return

	}
	sendResponse(conn, 200, mimeType, readFile)
}
