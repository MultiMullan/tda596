package main

import (
	"net"
	"os"
	"path/filepath"
)

func handlePost(conn net.Conn, filePath string, body []byte) {

	// 1. Find the directory containing the original file.
	dir := filepath.Dir(filePath)

	// 2. Create a temporary file in the same directory.
	tempFile, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		sendResponse(conn, 400, "text/plain", []byte("Bad Request\n"))
		return
	}

	// 3. Remove the temporary file if something goes wrong.
	tempPath := tempFile.Name()
	defer os.Remove(tempPath)

	// 4. Write the complete POST body to the temporary file.
	_, err = tempFile.Write(body)
	if err != nil {
		tempFile.Close()
		sendResponse(conn, 400, "text/plain", []byte("Bad Request\n"))
		return
	}

	// 5. Set file permissions.
	err = tempFile.Chmod(0644)
	if err != nil {
		tempFile.Close()
		sendResponse(conn, 400, "text/plain", []byte("Bad Request\n"))
		return
	}

	// 6. Close the temporary file.
	err = tempFile.Close()
	if err != nil {
		sendResponse(conn, 400, "text/plain", []byte("Bad Request\n"))
		return
	}

	// 7. Atomically replace the original file.
	err = os.Rename(tempPath, filePath)
	if err != nil {
		sendResponse(conn, 400, "text/plain", []byte("Bad Request\n"))
		return
	}

	// 8. Send success response.
	sendResponse(conn, 200, "text/plain", []byte("File saved successfully\n"))
}
