package main

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"net/http"
)

func handleConnection(conn net.Conn) {

	defer conn.Close()

	// create a bufio.reader from the client connection
	reader := bufio.NewReader(conn)

	// Parse the http request
	request, err := http.ReadRequest(reader)
	if err != nil {
		fmt.Println("faild to parse request")
		sendResponse(conn, 400, "text/plain", []byte("Bad Request\n"))
		return
	}
	// close the body when finished
	defer request.Body.Close()

	//HTTP method
	fmt.Println("Method:", request.Method)

	// 5. Requested URL/path
	fmt.Println("Path:  ", request.URL.Path)

	switch request.Method {

	case http.MethodGet:
		fmt.Println("GET request received")
		filePath, mimeType, err := getFilePath(request.URL.Path)
		if err != nil {
			sendResponse(conn, 400, "text/plain", []byte("Bad Request\n"))
			return
		}
		handleGet(conn, filePath, mimeType)

	case http.MethodPost:
		fmt.Println("POST request received")

		filePath, _, err := getFilePath(request.URL.Path)

		if err != nil {
			sendResponse(conn, 400, "text/plain", []byte("Bad Request\n"))
			return
		}

		body, err := io.ReadAll(request.Body)

		if err != nil {
			sendResponse(conn, 400, "text/plain", []byte("Bad Request\n"))
			return
		}

		handlePost(conn, filePath, body)
	default:
		fmt.Println("Unsupported HTTP method")
		sendResponse(conn, 501, "text/plain", []byte("Not Implemented\n"))
		return
	}
	// Headers
	for name, values := range request.Header {
		for _, v := range values {
			fmt.Printf("Header: %s: %s\n", name, v)
		}
	}

}
