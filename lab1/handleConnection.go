package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"
)

func handleConnection(conn net.Conn, release func()) {

	defer conn.Close()

	// create a bufio.reader from the client connection
	reader := bufio.NewReader(conn)

	// Idle or slow clients cant hold a slot forever
	conn.SetReadDeadline(time.Now().Add(ioTimeout))

	// Parse the http request
	request, err := http.ReadRequest(reader)
	if err != nil {
		fmt.Println("faild to parse request")
		sendResponse(conn, 400, "text/plain", []byte("Bad Request\n"))
		return
	}
	// close the body when finished
	defer request.Body.Close()

	fmt.Println("Method:", request.Method)
	fmt.Println("Path:  ", request.URL.Path)

	switch request.Method {

	case http.MethodGet:
		fmt.Println("GET request received")

		switch request.URL.Path {
		case "/events":

			topic := request.URL.Query().Get("topic")
			topic = strings.TrimSpace(topic)
			if topic == "" {
				sendResponse(conn, 400, "text/plain", []byte("Bad Request\n"))
				return
			}
			idString := request.URL.Query().Get("id")
			idInt, err := strconv.Atoi(idString)
			if idString == "" || err != nil || idInt <= 0 {
				sendResponse(conn, 400, "text/plain", []byte("Bad Request\n"))
				return

			}

			if !broker.HasSubscriber(topic, idInt) {
				sendResponse(conn, 404, "text/plain", []byte("Not Found\n"))
				return
			}
			// Wait for a message, with a 30-second timeout
			// Wait for a message, unsubscribe notification, or timeout.
			release() // Release the slot before waiting for a message
			message, received, unsubscribed := broker.ReceiveWithTimeout(idInt, 30*time.Second)

			if unsubscribed {
				sendResponse(conn, 404, "text/plain", []byte("Not Found\n"))
				return
			}

			if !received {
				sendResponse(conn, 204, "text/plain", nil)
				return
			}

			// Return received message
			response := struct {
				Sequence int    `json:"sequence"`
				Body     string `json:"body"`
			}{
				Sequence: message.Sequence,
				Body:     message.Body,
			}

			jsonData, err := json.Marshal(response)
			if err != nil {
				sendResponse(conn, 500, "text/plain", []byte("Internal Server Error\n"))
				return
			}

			sendResponse(conn, 200, "application/json", jsonData)
			return

		case "/subscribe", "/unsubscribe", "/publish": // Broker endpoints should not be accessed with GET
			sendResponse(conn, 501, "text/plain", []byte("Not Implemented\n"))
			return

		default:
			filePath, mimeType, err := getFilePath(request.URL.Path)
			if err != nil {
				sendResponse(conn, 400, "text/plain", []byte("Bad Request\n"))
				return
			}

			handleGet(conn, filePath, mimeType)
			return

		}

	case http.MethodPost:
		fmt.Println("POST request received")

		switch request.URL.Path {
		// Handle subscription
		case "/subscribe":
			topic := request.URL.Query().Get("topic")
			topic = strings.TrimSpace(topic)

			sub := broker.Subscribe(topic)
			if sub == nil {
				sendResponse(conn, 400, "text/plain", []byte("Bad Request\n"))
				return
			}

			response := struct {
				ID int `json:"id"`
			}{
				ID: sub.subId,
			}

			jsonData, err := json.Marshal(response)
			if err != nil {
				sendResponse(conn, 500, "text/plain", []byte("Internal Server Error\n"))
				return
			}

			sendResponse(conn, 201, "application/json", jsonData)
			return

		case "/unsubscribe":
			// Handle unsubscription
			topic := request.URL.Query().Get("topic")
			topic = strings.TrimSpace(topic)

			if topic == "" {
				sendResponse(conn, 400, "text/plain", []byte("Bad Request\n"))
				return
			}

			idString := request.URL.Query().Get("id")
			idInt, err := strconv.Atoi(idString)
			if idString == "" || err != nil || idInt <= 0 {
				sendResponse(conn, 400, "text/plain", []byte("Bad Request\n"))
				return

			}
			success := broker.Unsubscribe(topic, idInt)
			if !success {
				sendResponse(conn, 404, "text/plain", []byte("Not Found\n"))
				return
			}
			sendResponse(conn, 200, "text/plain", []byte("Unsubscribed successfully\n"))
			return

		case "/publish":
			// Handle publishing
			topic := request.URL.Query().Get("topic")
			topic = strings.TrimSpace(topic)

			if topic == "" {
				sendResponse(conn, 400, "text/plain", []byte("Bad Request\n"))
				return
			}
			body, err := io.ReadAll(request.Body)
			if err != nil {
				sendResponse(conn, 400, "text/plain", []byte("Bad Request\n"))
				return
			}

			if len(strings.TrimSpace(string(body))) == 0 {
				sendResponse(conn, 400, "text/plain", []byte("Bad Request\n"))
				return
			}
			broker.Publish(topic, string(body))
			sendResponse(conn, 200, "text/plain", []byte("Message published successfully\n"))
			return

		case "/events":
			sendResponse(conn, 501, "text/plain", []byte("Not Implemented\n"))
			return

		default:
			// Existing file-server POST handling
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
			return
		}

	default:
		fmt.Println("Unsupported HTTP method")
		sendResponse(conn, 501, "text/plain", []byte("Not Implemented\n"))
		return
	}

}
