# HTTP Server and Pub/Sub Broker in Go

## Introduction

This project implements an HTTP server and a Publish/Subscribe (Pub/Sub) broker in Go.

The server communicates with clients over TCP and supports concurrent client connections using goroutines.

The server provides two main functionalities:

- A file server that supports GET and POST requests.
- A Pub/Sub broker that allows clients to subscribe to topics, publish messages and receive events.

## How to Run

Build the server:

```bash
go build -o http_server .
```

Start the server on port 8080:

```bash
./http_server 8080
```

## File Server

### GET

GET requests retrieve files from the `www` directory.

Example:

```bash
curl -i http://localhost:8080/test.txt
```

### POST

POST requests create or update files.

Example:

```bash
curl -i -X POST http://localhost:8080/test.txt -d "Hello from POST"
```

Other HTTP methods return `501 Not Implemented`.

## Pub/Sub API

The broker supports multiple topics and subscribers.

### Subscribe

Subscribe to a topic:

```bash
curl -i -X POST "http://localhost:8080/subscribe?topic=sports"
```

The server returns `201 Created` with a subscriber ID:

```json
{"id":1}
```

### Publish

Publish a message to a topic:

```bash
curl -i -X POST "http://localhost:8080/publish?topic=sports" -d "Goal!"
```

The message is delivered to subscribers of that topic.

### Receive events

Use the subscriber ID to receive messages:

```bash
curl -i "http://localhost:8080/events?topic=sports&id=1"
```

The server uses long polling. The request waits for a message for up to 30 seconds.

- `200 OK`: A message was received.
- `204 No Content`: No message arrived before timeout.
- `404 Not Found`: The subscriber does not exist or has unsubscribed.

### Unsubscribe

Unsubscribe using the topic and subscriber ID:

```bash
curl -i -X POST "http://localhost:8080/unsubscribe?topic=sports&id=1"
```

The server returns `200 OK` when the subscriber is successfully removed.

## Concurrency

The server uses goroutines to handle client connections concurrently.

A buffered channel limits the number of active client handlers to 10.

The broker uses a mutex to protect shared state when multiple publishers and subscribers operate concurrently.

Each subscriber has a buffered message channel with a capacity of 10. Publishing does not block when a subscriber's queue is full; the message is skipped for that subscriber.

## Atomic File Updates

POST requests write data to a temporary file first.

After the write is complete, the server uses `os.Rename` to replace the original file.

This prevents clients from reading partially written files during updates.

## Error Handling

- `200 OK`: Successful request.
- `201 Created`: Subscriber successfully created.
- `204 No Content`: Long-polling timeout.
- `400 Bad Request`: Invalid request.
- `404 Not Found`: Resource or subscriber not found.
- `501 Not Implemented`: Unsupported HTTP method.
- `500 Internal Server Error`: Internal server error.

## Testing

Run the tests:

```bash
go test -count=1 ./...
```

Run the race detector:

```bash
go test -race -count=1 ./...
```

The tests include concurrent publishing and verify message sequence numbers and delivery order.
