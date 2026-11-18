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
### DELETE

DELETE requests are not supported by the server. Any DELETE request returns `501 Not Implemented`.

Test using curl:

```bash
curl -i -X DELETE http://localhost:8080/test.txt
```
### Pub/Sub API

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

Long polls return their slot before they wait meaning the server has a slot it can use to serve another connection.

We set read/write deadlines as well so an attacker can't establish 10 connections and then just idle and freeze the server. However, the attacker could establish 10 connections 10 seconds at a time so it doesn't prevent it but rather limit it.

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

## Docker

To run the app in Docker you can use

```bash
docker build -t lab1-http-server .
```

And then

```bash
docker run -p 8080:8080 lab1-http-server
```

You can also run some tests in Docker

```bash
./docker-test.sh
```

The test includes a long polling and timeout test so you can add the --quick flag to skip these tests.

## Limitations

There are some aspects of the server that could be limitations. 
- Currently there is no upload size limit because it wasn't required in the specifications. A limit would also cap memory use, since bodies are read fully into memory.
- There is also a single 10-second deadline that can cut off very slow big uploads. 10 seconds is quite a long time in this scenario and its deliberate to cut it off so that a malicious user can't hold a token for a very long time with a slow upload.
Especially in conjunction with the no upload file size limit, an attacker could launch 10 super big and slow uploads and essentially "hold the server hostage" if this deadline didn't exist.
- The publish method also loops over every subscriber while holding the lock. For this lab it won't be an issue but if a topic would scale a lot and reach say 1 000 000 subscribers this loop would start to take time and would have to be revisited.
- There is also an issue where you can have subscribers who never unsubscribe, like a client that crashes or just disappers. They stay forever and could end up taking unecessary memory from the server.
- While there are currently only 10 slots available the number of long polls has no limit. It releases back the slot while it waits. If an attacker makes enough long polls that wait and keeps the connection open the OS could run out of file descriptors causing Accept() to no longer accept new connections.


# AWS EC2 Deployment Commands

## 1. Update and install Docker

```bash
sudo yum update -y
sudo yum install docker -y
```

## 2. Start and enable Docker

```bash
sudo systemctl start docker
sudo systemctl enable docker
```

## 3. Check Docker installation

```bash
sudo docker --version
```

## 4. Download Docker image from Docker Hub

```bash
sudo docker pull <user>/lab1-http-server:v1
```

## 5. Check downloaded images

```bash
sudo docker images
```

## 6. Run the container

```bash
sudo docker run -d \
  --name lab1-server \
  -p 8080:8080 \
  <user>/lab1-http-server:v1
```

## 7. Check running containers

```bash
sudo docker ps
```

## 8. Check container logs

```bash
sudo docker logs lab1-server
```

## 9. Test HTTP requests

### GET

```bash
curl -i http://localhost:8080
curl -i http://localhost:8080/test.txt
```

### POST

```bash
curl -i -X POST http://localhost:8080/test.txt -d "Hello from AWS"
```

### PUT

```bash
curl -i -X PUT http://localhost:8080/test.txt
```

### DELETE

```bash
curl -i -X DELETE http://localhost:8080/test.txt
```

## 10. Check all containers

```bash
sudo docker ps -a
```

## 11. Stop the container

```bash
sudo docker stop lab1-server
```

## 12. Restart the container

```bash
sudo docker start lab1-server
```

## 13. Remove the container (optional)

```bash
sudo docker stop lab1-server
sudo docker rm lab1-server
```

## 14. Access the server externally

```bash
curl -i http://YOUR_PUBLIC_IP:8080/test.txt
```

Replace `YOUR_PUBLIC_IP` with your EC2 Public IPv4 address.

**Note:** Allow inbound TCP traffic on port 8080 in the EC2 Security Group.
