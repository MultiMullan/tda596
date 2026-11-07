# HTTP Server in Go

## Introduction

This project is a simple HTTP server implemented in Go.

The server communicates with clients over TCP and supports GET and POST requests.

It can read, create and update files stored in the www directory.

## How to Run

Build the server:

    go build -o http_server .

Start the server:

    ./http_server 8080

## HTTP Methods

### GET

GET is used to request a file from the server.

Example:

    curl -i http://localhost:8080/test.txt

### POST

POST is used to send data to the server. The server saves the data in a file.

Example:

    curl -i -X POST http://localhost:8080/test.txt -d "Hello from POST"

Other HTTP methods return 501 Not Implemented.

## Concurrency

The server uses goroutines to handle multiple client connections concurrently.

A buffered channel limits the number of active handlers to 10.

## Atomic File Updates

POST requests write data to a temporary file first.

After the write is complete, the server uses os.Rename to replace the original file.

This prevents clients from reading partially written files during updates.

## Supported File Types

- HTML
- TXT
- GIF
- JPEG
- JPG
- CSS

## Error Handling

- 200 OK: Successful request
- 400 Bad Request: Invalid request or unsupported file type
- 404 Not Found: Requested file does not exist
- 501 Not Implemented: Unsupported HTTP method

## Testing

Run the automated tests:

    go test -v ./...

The tests check file paths, MIME types, unsupported extensions and path traversal.

The server was also tested manually using curl and netcat.
