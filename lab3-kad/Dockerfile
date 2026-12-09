# Build stage: compile a static Linux binary.
# The `go` line in go.mod must not be newer than this image's Go (1.24), or the build stops.
FROM golang:1.24-alpine AS build
WORKDIR /src
COPY go.mod ./
RUN go mod download
COPY *.go ./
RUN CGO_ENABLED=0 go build -o /chord .

# Run stage: a tiny image with just the binary, running as a normal user.
FROM alpine:3.20
RUN adduser -D app
USER app
COPY --from=build /chord /usr/local/bin/chord
ENTRYPOINT ["chord"]
