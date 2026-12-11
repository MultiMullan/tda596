# Build stage: compile a static Linux binary.
# GOTOOLCHAIN=auto: if go.mod asks for a newer Go than this image has (go.mod says 1.26.8),
# Go downloads the right version by itself instead of stopping.
FROM golang:1.26-alpine AS build
ENV GOTOOLCHAIN=auto
WORKDIR /src
COPY go.mod ./
RUN go mod download
COPY *.go ./
RUN CGO_ENABLED=0 go build -o /kad .

# Run stage: a tiny image with just the binary, running as a normal user (uid 1000,
# the same as ec2-user, so it can read and write the mounted ~/files folder).
FROM alpine:3.20
RUN adduser -D -u 1000 app
USER app
WORKDIR /files
COPY --from=build /kad /usr/local/bin/kad
ENTRYPOINT ["kad"]
