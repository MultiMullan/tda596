# ---------- Stage 1: build ----------
# A full Go image, used only to compile. It is thrown away afterwards.
FROM golang:1.24-alpine AS build
WORKDIR /src

# Copy the module file first, then the code.
COPY go.mod ./
COPY *.go ./

# CGO_ENABLED=0 -> a fully static binary that needs nothing from the OS.
RUN CGO_ENABLED=0 go build -o http_server .

# ---------- Stage 2: run ----------
# A tiny image (~8 MB) that only contains the compiled binary.
FROM alpine:3.20

# Don't run the server as root inside the container.
RUN adduser -D -u 10001 app
WORKDIR /app
# The server creates www/ next to itself, so the app user must own /app.
RUN chown app /app

COPY --from=build /src/http_server .
USER app

# Documentation only: the port is still chosen with the argument below.
EXPOSE 8080

# `docker run <image>` -> ./http_server 8080
# `docker run <image> 9090` -> ./http_server 9090
ENTRYPOINT ["./http_server"]
CMD ["8080"]
