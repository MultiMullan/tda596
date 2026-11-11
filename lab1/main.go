package main

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"time"
)

const maxClients = 10
const ioTimeout = 10 * time.Second // Deadline for reading the request and for each response write.
var broker = NewBroker()

func main() {

	// read the port here
	if len(os.Args) < 2 {
		fmt.Println("usage: ./http_server <port>")
		os.Exit(1)
	}
	port := os.Args[1]
	// convert string to intger
	portNumber, err := strconv.Atoi(port)
	if err != nil {
		fmt.Println("invalid port number")
		os.Exit(1)
	}
	// check if the portNummber in the range 16bit
	if portNumber < 1 || portNumber > 65535 {
		fmt.Println("port is invalid, it must be between 1 and 65535")
		os.Exit(1)
	}
	fmt.Println(portNumber)

	// Create the www folder if it doesn't exists, so a missing file gives a 404 error instead of 400.
	if err := os.MkdirAll(rootDir, 0755); err != nil {
		fmt.Println("Failed to create www directory:", err)
		os.Exit(1)
	}

	// create a tcp Listener
	listener, err := net.Listen("tcp", ":"+port)
	if err != nil {
		fmt.Println("The server is not able to start a server.")
		os.Exit(1)
	}
	// close the lisener when program finishes
	defer listener.Close()
	fmt.Println(listener.Addr())

	// create 10 table is just an empty token
	slots := make(chan struct{}, maxClients)

	// infinite loop: a server should running and wait for clints
	for {

		conn, err := listener.Accept()
		if err != nil {
			fmt.Println("Failed to accept connection:", err)
			time.Sleep(100 * time.Millisecond) // Wait a bit before retrying
			continue
		}

		// Put one token in the channel. If all 10 spots are full,
		// this line waits until a spot frees up. That’s how the main function waits.
		slots <- struct{}{}

		// here fill in the first 10 clients.
		// when one finishes, its slot is freed and the next client fills it.
		go func(c net.Conn) {
			released := false
			release := func() {
				if !released {
					released = true
					<-slots // Remove a token from the channel to free up a slot.
				}
			}
			defer release() // Ensure the slot is released when the goroutine exits.
			handleConnection(c, release)

		}(conn)
	}
}
