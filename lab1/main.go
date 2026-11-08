package main

import (
	"fmt"
	"net"
	"os"
	"strconv"
)

const maxClients = 10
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
			return
		}

		// Put one token in the channel. If all 10 spots are full,
		// this line waits until a spot frees up. That’s how the main function waits.
		slots <- struct{}{}

		// here fill in the first 10 clients.
		// when one finishes, its slot is freed and the next client fills it.
		go func(c net.Conn) {
			defer func() {
				<-slots
			}()

			handleConnection(c)
		}(conn)

	}

}
