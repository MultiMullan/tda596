package main

import (
	"net"
	"net/rpc"
	"time"
)

const callTimeout = 2 * time.Second

// startServer makes n's RPC methods callable over TCP on address.
// It returns right away, the serving happens in a background goroutine.
func startServer(n *Node, address string) error {

	server := rpc.NewServer()
	err := server.Register(n)

	if err != nil {
		return err
	}

	l, err := net.Listen("tcp", address)

	if err != nil {
		return err
	}

	go server.Accept(l) // serve in background
	return nil
}

// call runs method (e.g. "Node.Ping") on the node at address and fills in reply.
// One fresh connection per call; it is closed when the call is done.
func call(address, method string, args any, reply any) error {
	conn, err := net.DialTimeout("tcp", address, callTimeout)

	if err != nil {
		return err
	}

	conn.SetDeadline(time.Now().Add(callTimeout))
	client := rpc.NewClient(conn)
	defer client.Close()

	return client.Call(method, args, reply)
}
