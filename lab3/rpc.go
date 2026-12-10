package main

import (
	"fmt"
	"net"
	"net/http"
	"net/rpc"
	"time"
)

// call runs method on the node at address. An error usually means it is dead.
func call(address string, method string, request interface{}, reply interface{}) error {

	done := make(chan error, 1)
	go func() {

		listener, err := rpc.DialHTTP("tcp", address)
		if err != nil {
			done <- fmt.Errorf("could not connect to %s: %v", address, err)
			return
		}
		defer listener.Close()
		done <- listener.Call(method, request, reply)
		
	}()
	select {
	case err := <-done:
		return err
	case <-time.After(2 * time.Second):
		return fmt.Errorf("%s did not answer in time", address)
	}

}

// listen registers the RPC methods and serves them in the background.
func (n *Node) listen() error {
	if err := rpc.Register(n); err != nil {
		return err
	}
	rpc.HandleHTTP()

	l, err := net.Listen("tcp", n.SelfRef.Address)
	if err != nil {
		return err
	}

	go http.Serve(l, nil)
	return nil
}

// Ping (RPC): if the node is alive.
func (n *Node) Ping(args *PingArgs, reply *PingReply) error {

	if args == nil || args.Sender.ID == nil {
		reply.Alive = false
		return nil
	}
	n.updateBucket(&args.Sender)
	reply.Responder = n.SelfRef
	reply.Alive = true
	return nil
	
}

// Store (RPC): saves a file on this node.
func (n *Node) Store(args *StoreArgs, reply *bool) error {

	n.mu.Lock()
	if n.Files == nil {
		n.Files = make(map[string]string)
	}

	n.Files[args.Name] = args.Content
	n.mu.Unlock()
	n.updateBucket(&args.Sender)
	*reply = true
	return nil
}


// GetFile (RPC): returns a stored file, or an error if missing.
func (n *Node) GetFile(args *string, reply *string) error {

	n.mu.Lock()
	defer n.mu.Unlock()

	content, ok := n.Files[*args]
	if !ok {
		return fmt.Errorf("file %s not found", *args)
	}
	*reply = content
	return nil
}

