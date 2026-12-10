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

// one step: found? or next node to ask
// FindSuccessor (RPC): one lookup step.
func (n *Node) FindSuccessor(args *FindSuccessorArgs, reply *FindSuccessorReply) error {

	n.mu.Lock()
	succ := n.Successors[0]
	self := n.SelfRef.ID
	n.mu.Unlock()
	if between(args.ID, self, succ.ID, true) {
		reply.Found = true
		reply.Next = succ
		return nil
	}
	reply.Found = false
	reply.Next = n.closestPrecedingNode(args.ID)
	return nil
}

// n′ thinks it might be our predecessor
// Notify (RPC): accept the caller as predecessor if it is closer.
func (n *Node) Notify(args *NodeRef, reply *bool) error {

	candidate := *args
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.Predecessor == nil || between(candidate.ID, n.Predecessor.ID, n.SelfRef.ID, false) {
		n.Predecessor = &candidate
	}
	return nil
}

// GetSuccessors (RPC): returns a copy of the successor list.
func (n *Node) GetSuccessors(args *bool, reply *[]NodeRef) error {

	n.mu.Lock()
	defer n.mu.Unlock()

	list := make([]NodeRef, len(n.Successors))
	copy(list, n.Successors)
	*reply = list
	return nil

}

// RPC: another node asks "who is your predecessor?"
// GetPredecessor (RPC): returns the predecessor, or an empty NodeRef.
func (n *Node) GetPredecessor(args *bool, reply *NodeRef) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.Predecessor != nil {
		*reply = *n.Predecessor
	}
	return nil
}

// Ping (RPC): if this call succeeds, the node is alive.
func (n *Node) Ping(args *bool, reply *bool) error {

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
	*reply = true
	return nil
}

// Store (RPC): saves a file on the successor.
func (n *Node) StoreBackup(args *StoreArgs, reply *bool) error {

	n.mu.Lock()
	if n.BackFiles == nil {
		n.BackFiles = make(map[string]string)
	}
	n.BackFiles[args.Name] = args.Content
	n.mu.Unlock()
	return nil
}

// GetFile (RPC): returns a stored file, or an error if missing.
func (n *Node) GetFile(args *string, reply *string) error {

	n.mu.Lock()
	defer n.mu.Unlock()

	content, ok := n.Files[*args]
	if ok {
		*reply = content
		return nil
	}
	if !ok {
		backContent, ok := n.BackFiles[*args]
		if ok {
			*reply = backContent
			return nil
		}
		return fmt.Errorf("file %s not found", *args)
	}
	return fmt.Errorf("file %s not found", *args)
}

// TransferFiles (RPC): give a newly joined node the files whose keys are now its.
func (n *Node) TransferFiles(args *NodeRef, reply *map[string]string) error {

	n.mu.Lock()
	defer n.mu.Unlock()
	give := make(map[string]string)
	for name, content := range n.Files {

		key := hashString(name)
		if !between(key, args.ID, n.SelfRef.ID, true) {

			give[name] = content
			delete(n.Files, name)
		}
	}
	*reply = give
	return nil

}

// If a node fails, its successor is promoted to become the new owner. 
// It then retrieves the file from the backup and stores it locally."
func (n *Node) promoteBackups() {

	n.mu.Lock()
	defer n.mu.Unlock()

	if n.Predecessor == nil {
		return
	}
	for name, content := range n.BackFiles {
		key := hashString(name)
		if between(key, n.Predecessor.ID, n.SelfRef.ID, true) {
			n.Files[name] = content
			delete(n.BackFiles, name)
		}
	}
	return
	
}
