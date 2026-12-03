package main

import (
	"math/big"
	"sync"
)

type NodeRef struct {
	Address string // IP:port
	ID      *big.Int
}

type Node struct {
	mu      sync.Mutex
	SelfRef NodeRef
}

// Empty: argument type for RPCs that need no input.
type Empty struct{}

// Ping answers "are, you alive, and who are you?" with a nodes SelfRef.
func (n *Node) Ping(args *Empty, reply *NodeRef) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	*reply = n.SelfRef
	return nil
}
