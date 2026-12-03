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
	mu          sync.Mutex
	SelfRef     NodeRef
	Successors  []NodeRef // Successors[0] is the immediate successor, Successors[1] is the successor of Successors[0], etc.
	Predecessor *NodeRef  // nil if no predecessor is known
}

type FindArgs struct{ ID *big.Int }
type FindReply struct {
	Found bool // true: Node is the owner of ID. false: ask Node next
	Node  NodeRef
}

type PredReply struct {
	Has  bool // false: predecessor is nil (gob cant send nil pointers directly)
	Node NodeRef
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

// findSuccessor: one step of the iterative loop, using only local variables.
func (n *Node) FindSuccessor(args *FindArgs, reply *FindReply) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	succ := n.Successors[0]

	if between(args.ID, n.SelfRef.ID, succ.ID, true) {
		reply.Found = true
		reply.Node = succ

	} else {
		reply.Found = false
		//reply.Node = n.closestPrecedingNode(args.ID) commenting out for now, as we don't have this function implemented yet
		reply.Node = succ // temporary: just return the successor for now
	}
	return nil
}

// GetPredecessor: "Who do you think your predecessor is?", used with stabilize
func (n *Node) GetPredecessor(args *Empty, reply *PredReply) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.Predecessor == nil {
		reply.Has = false
	} else {
		reply.Has = true
		reply.Node = *n.Predecessor
	}
	return nil
}

// Notify: args thinks it might be our predecessor. If so, we update our predecessor pointer.
func (n *Node) Notify(args *NodeRef, reply *Empty) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	if (n.Predecessor == nil) || (between(args.ID, n.Predecessor.ID, n.SelfRef.ID, false)) {
		p := *args
		n.Predecessor = &p
	}
	return nil
}
