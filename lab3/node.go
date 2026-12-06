package main

import (
	"math/big"
	"sync"
	"time"
)

type NodeRef struct {
	Address string // IP:port
	ID      *big.Int
}

type Node struct {
	mu          sync.Mutex
	SelfRef     NodeRef
	Successors  []NodeRef         // Successors[0] is the immediate successor, Successors[1] is the successor of Successors[0], etc.
	Predecessor *NodeRef          // nil if no predecessor is known
	FingerTable []NodeRef         // 1-indexed like suggested. [1...m] [0] is never used
	next        int               // which finger fixFingers refreshes next. Lowercase because its never sent over RPC.
	r           int               // number of successors to maintain
	Files       map[string]string // map of filename to file content
}

type FindArgs struct{ ID *big.Int }
type FindReply struct {
	Found bool // true: Node is the owner of ID. false: ask Node next
	Node  NodeRef
}

type SuccReply struct{ List []NodeRef } // list of successors, in order. Empty if no successor is known.

type PredReply struct {
	Has  bool // false: predecessor is nil (gob cant send nil pointers directly)
	Node NodeRef
}

type NotifyReply struct{ Files map[string]string } // files to transfer to new predecessor
type StoreArgs struct {
	Name    string
	Content string
}                                      // name and content of file to store
type GetFileArgs struct{ Name string } // name of file to retrieve
type GetFileReply struct {
	Found   bool
	Content string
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

// closestPrecedingNode: the finger that gets closest to id WITHOUT passing it.
// Caller must already hold n.mu (FindSuccessor does), so do NOT lock in here.
func (n *Node) closestPrecedingNode(id *big.Int) NodeRef {

	best := n.SelfRef // if no finger is closer, return self

	for i := m; i >= 1; i-- { // check fingers in reverse order

		if between(n.FingerTable[i].ID, n.SelfRef.ID, id, false) {
			best = n.FingerTable[i]
			break
		}
	}

	for _, s := range n.Successors {
		if between(s.ID, best.ID, id, false) {
			best = s
		}
	}

	if best.Address == n.SelfRef.Address {
		return n.Successors[0]
	}

	return best
}

// GetSuccessors: "send me your successor list" (stabilize builds its own list from this)
func (n *Node) GetSuccessors(args *Empty, reply *SuccReply) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	reply.List = make([]NodeRef, len(n.Successors))
	copy(reply.List, n.Successors)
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
		reply.Node = n.closestPrecedingNode(args.ID)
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

// Store: "keepthis file" (called by storefile, on the owner)
func (n *Node) Store(args *StoreArgs, reply *Empty) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.Files[args.Name] = args.Content
	return nil
}

// GetFile: "do you have this file?" (called by lookup, on the owner)
func (n *Node) GetFile(args *GetFileArgs, reply *GetFileReply) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	content, ok := n.Files[args.Name]

	// Should i have a line for !ok? What should that look like?

	reply.Found = ok
	reply.Content = content
	return nil
}

// Notify: args thinks it might be our predecessor. If so, we update our predecessor pointer.
func (n *Node) Notify(args *NodeRef, reply *NotifyReply) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	if (n.Predecessor == nil) || (between(args.ID, n.Predecessor.ID, n.SelfRef.ID, false)) {
		oldPred := n.Predecessor
		reply.Files = make(map[string]string)
		var moved []string

		for name, content := range n.Files {
			key := hashString(name)
			give := (oldPred == nil && !between(key, args.ID, n.SelfRef.ID, true)) ||
				(oldPred != nil && between(key, oldPred.ID, args.ID, true))
			if give {
				reply.Files[name] = content
				moved = append(moved, name)
			}
		}

		p := *args
		n.Predecessor = &p

		if len(moved) > 0 {
			go func() {
				time.Sleep(keepCopyFor)
				n.dropIfNotMine(moved)
			}()
		}
	}
	return nil
}

const keepCopyFor = 5 * time.Second // seconds to keep a copy of a file after a handoff, in case the new owner is slow to store it
// dropIfNotMine: runs once, keepCopyFor after a handoff. Delete the copies i no longer own.
func (n *Node) dropIfNotMine(names []string) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.Predecessor == nil {
		return // no predecessor, so we are the only node in the network. Keep all files.
	}

	for _, name := range names {
		key := hashString(name)
		if !between(key, n.Predecessor.ID, n.SelfRef.ID, true) {
			delete(n.Files, name)
		}
	}
}
