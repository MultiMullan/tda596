package main

import (
	"fmt"
	"math/big"
	"os"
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
	Successors  []NodeRef           // Successors[0] is the immediate successor, Successors[1] is the successor of Successors[0], etc.
	Predecessor *NodeRef            // nil if no predecessor is known
	FingerTable []NodeRef           // 1-indexed like suggested. [1...m] [0] is never used
	next        int                 // which finger fixFingers refreshes next. Lowercase because its never sent over RPC.
	r           int                 // number of successors to maintain
	Files       map[string]FileCopy // map of filename to file content
	ts          time.Duration       // stabilize period, used for the lease length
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

type FileCopy struct {
	Content string
	Expires time.Time // only matters for files this node does NOT own.
}

type ReplicateArgs struct{ Files map[string]string }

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
	n.Files[args.Name] = FileCopy{Content: args.Content} // Mine: no lease needed.
	targets := n.replicaTargets()                        // get a copy of the targets while holding the lock
	n.mu.Unlock()

	for _, target := range targets {
		var r Empty
		err := call(target.Address, "Node.Replicate", &ReplicateArgs{Files: map[string]string{args.Name: args.Content}}, &r)
		if err != nil {
			os.Stderr.WriteString(fmt.Sprintf("store: failed to replicate %s to %s: %v\n", args.Name, target.Address, err))
		}
	}
	return nil
}

// GetFile: "do you have this file?" (called by lookup, on the owner)
func (n *Node) GetFile(args *GetFileArgs, reply *GetFileReply) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	file, ok := n.Files[args.Name]

	reply.Found = ok
	reply.Content = file.Content
	return nil
}

// Notify: args thinks it might be our predecessor. If so, we update our predecessor pointer.
func (n *Node) Notify(args *NodeRef, reply *NotifyReply) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	if (n.Predecessor == nil) || (between(args.ID, n.Predecessor.ID, n.SelfRef.ID, false)) {
		oldPred := n.Predecessor
		reply.Files = make(map[string]string)

		for name, file := range n.Files {
			key := hashString(name)
			give := (oldPred == nil && !between(key, args.ID, n.SelfRef.ID, true)) ||
				(oldPred != nil && between(key, oldPred.ID, args.ID, true))
			if give {
				reply.Files[name] = file.Content
				file.Expires = time.Now().Add(n.lease())
				n.Files[name] = file
			}
		}

		p := *args
		n.Predecessor = &p

	}
	return nil
}

func (n *Node) lease() time.Duration { return 3 * n.ts }

// owns: Is key in (pred, self]? Called holds n.mu. Unknown pred -> false.
func (n *Node) owns(key *big.Int) bool {

	if n.Predecessor == nil {
		return false
	}

	return between(key, n.Predecessor.ID, n.SelfRef.ID, true)
}

// replicaTargets: My successors, minus myself and duplicates (small riings with repeat nodes). Called holds n.mu.
func (n *Node) replicaTargets() []NodeRef {

	var out []NodeRef
	seen := map[string]bool{n.SelfRef.Address: true} // a map used as a set; myself counts as already seen.
	for _, s := range n.Successors {
		if !seen[s.Address] {
			seen[s.Address] = true
			out = append(out, s)
		}
	}
	return out
}

// Replicate: "Keep these copies for me". Every push renews lease.
func (n *Node) Replicate(args *ReplicateArgs, reply *Empty) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	for name, content := range args.Files {
		n.Files[name] = FileCopy{Content: content, Expires: time.Now().Add(n.lease())}
	}

	return nil
}
