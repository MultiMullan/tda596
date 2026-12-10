// chord.go: node state, helpers and the Chord algorithm.
package main

import (
	"crypto/sha1"
	"errors"
	"fmt"
	"math/big"
	"sync"
	"time"
)

// Information needed to indentify and contact a Chord node
type NodeRef struct {
	// Concatenation of ip and port: "<IP>:<Port>"
	Address string
	ID      *big.Int
}

// The state of a Chord node
type Node struct {
	SelfRef     NodeRef
	Successors  []NodeRef
	Predecessor *NodeRef
	FingerTable []NodeRef

	Files      map[string]string
	R          int
	NextFinger int
	BackFiles   map[string]string
	mu         sync.Mutex
}

type FindSuccessorArgs struct {
	ID *big.Int
}

type FindSuccessorReply struct {
	Found bool
	Next  NodeRef
}

type StoreArgs struct {
	Name    string
	Content string
}

const M = 160

func hashString(input string) *big.Int {
	hasher := sha1.New()
	hasher.Write([]byte(input))
	return new(big.Int).SetBytes(hasher.Sum(nil))
}

func between(value, start, end *big.Int, inclusive bool) bool {
	if end.Cmp(start) > 0 {
		return (start.Cmp(value) < 0 && value.Cmp(end) < 0) || (inclusive && value.Cmp(end) == 0)
	} else {
		return start.Cmp(value) < 0 || value.Cmp(end) < 0 || (inclusive && value.Cmp(end) == 0)
	}
}

var two = big.NewInt(2)
var hashMod = new(big.Int).Exp(two, big.NewInt(M), nil)

func jump(id *big.Int, fingerEntry int) *big.Int {
	fingerEntryMinus1 := big.NewInt(int64(fingerEntry) - 1)
	jump := new(big.Int).Exp(two, fingerEntryMinus1, nil)
	sum := new(big.Int).Add(id, jump)

	return new(big.Int).Mod(sum, hashMod)
}

// NewNode builds a node from the flags. ID = -i (hex) or SHA-1("ip:port").
func NewNode(cfg Config) (*Node, error) {

	address := fmt.Sprintf("%s:%d", cfg.IP, cfg.Port)

	var id *big.Int
	if cfg.ID == "" {
		id = hashString(address)
	} else {
		parsed, ok := new(big.Int).SetString(cfg.ID, 16)
		if !ok {
			return nil, fmt.Errorf("-i %q is not a valid hex ID", cfg.ID)
		}
		id = parsed
	}
	n := &Node{
		SelfRef: NodeRef{Address: address, ID: id},
		R:       cfg.R,
		Files:   make(map[string]string),
		// created a backup file
		BackFiles: make(map[string]string),
	}
	return n, nil

}

// new ring: everything points to self
// create starts a new ring: everything points to this node.
func (n *Node) create() {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.Predecessor = nil

	n.Successors = make([]NodeRef, n.R)
	for i := 0; i < n.R; i++ {
		n.Successors[i] = n.SelfRef
	}
	n.FingerTable = make([]NodeRef, M+1)
	for i := 1; i < M+1; i++ {
		n.FingerTable[i] = n.SelfRef
	}
}

// join ring through node at --ja:--jp
// join a Chord ring containing node n′.
// join enters a ring via address, then takes over files that now belong to us.
func (n *Node) join(address string) error {

	succ, _, _, err := find(n.SelfRef.ID, address)
	if err != nil {
		return err
	}
	n.mu.Lock()
	n.Predecessor = nil

	n.Successors = make([]NodeRef, n.R)
	for i := 0; i < n.R; i++ {
		n.Successors[i] = succ
	}

	n.FingerTable = make([]NodeRef, M+1)
	for i := 1; i < M+1; i++ {
		n.FingerTable[i] = succ
	}
	n.mu.Unlock()

	var files map[string]string
	if err := call(succ.Address, "Node.TransferFiles", &n.SelfRef, &files); err != nil {
		return err
	}
	n.mu.Lock()
	for name, content := range files {
		n.Files[name] = content
	}
	n.mu.Unlock()
	return nil

}

// called periodically. verifies n’s immediate
// successor, and tells the successor about n

// stabilize (every --ts): fix the successor, notify it, refresh the successor list.
// A dead successor is dropped and the next one in the list is used.
func (n *Node) stabilize() {

	n.mu.Lock()
	succ := n.Successors[0]
	self := n.SelfRef
	n.mu.Unlock()

	var reply NodeRef
	var args bool
	if err := call(succ.Address, "Node.GetPredecessor", &args, &reply); err != nil {

		n.mu.Lock()
		if len(n.Successors) > 0 {
			n.Successors = n.Successors[1:]
		}
		if len(n.Successors) == 0 {
			n.Successors = append(n.Successors, n.SelfRef)
		}

		n.FingerTable[1] = n.Successors[0]
		n.mu.Unlock()
		return
	}
	if reply.Address != "" && between(reply.ID, self.ID, succ.ID, false) {
		succ = reply
		n.mu.Lock()
		n.Successors[0] = succ
		n.FingerTable[1] = succ
		n.mu.Unlock()
	}
	if err := call(succ.Address, "Node.Notify", &self, &args); err != nil {
		return
	}
	var succList []NodeRef
	if err := call(succ.Address, "Node.GetSuccessors", &args, &succList); err != nil {
		return
	}

	// build a new list
	newList := []NodeRef{succ}
	if len(succList) > n.R-1 {
		succList = succList[:n.R-1]
	}
	for i := 0; i < len(succList); i++ {
		newList = append(newList, succList[i])
	}
	n.mu.Lock()
	n.Successors = newList
	n.mu.Unlock()

}

// called periodically. refreshes finger table entries.
// next stores the index of the next finger to fix.
// fix_fingers (every --tff): refresh one finger; NextFinger cycles 1..M.
func (n *Node) fix_fingers() {

	n.mu.Lock()
	n.NextFinger++
	if n.NextFinger > M {
		n.NextFinger = 1
	}
	i := n.NextFinger
	self := n.SelfRef
	n.mu.Unlock()

	target := jump(self.ID, i)
	succ, _, _, err := find(target, self.Address)
	if err != nil {
		return
	}

	n.mu.Lock()
	n.FingerTable[i] = succ
	n.mu.Unlock()
}

// called periodically. checks whether predecessor has failed.
// check_predecessor (every --tcp): clear the predecessor if it does not answer.
func (n *Node) check_predecessor() {

	n.mu.Lock()
	pred := n.Predecessor
	n.mu.Unlock()
	if pred == nil {
		return
	}

	var args bool
	var reply bool
	if err := call(pred.Address, "Node.Ping", &args, &reply); err != nil {
		n.mu.Lock()
		n.Predecessor = nil
		n.mu.Unlock()
	}
}

 
// best finger before id
// closestPrecedingNode: the farthest finger that is still before id.
func (n *Node) closestPrecedingNode(id *big.Int) NodeRef {
 
	// copy state, then check liveness without holding the lock
	n.mu.Lock()
	self := n.SelfRef
	fingers := make([]NodeRef, len(n.FingerTable))
	copy(fingers, n.FingerTable)
	succs := make([]NodeRef, len(n.Successors))
	copy(succs, n.Successors)
	n.mu.Unlock()
 
	// candidates: fingers from far to near, then the successor list
	candidates := []NodeRef{}
	for i := M; i > 0; i-- {
		candidates = append(candidates, fingers[i])
	}
	for i := len(succs) - 1; i >= 0; i-- {
		candidates = append(candidates, succs[i])
	}
 
	tried := map[string]bool{}
	for _, c := range candidates {
		if tried[c.Address] || !between(c.ID, self.ID, id, false) {
			continue
		}
		tried[c.Address] = true
		var a, r bool
		if call(c.Address, "Node.Ping", &a, &r) == nil {
			return c
		}
		// skip dead fingers; fix_fingers will replace them
	}
	// no live candidate: fall back to the first live successor
	for _, s := range succs {
		var a, r bool
		if s.Address == self.Address || call(s.Address, "Node.Ping", &a, &r) == nil {
			return s
		}
	}
	return self
}
 

// iterative lookup loop (maxSteps)
// find returns the successor of id by asking nodes one by one (iterative).
func find(id *big.Int, start string) (NodeRef, int, time.Duration, error) {

	startTime := time.Now()
	args := FindSuccessorArgs{ID: id}

	found, nextNode := false, NodeRef{Address: start}
	i := 0
	for !found && i < M {
		reply := FindSuccessorReply{}
		if err := call(nextNode.Address, "Node.FindSuccessor", &args, &reply); err != nil {
			return NodeRef{}, i, time.Since(startTime), err

		}
		
		found, nextNode = reply.Found, reply.Next
		i += 1

	}
	elapsed := time.Since(startTime)
	if found {
		return nextNode, i, elapsed, nil
	}
	return NodeRef{}, i, elapsed, errors.New("could not find the successor")
}
