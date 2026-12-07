package main

import (
	"fmt"
	"math/big"
	"os"
	"time"
)

const maxSteps = 32 // succesors only = up to N hops

// If inclusive is true, it tests if value is in (start,end], and otherwise it tests if it is in (start, end).
func between(value, start, end *big.Int, inclusive bool) bool {
	if end.Cmp(start) > 0 {
		return (start.Cmp(value) < 0 && value.Cmp(end) < 0) || (inclusive && value.Cmp(end) == 0)
	} else {
		return start.Cmp(value) < 0 || value.Cmp(end) < 0 || (inclusive && value.Cmp(end) == 0)
	}
}

func (n *Node) create(r int) {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.Successors = make([]NodeRef, r)
	n.FingerTable = make([]NodeRef, m+1) // 1-indexed, so we need m+1 entries
	n.Predecessor = nil
	n.r = r
	n.Files = make(map[string]FileCopy)

	for i := 0; i < r; i++ {
		n.Successors[i] = n.SelfRef
	}

	for i := 0; i <= m; i++ {
		n.FingerTable[i] = n.SelfRef
	}
}

// join: enter the ring that the node at joinAddr is part of.
func (n *Node) join(joinAddr string, r int) error {

	succ, err := n.find(n.SelfRef.ID, NodeRef{Address: joinAddr})
	if err != nil {
		return err
	}

	n.mu.Lock()
	n.Predecessor = nil
	n.Successors = make([]NodeRef, r)
	n.r = r
	n.FingerTable = make([]NodeRef, m+1) // 1-indexed, so we need m+1 entries
	n.Files = make(map[string]FileCopy)

	for i := 0; i < r; i++ {
		n.Successors[i] = succ
	}

	for i := 0; i <= m; i++ {
		n.FingerTable[i] = succ
	}

	n.mu.Unlock()

	return nil
}

var two = big.NewInt(2)

func jump(id *big.Int, fingerEntry int) *big.Int {
	fingerEntryMinus1 := big.NewInt(int64(fingerEntry) - 1)
	jump := new(big.Int).Exp(two, fingerEntryMinus1, nil)
	sum := new(big.Int).Add(id, jump)

	return new(big.Int).Mod(sum, hashMod)
}

// fixFingers: Refresh ONE line per call, round-robin
func (n *Node) fixFingers() {

	n.mu.Lock()
	n.next = (n.next % m) + 1 // round-robin, 1-indexed
	i := n.next
	self := n.SelfRef
	n.mu.Unlock()

	owner, err := n.find(jump(self.ID, i), self)
	if err != nil {
		os.Stderr.WriteString("fixFingers: " + err.Error() + "\n")
		return
	}

	n.mu.Lock()
	n.FingerTable[i] = owner
	n.mu.Unlock()
}

func (n *Node) checkPredecessor() {
	n.mu.Lock()
	pred := n.Predecessor
	n.mu.Unlock()

	if pred == nil {
		return
	}

	var reply NodeRef
	err := call(pred.Address, "Node.Ping", &Empty{}, &reply)

	if err != nil {
		n.mu.Lock()
		if (n.Predecessor != nil) && (n.Predecessor.Address == pred.Address) {
			n.Predecessor = nil
		}
		n.mu.Unlock()
	}
}

// forget: Drop a dead node from MY tables.
func (n *Node) forget(addr string) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.SelfRef.Address == addr {
		return // don't forget yourself
	}

	// Remove the node from the finger table
	for i := 1; i <= m; i++ {
		if n.FingerTable[i].Address == addr {
			n.FingerTable[i] = n.SelfRef
		}
	}

	// Remove the node from the predecessor
	if n.Predecessor != nil && n.Predecessor.Address == addr {
		n.Predecessor = nil
	}

	var keep []NodeRef
	for _, s := range n.Successors {
		if s.Address != addr {
			keep = append(keep, s)
		}
	}

	if len(keep) == 0 {
		keep = []NodeRef{n.SelfRef} // if all successors are dead, keep self as successor
	}
	n.Successors = keep
}

func (n *Node) find(id *big.Int, start NodeRef) (NodeRef, error) {

	var lastErr error
	for attempts := 1; attempts <= 3; attempts++ {
		owner, err := n.findOnce(id, start)
		if err == nil {
			return owner, nil // found the owner
		}
		lastErr = err // remember the last error, but try again
	}
	return NodeRef{}, lastErr // return the last error after 3 attempts
}

// find: the client side of the lookup . Keep asking until someone says found.
func (n *Node) findOnce(id *big.Int, start NodeRef) (NodeRef, error) {
	next := start
	for steps := 0; steps < maxSteps; steps++ {
		var reply FindReply
		err := call(next.Address, "Node.FindSuccessor", &FindArgs{ID: id}, &reply)
		if err != nil {
			n.forget(next.Address) // forget the dead node
			return NodeRef{}, err
		}
		if reply.Found {
			return reply.Node, nil
		}
		next = reply.Node
	}
	return NodeRef{}, fmt.Errorf("find: No owner found after %d steps", maxSteps)
}

// stabilize: heal the ring by checking if our successor's predecessor is a better successor for us.
func (n *Node) stabilize() {
	// IMPORTANT: Only use lock before the RPC call.
	n.mu.Lock()
	self := n.SelfRef
	succList := append([]NodeRef(nil), n.Successors...) // make a copy of the successor list
	r := n.r
	n.mu.Unlock()

	succ := self // if everyone is dead, we are our own successor
	var pred PredReply

	for _, s := range succList {

		var pr PredReply
		if err := call(s.Address, "Node.GetPredecessor", &Empty{}, &pr); err != nil {
			continue // Skip this successor if the RPC call fails
		}

		succ = s
		pred = pr
		break // found a live successor, no need to check the rest
	}

	if pred.Has && between(pred.Node.ID, self.ID, succ.ID, false) {
		succ = pred.Node
	}

	// Build a new list, succ first, then ask succ for its successor list to fill the rest.
	newList := []NodeRef{succ}
	var sr SuccReply
	if err := call(succ.Address, "Node.GetSuccessors", &Empty{}, &sr); err == nil {
		newList = append(newList, sr.List...) // the ... spreads sr.List out into separate elements
	} else {
		newList = append(newList, succList...) // fallback to the old list if the RPC fails
	}

	if len(newList) > r {
		newList = newList[:r] // truncate to r successors
	}

	n.mu.Lock()
	n.Successors = newList
	n.mu.Unlock()

	var nr NotifyReply
	// Notify our successor that we might be its predecessor.
	notifErr := call(succ.Address, "Node.Notify", &self, &nr)
	if notifErr != nil {
		os.Stderr.WriteString("stabilize: " + notifErr.Error() + "\n")
	}
	if len(nr.Files) > 0 {
		n.mu.Lock()
		for name, content := range nr.Files {
			n.Files[name] = FileCopy{Content: content, Expires: time.Now().Add(n.lease())}
		}
		n.mu.Unlock()
	}

	defer n.replicate()
}

// replicate: Push the files I own to my successors (renews their leases), and drop expired copies i dont own.
func (n *Node) replicate() {

	n.mu.Lock()
	if n.Predecessor == nil {
		n.mu.Unlock()
		return // no predecessor, so we don't know what files we own
	}

	owned := make(map[string]string)
	now := time.Now()
	for name, file := range n.Files {
		if between(hashString(name), n.Predecessor.ID, n.SelfRef.ID, true) {
			owned[name] = file.Content
		} else if now.After(file.Expires) {
			// Drop the expired copy
			delete(n.Files, name)
		}
	}

	targets := n.replicaTargets() // get a copy of the targets while holding the lock
	n.mu.Unlock()

	if len(owned) == 0 {
		return // nothing to replicate
	}

	for _, target := range targets {
		go func(t NodeRef) {
			var r Empty
			err := call(t.Address, "Node.Replicate", &ReplicateArgs{Files: owned}, &r)
			if err != nil {
				os.Stderr.WriteString(fmt.Sprintf("replicate: failed to replicate to %s: %v\n", t.Address, err))
			}
		}(target)
	}
}

// every runs f once per period. start it with "go".
func every(period time.Duration, f func()) {
	t := time.NewTicker(period)
	defer t.Stop()
	for range t.C {
		f()
	}
}
