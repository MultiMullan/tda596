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
	n.Predecessor = nil
	n.r = r
	n.Files = make(map[string]FileCopy)

	for i := 0; i < r; i++ {
		n.Successors[i] = n.SelfRef
	}
}

// join: enter the ring that the node at joinAddr is part of.
func (n *Node) join(joinAddr string, r int) error {

	var succ NodeRef
	var err error
	for try := 1; ; try++ {
		succ, err = n.find(n.SelfRef.ID, NodeRef{Address: joinAddr})
		if err == nil && succ.Address != n.SelfRef.Address {
			break // found a real successor
		}
		if try == 10 {
			if err == nil {
				err = fmt.Errorf("join: the ring still points to my old self")
			}
			return err
		}
		time.Sleep(n.ts) // the old me is still in the ring: wait for it to be forgotten
	}

	n.mu.Lock()
	n.Predecessor = nil
	n.Successors = make([]NodeRef, r)
	n.r = r
	// (Files is made in main, before anything can call us)

	for i := 0; i < r; i++ {
		n.Successors[i] = succ
	}

	n.mu.Unlock()

	return nil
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

	// Remove addr from every bucket
	for i := range n.Buckets {
		var keep []NodeRef
		for _, node := range n.Buckets[i] {
			if node.Address != addr {
				keep = append(keep, node)
			}
		}
		n.Buckets[i] = keep // Write to the real bucket through its index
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

	var st LookupStats
	return n.findStats(id, start, &st)
}

func (n *Node) findStats(id *big.Int, start NodeRef, st *LookupStats) (NodeRef, error) {

	var from []NodeRef // nil = start from my own buckets

	if start.Address != n.SelfRef.Address {
		id := start.ID

		if id == nil {
			err := call(start.Address, "Node.Ping", &Empty{}, &start)
			if err != nil {
				return NodeRef{}, fmt.Errorf("find: failed to ping %s: %v", start.Address, err)
			}
		}
		from = []NodeRef{start}
	}

	var lastErr error
	for attempts := 1; attempts <= 3; attempts++ {
		owner, err := n.kadFind(id, from, st)
		if err == nil {
			return owner, nil // found the owner
		}
		lastErr = err    // remember the last error, but try again
		time.Sleep(n.ts) // give stabilize a round to repair the ring
	}

	return NodeRef{}, lastErr // return the last error after 3 attempts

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

	for _, s := range newList {
		n.learn(s) // learn about the new successors
	}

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
