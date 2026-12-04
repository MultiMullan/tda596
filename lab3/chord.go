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
	n.FingerTable = make([]NodeRef, m+1) // 1-indexed, so we need m+1 entries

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

// find: the client side of the lookup . Keep asking until someone says found.
func (n *Node) find(id *big.Int, start NodeRef) (NodeRef, error) {
	next := start
	for steps := 0; steps < maxSteps; steps++ {
		var reply FindReply
		err := call(next.Address, "Node.FindSuccessor", &FindArgs{ID: id}, &reply)
		if err != nil {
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
	succ := n.Successors[0]
	n.mu.Unlock()

	var predReply PredReply
	err := call(succ.Address, "Node.GetPredecessor", &Empty{}, &predReply)

	if err != nil {
		os.Stderr.WriteString("stabilize: " + err.Error() + "\n")
		return
	}

	if predReply.Has && between(predReply.Node.ID, self.ID, succ.ID, false) {

		succ = predReply.Node // Don't need to lock here, as we are not modifying the node's state yet
		n.mu.Lock()           // Lock before modifying successors
		n.Successors[0] = succ
		n.mu.Unlock()
	}

	notifErr := call(succ.Address, "Node.Notify", &self, &Empty{})
	if notifErr != nil {
		os.Stderr.WriteString("stabilize: " + notifErr.Error() + "\n")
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
