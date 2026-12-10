// chord.go: node state, routing table (k-buckets) and the Kademlia search.
package main

import (
	"crypto/sha1"
	"errors"
	"fmt"
	"math/big"
	"sync"
	"slices"
	"sort"
)

const M = 160
const K = 4 // Max nodes per bucket
const alpha = 3 // FindNode calls sent at the same time

// Information needed to indentify and contact a Chord node
type NodeRef struct {
	// Concatenation of ip and port: "<IP>:<Port>"
	Address string
	ID      *big.Int
}

// The state of a Chord node
type Node struct {
	SelfRef NodeRef
	// Kademlia routing table: Buckets[i] holds up to K nodes whose XOR
	// distance from us has its highest set bit at position i (0..M-1).
	Buckets [][]NodeRef
	Files  map[string]string
	mu     sync.Mutex
}

type PingArgs struct {
	Sender NodeRef
}

type PingReply struct {
	Responder NodeRef
	Alive     bool
}

// FindNodeArgs is the request for the FindNode RPC.
type FindNodeArgs struct {
	TargetID    *big.Int     // The target ID
	Sender  NodeRef     // Who is asking 
}

// FindNodeReply: the K nodes the receiver knows that are closest (XOR) to ID.
type FindNodeReply struct {
	Nodes  []NodeRef
}
type StoreArgs struct {
	Name    string
	Content string
	Sender  NodeRef
}

func hashString(input string) *big.Int {
	hasher := sha1.New()
	hasher.Write([]byte(input))
	return new(big.Int).SetBytes(hasher.Sum(nil))
}

// NewNode builds a node from the flags. ID = -i (hex) or SHA-1("ip:port").
// It starts with empty buckets and no files.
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
		Files:   make(map[string]string),
		Buckets: make([][]NodeRef, M),
	}
	return n, nil

}

// distance returns the XOR distance between two IDs.
func distance(a *big.Int, b *big.Int) *big.Int {
	return new(big.Int).Xor(a, b)
}

// bucketIndex returns which bucket the ID belongs in: the position of the
func (n *Node) bucketIndex(a *big.Int) int{

	dest := distance(n.SelfRef.ID, a)
	if dest.BitLen() == 0 {
		return -1
	}
	for i := 0; i < M; i++ {
		if dest.Bit(M - 1 - i) == 1 {
			return M - 1 - i
		}
	}
	return -1
}


// updateBucket saves a node we just heard from.
// Known node: move it to the end. New node with space: add it.
// Full bucket: ping the oldest; keep it if alive, otherwise replace it.
func (n *Node) updateBucket(args *NodeRef) {

	n.mu.Lock()
	index := n.bucketIndex(args.ID)
	if index == -1 {
		n.mu.Unlock()
		return
	}
	for i := 0; i < len(n.Buckets[index]); i++ {
		node := n.Buckets[index][i]
		if node.ID.Cmp(args.ID) == 0 {
			n.Buckets[index] = slices.Delete(n.Buckets[index], i, i+1)
			n.Buckets[index] = append(n.Buckets[index], node)
			n.mu.Unlock()
			return
		}

	}
	if len(n.Buckets[index]) < K {
		n.Buckets[index] = append(n.Buckets[index], *args)
		n.mu.Unlock()
		return
	}
	oldest := n.Buckets[index][0]
	n.mu.Unlock()
	p := PingArgs{Sender: n.SelfRef}
	var reply PingReply
	err := call(oldest.Address, "Node.Ping", &p, &reply)

	alive := false
	if err == nil && reply.Alive {
		alive = true
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	bucket := n.Buckets[index]
	if !contains(bucket, oldest) || contains(bucket, *args) {
		return
	}

	for i := range bucket {
		if bucket[i].ID.Cmp(oldest.ID) == 0 {
			bucket = slices.Delete(bucket, i, i+1)
			break
		}
	}
	if alive {
		bucket = append(bucket, oldest)
	}else {
		bucket = append(bucket, *args) 
	}
	n.Buckets[index] = bucket
	
}

 
// removeFromBucket forgets a node that did not answer, so we stop handing it
// out to other nodes.
func (n *Node) removeFromBucket(node NodeRef) {
	n.mu.Lock()
	defer n.mu.Unlock()
	index := n.bucketIndex(node.ID)
	if index == -1 {
		return
	}
	for i := range n.Buckets[index] {
		if n.Buckets[index][i].ID.Cmp(node.ID) == 0 {
			n.Buckets[index] = slices.Delete(n.Buckets[index], i, i+1)
			return
		}
	}
}

// join enters the network through one known node: ping it to learn its ID,
// save it, then search for our own ID so we and our neighbours learn each other.
func (n *Node) join(bootstrapAddress string) error {

	args := PingArgs{Sender: n.SelfRef}
	reply := PingReply{}
	if err := call(bootstrapAddress, "Node.Ping", &args, &reply); err != nil {
		return err
	}
	
	if !reply.Alive {
		return errors.New("The node currently not alive")
	}
	// we Found the a node which is answer
	nodeFound := reply.Responder
	n.updateBucket(&nodeFound)
	n.findClosestInNetwork(n.SelfRef.ID)
	return nil

}


// findClosestNodes returns up to K nodes from our own buckets,
func (n *Node) findClosestNodes(targetID  *big.Int) []NodeRef {

	n.mu.Lock()
	defer n.mu.Unlock()
	
	var allNodes []NodeRef
	for i := 0; i < len(n.Buckets); i++{
		allNodes = append(allNodes, n.Buckets[i]...)
	}

	sort.Slice(allNodes, func(i, j int )bool {
		destI := distance(allNodes[i].ID, targetID)
		destJ := distance(allNodes[j].ID, targetID)
		return destI.Cmp(destJ) < 0
	}) 

	if len(allNodes) > K {
		return allNodes[:K]
	}
	return allNodes
}

// FindNode (RPC): saves the sender and answers with the K nodes
func (n *Node) FindNode(args *FindNodeArgs, reply *FindNodeReply) error {

	if args.Sender.ID == nil || args.TargetID == nil {
		return nil
	}
	n.updateBucket(&args.Sender)
	closestNodes := n.findClosestNodes(args.TargetID)
	reply.Nodes = closestNodes
	return nil
}

// findClosestInNetwork searches the network for the K nodes closest to id:
// start with our own closest nodes, ask up to alpha of them AT THE SAME TIME
// with FindNode, merge the answers (skipping ourselves, dead nodes and
// duplicates), and repeat until all K closest have been asked.
// Does not include ourselves. 
func (n *Node) findClosestInNetwork(id *big.Int) ([]NodeRef, int) {
 
	rpcCalls := 0
	bestNodes := append([]NodeRef{}, n.findClosestNodes(id)...)
	asked := make(map[string]bool) // nodes we already asked (by ID)
	dead := make(map[string]bool)  // nodes that did not answer
 
	type answer struct {
		node  NodeRef
		nodes []NodeRef
		err   error
	}
 
	for {
		// keep only the K closest
		sort.Slice(bestNodes, func(i, j int) bool {
			destI := distance(bestNodes[i].ID, id)
			destJ := distance(bestNodes[j].ID, id)
			return destI.Cmp(destJ) < 0
		})
		if len(bestNodes) > K {
			bestNodes = bestNodes[:K]
		}
 
		// pick up to alpha of the closest nodes we have not asked yet
		var batch []NodeRef
		for _, node := range bestNodes {
			if !asked[node.ID.String()] && len(batch) < alpha {
				batch = append(batch, node)
			}
		}
		if len(batch) == 0 {
			break // everyone in the list has been asked: done
		}
 
		// ask them all at the same time, each in its own goroutine
		answers := make(chan answer, len(batch))
		for _, node := range batch {
			asked[node.ID.String()] = true
			rpcCalls++
			go func(node NodeRef) {
				args := FindNodeArgs{Sender: n.SelfRef, TargetID: id}
				reply := FindNodeReply{}
				err := call(node.Address, "Node.FindNode", &args, &reply)
				answers <- answer{node, reply.Nodes, err}
			}(node)
		}
 
		// collect the answers
		for range batch {
			a := <-answers
			if a.err != nil {
				// dead: drop it here and from our buckets, then refill the
				// list from our buckets so it does not shrink
				dead[a.node.ID.String()] = true
				for i := range bestNodes {
					if bestNodes[i].ID.Cmp(a.node.ID) == 0 {
						bestNodes = slices.Delete(bestNodes, i, i+1)
						break
					}
				}
				n.removeFromBucket(a.node)
				for _, r := range n.findClosestNodes(id) {
					if !dead[r.ID.String()] && !contains(bestNodes, r) {
						bestNodes = append(bestNodes, r)
					}
				}
				continue
			}
			n.updateBucket(&a.node)
 
			// add the nodes it told us about (not ourselves, dead nodes or duplicates)
			for _, r := range a.nodes {
				if r.ID == nil || r.ID.Cmp(n.SelfRef.ID) == 0 {
					continue
				}
				if dead[r.ID.String()] || contains(bestNodes, r) {
					continue
				}
				bestNodes = append(bestNodes, r)
			}
		}
	}
	return bestNodes, rpcCalls
}
 
// contains reports whether a node with the same ID is already in list.
func contains(list []NodeRef, node NodeRef) bool {
	for _, x := range list {
		if x.ID.Cmp(node.ID) == 0 {
			return true
		}
	}
	return false
}