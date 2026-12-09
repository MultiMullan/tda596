package main

import (
	crand "crypto/rand"
	"fmt"
	"math/big"
	"os"
	"sort"
	"sync"
)

type FindNodeArgs struct {
	Target *big.Int
	From   NodeRef // the sender, so the receiver can learn about it
}

type FindNodeReply struct{ Nodes []NodeRef }

// LookupStats: What one lookup cost
type LookupStats struct {
	Rounds int // rounds of parallel FindNode calls
	Msgs   int // RPCs sent to other nodes
	Walk   int // ring steps from the XOR-closest node to the Chord owner
}

func xorDistance(a, b *big.Int) *big.Int { return new(big.Int).Xor(a, b) }

// bucketIndex: i with XOR distance in [2^1, 2^(i+1)); -1 means "that's me"
func bucketIndex(self, other *big.Int) int { return xorDistance(self, other).BitLen() - 1 }

// ringDist: Clockwise distance from a to b
func ringDist(a, b *big.Int) *big.Int {
	d := new(big.Int).Sub(b, a)
	return d.Mod(d, hashMod) // Mod always gives a result >= 0, so going "past 0" wraps around
}

// touch: Put ref at the END (most recently seen) of its bucket. Caller holds n.mu.
// Bucket full? Return its oldest entry (index 0) and full = true; the caller pings it
func (n *Node) touch(ref NodeRef) (oldest NodeRef, full bool) {

	if ref.Address == n.SelfRef.Address {
		return NodeRef{}, false // don't put yourself in your own bucket
	}

	if ref.ID == nil {
		return NodeRef{}, false // shouldn't happen, but just in case
	}

	bucket := bucketIndex(n.SelfRef.ID, ref.ID)
	if bucket < 0 || bucket >= m {
		return NodeRef{}, false // shouldn't happen, but just in case
	}

	b := n.Buckets[bucket]

	// Case 1: Already knwon -> take it out and put it at the end ("just heard from it")
	for j, node := range b {
		if node.Address == ref.Address {
			n.Buckets[bucket] = append(append(b[:j:j], b[j+1:]...), ref)
			return NodeRef{}, false
		}
	}

	// Case 2: New, and there's room -> just add it at the end
	if len(b) < n.k {
		n.Buckets[bucket] = append(b, ref)
		return NodeRef{}, false
	}

	// Case 3: New, but bucket is full -> return the oldest entry (index 0) for eviction
	return b[0], true
}

// learn: Touch with the lock, and if the bucket was full, check the oldest entry in the background.
func (n *Node) learn(ref NodeRef) {
	n.mu.Lock()
	oldest, full := n.touch(ref)
	n.mu.Unlock()

	if full {
		go n.evict(ref, oldest)
	}
}

// evict: The paper's rule. Ping the oldest: alive -> it stays (moved to the end), the newcomer is dropped.
// dead -> remove it from the bucket and touch the newcomer
func (n *Node) evict(newcomer, oldest NodeRef) {

	err := call(oldest.Address, "Node.Ping", &Empty{}, &NodeRef{})

	n.mu.Lock()
	defer n.mu.Unlock()
	i := bucketIndex(n.SelfRef.ID, oldest.ID)

	var rest []NodeRef
	for _, x := range n.Buckets[i] {
		if x.Address != oldest.Address {
			rest = append(rest, x)
		}
	}

	if err != nil {
		n.Buckets[i] = rest // oldest was dead, so we removed it and added the newcomer
		n.touch(newcomer)
	} else {
		n.Buckets[i] = append(rest, oldest) // oldest was alive, so we put it back at the end and dropped the newcomer
	}
}

// cloesestKnown: the "count" nodes I know closest to target by XOR: me + buckets + successors
// without duplicates. Caller hold n.mu
func (n *Node) closestKnown(target *big.Int, count int) []NodeRef {

	seen := map[string]bool{}
	var all []NodeRef

	// Add self
	seen[n.SelfRef.Address] = true
	all = append(all, n.SelfRef)

	// Add successors
	for _, s := range n.Successors {
		if !seen[s.Address] {
			seen[s.Address] = true
			all = append(all, s)
		}
	}

	// Add buckets
	for _, bucket := range n.Buckets {
		for _, node := range bucket {
			if !seen[node.Address] {
				seen[node.Address] = true
				all = append(all, node)
			}
		}
	}

	if n.Predecessor != nil && !seen[n.Predecessor.Address] {
		seen[n.Predecessor.Address] = true
		all = append(all, *n.Predecessor)
	}

	sort.Slice(all, func(i, j int) bool {
		return xorDistance(all[i].ID, target).Cmp(xorDistance(all[j].ID, target)) < 0
	})

	if len(all) > count {
		return all[:count]
	}
	return all
}

// FindNode: "Which nodes do you know that are closest to target?"
func (n *Node) FindNode(args *FindNodeArgs, reply *FindNodeReply) error {

	n.mu.Lock()
	reply.Nodes = n.closestKnown(args.Target, n.k)
	oldest, full := n.touch(args.From)
	n.mu.Unlock()

	if full {
		go n.evict(args.From, oldest)
	}
	return nil
}

// Ask the alpha closest not-yet-asked candidates (at the same time), merge when they return, and repeat
// until the k closest candidates have all been asked. Returns the closest node that answered.
func (n *Node) kadLookup(target *big.Int, start []NodeRef, selfOK bool, st *LookupStats) (NodeRef, error) {

	n.mu.Lock()
	self, k, alpha := n.SelfRef, n.k, n.alpha
	if start == nil {
		start = n.closestKnown(target, k)
	}
	n.mu.Unlock()

	type cand struct {
		ref                     NodeRef
		dist                    *big.Int
		asked, answered, failed bool
	}

	cands := map[string]*cand{} // address -> candidate
	add := func(ref NodeRef) {
		if ref.ID == nil || (!selfOK && ref.Address == self.Address) {
			return
		}
		if _, ok := cands[ref.Address]; !ok {
			cands[ref.Address] = &cand{ref: ref, dist: xorDistance(ref.ID, target)}
		}
	}

	for _, ref := range start {
		add(ref)
	}

	sorted := func() []*cand {
		var out []*cand
		for _, c := range cands {

			if c.failed {
				continue // don't include failed nodes in the sorted list
			}
			out = append(out, c)

		}

		sort.Slice(out, func(i, j int) bool {
			return out[i].dist.Cmp(out[j].dist) < 0
		})
		return out
	}

	for round := 0; round < maxSteps; round++ {

		list := sorted()
		if len(list) > k {
			list = list[:k] // only keep the k closest candidates
		}
		var batch []*cand
		for _, c := range list {
			if !c.asked {
				batch = append(batch, c)
				if len(batch) >= alpha {
					break
				}
			}
		}

		if len(batch) == 0 {
			break // no more candidates to ask
		}
		st.Rounds++

		var wg sync.WaitGroup
		var mu sync.Mutex
		var found []NodeRef
		for _, c := range batch {
			c.asked = true
			wg.Add(1)
			go func(c *cand) {
				defer wg.Done()
				var reply FindNodeReply
				err := call(c.ref.Address, "Node.FindNode", &FindNodeArgs{Target: target, From: self}, &reply)

				mu.Lock()
				defer mu.Unlock()
				st.Msgs++

				if err != nil {
					c.failed = true
					return
				}
				c.answered = true
				found = append(found, reply.Nodes...)
			}(c)
		}
		wg.Wait() // wait for all the RPCs to finish (or timed out)

		for _, c := range batch {
			if c.failed {
				n.forget(c.ref.Address)
			}
			if c.answered {
				n.learn(c.ref)
			}
		}
		for _, ref := range found {
			add(ref)
		}
	}

	list := sorted()
	if len(list) == 0 {
		if selfOK {
			return self, nil
		}
		return NodeRef{}, fmt.Errorf("lookup: no candidates")
	}

	best := list[0]
	if selfOK && xorDistance(best.ref.ID, target).Cmp(xorDistance(self.ID, target)) > 0 {
		return self, nil
	}
	if best.ref.ID == nil {
		return NodeRef{}, fmt.Errorf("lookup: nobody answered")
	}

	return best.ref, nil
}

// walkToOwner: from XOR-closest to the Chord owner
func (n *Node) walkToOwner(key *big.Int, c NodeRef, st *LookupStats) (NodeRef, error) {

	for steps := 0; steps < maxSteps; steps++ {
		remote := c.Address != n.SelfRef.Address // Only count messages to other nodes
		var pr PredReply

		if remote {
			st.Msgs++
		}

		if err := call(c.Address, "Node.GetPredecessor", &Empty{}, &pr); err != nil {
			return NodeRef{}, err
		}

		if pr.Has && between(key, pr.Node.ID, c.ID, true) {
			return c, nil // c is the owner
		}

		forward := ringDist(c.ID, key).Cmp(ringDist(key, c.ID)) < 0 // Is the key closer going forward?
		if forward || !pr.Has {

			var reply SuccReply
			if remote {
				st.Msgs++
			}
			err := call(c.Address, "Node.GetSuccessors", &Empty{}, &reply)
			if err != nil || len(reply.List) == 0 {
				return NodeRef{}, fmt.Errorf("walk: failed to get successors from %s: %v", c.Address, err)
			}

			s := reply.List[0]
			st.Walk++
			if between(key, c.ID, s.ID, true) {
				return s, nil // s is the owner
			}

			c = s

		} else {
			c = pr.Node // Step backwards
			st.Walk++
		}
	}
	return NodeRef{}, fmt.Errorf("walk: no owner after %d steps", maxSteps)
}

// kadFind: XOR lookup + walk. start == nil means "use what I know". selfOK means "allow returning myself as the owner".
func (n *Node) kadFind(key *big.Int, start []NodeRef, st *LookupStats) (NodeRef, error) {
	closest, err := n.kadLookup(key, start, start == nil, st)
	if err != nil {
		return NodeRef{}, err
	}
	return n.walkToOwner(key, closest, st)
}

// refreshBuckets: a lookup for a random ID now and then, so buckets fill even without user traffic
func (n *Node) refreshBuckets() {
	b := make([]byte, m/8)
	crand.Read(b)
	id := new(big.Int).SetBytes(b)

	var st LookupStats
	_, err := n.kadLookup(id, nil, true, &st)
	if err != nil {
		fmt.Fprintln(os.Stderr, "refreshBuckets: lookup failed:", err)
	}

}
