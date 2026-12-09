package main

// bench N: look up N random keys from this node and print what they cost.
// Same output format as the Kademlia version, so bench.sh can compare them.

import (
	crand "crypto/rand"
	"fmt"
	"math/big"
	"sort"
	"time"
)

func randomKey() *big.Int {
	b := make([]byte, m/8)
	crand.Read(b)
	return new(big.Int).SetBytes(b)
}

// stats: "name_avg=.. name_p95=.. name_max=.."
func stats(name string, v []float64) string {
	if len(v) == 0 {
		return name + "_avg=0 " + name + "_p95=0 " + name + "_max=0"
	}
	s := append([]float64(nil), v...)
	sort.Float64s(s)
	sum := 0.0
	for _, x := range s {
		sum += x
	}
	p95 := s[int(float64(len(s)-1)*0.95)]
	return fmt.Sprintf("%s_avg=%.2f %s_p95=%.2f %s_max=%.2f", name, sum/float64(len(s)), name, p95, name, s[len(s)-1])
}

// countedFind: the same loop as findOnce, but it counts the RPCs sent to OTHER nodes.
func (n *Node) countedFind(id *big.Int) (int, error) {
	next, hops := n.SelfRef, 0
	for steps := 0; steps < maxSteps; steps++ {
		if next.Address != n.SelfRef.Address {
			hops++
		}
		var reply FindReply
		if err := call(next.Address, "Node.FindSuccessor", &FindArgs{ID: id}, &reply); err != nil {
			return hops, err
		}
		if reply.Found {
			return hops, nil
		}
		next = reply.Node
	}
	return hops, fmt.Errorf("no owner found after %d steps", maxSteps)
}

func (n *Node) bench(count int) {
	var hops, ms []float64
	failed := 0
	for i := 0; i < count; i++ {
		t0 := time.Now()
		h, err := n.countedFind(randomKey())
		if err != nil {
			failed++
			continue
		}
		ms = append(ms, float64(time.Since(t0).Microseconds())/1000)
		hops = append(hops, float64(h))
	}
	// in Chord every hop is one message and there is no walk at the end
	fmt.Printf("BENCH version=chord k=0 alpha=1 lookups=%d failed=%d %s walk_avg=0 walk_p95=0 walk_max=0 %s %s %s walk_hist=0:%d\n",
		count, failed, stats("hops", hops), stats("seq", hops), stats("msgs", hops), stats("ms", ms), len(hops))
}
