package main

// bench N: look up N random keys from this node and print what they cost.
// Same output format in the Chord and the Kademlia version, so bench.sh can compare them.

import (
	crand "crypto/rand"
	"fmt"
	"math/big"
	"sort"
	"strings"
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

func (n *Node) bench(count int) {
	var hops, walk, total, msgs, ms []float64
	walkHist := map[int]int{}
	failed := 0
	for i := 0; i < count; i++ {
		var st LookupStats
		t0 := time.Now()
		if _, err := n.findStats(randomKey(), n.SelfRef, &st); err != nil {
			failed++
			continue
		}
		ms = append(ms, float64(time.Since(t0).Microseconds())/1000)
		hops = append(hops, float64(st.Rounds))
		walk = append(walk, float64(st.Walk))
		total = append(total, float64(st.Rounds+st.Walk))
		msgs = append(msgs, float64(st.Msgs))
		walkHist[st.Walk]++
	}
	var h []string
	for w := 0; w <= maxSteps; w++ {
		if walkHist[w] > 0 {
			h = append(h, fmt.Sprintf("%d:%d", w, walkHist[w]))
		}
	}
	fmt.Printf("BENCH version=kademlia k=%d alpha=%d lookups=%d failed=%d %s %s %s %s %s walk_hist=%s\n",
		n.k, n.alpha, count, failed, stats("hops", hops), stats("walk", walk), stats("seq", total), stats("msgs", msgs), stats("ms", ms), strings.Join(h, ","))
}
