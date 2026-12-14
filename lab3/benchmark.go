package main

import (
	"encoding/csv"
	"fmt"
	"net"
	"os"
	"sort"
	"strconv"
	"time"
)

// benchmark runs Lookup `runs` times and writes one row per run to
// kademlia_results_<port>.csv. A failed lookup is recorded, not fatal.
// At the end it prints mean / median / max for the report.
func (n *Node) benchmark(filename string, runs int) error {
	_, port, _ := net.SplitHostPort(n.SelfRef.Address)
	name := "kademlia_results_" + port + ".csv"
	file, err := os.Create(name)
	if err != nil {
		return err
	}
	defer file.Close()

	writer := csv.NewWriter(file)
	defer writer.Flush()
	writer.Write([]string{"Run", "SearchTime_ms", "TotalLookupTime_ms", "RPCCalls", "Found"})

	var search, total, rpcs []float64
	failed := 0
	for i := 1; i <= runs; i++ {
		start := time.Now()
		rpcCalls, searchTime, err := n.lookup(filename)
		totalTime := time.Since(start)

		found := "yes"
		if err != nil {
			found = "no"
			failed++
		}
		s := float64(searchTime.Microseconds()) / 1000
		t := float64(totalTime.Microseconds()) / 1000
		writer.Write([]string{strconv.Itoa(i),
			strconv.FormatFloat(s, 'f', 3, 64),
			strconv.FormatFloat(t, 'f', 3, 64),
			strconv.Itoa(rpcCalls), found})
		search = append(search, s)
		total = append(total, t)
		rpcs = append(rpcs, float64(rpcCalls))
	}
	writer.Flush()

	fmt.Println("Results saved to", name)
	summary("search ms", search)
	summary("total ms", total)
	summary("RPC calls", rpcs)
	fmt.Printf("failed lookups: %d of %d\n", failed, runs)
	return writer.Error()
}

// summary prints mean, median and max of a list of numbers.
func summary(label string, v []float64) {
	if len(v) == 0 {
		return
	}
	sort.Float64s(v)
	sum := 0.0
	for _, x := range v {
		sum += x
	}
	fmt.Printf("%-10s mean=%.2f median=%.2f max=%.2f\n", label, sum/float64(len(v)), v[len(v)/2], v[len(v)-1])
}