package main

import (
	"encoding/csv"
	"fmt"
	"os"
	"strconv"
	"time"
)

func (n *Node) benchmark(filename string, runs int) error {
	file, err := os.Create("kademlia_results.csv")
	if err != nil {
		return err
	}
	defer file.Close()

	writer := csv.NewWriter(file)
	defer writer.Flush()

	if err := writer.Write([]string{
		"Run",
		"SearchTime_ms",
		"TotalLookupTime_ms",
		"RPCCalls",
	}); err != nil {
		return err
	}

	for i := 1; i <= runs; i++ {
		lookupStart := time.Now()

		rpcCalls, searchTime, err := n.lookup(filename)
		if err != nil {
			return fmt.Errorf("run %d: %w", i, err)
		}

		totalTime := time.Since(lookupStart)

		record := []string{
			strconv.Itoa(i),
			strconv.FormatFloat(float64(searchTime.Nanoseconds())/1e6, 'f', 3, 64),
			strconv.FormatFloat(float64(totalTime.Nanoseconds())/1e6, 'f', 3, 64),
			strconv.Itoa(rpcCalls),
		}

		if err := writer.Write(record); err != nil {
			return err
		}

		writer.Flush()
		if err := writer.Error(); err != nil {
			return err
		}

		fmt.Printf(
			"Run %d/%d | Search: %v | Total: %v | RPC: %d\n",
			i, runs, searchTime, totalTime, rpcCalls,
		)
	}

	fmt.Println("Benchmark completed. Results saved to kademlia_results.csv")
	return nil
}
