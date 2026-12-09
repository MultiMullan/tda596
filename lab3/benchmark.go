package main

import (
	"encoding/csv"
	"fmt"
	"os"
	"strconv"
	"time"
)

func (n *Node) benchmark(filename string, runs int) error {
	file, err := os.Create("chord_results.csv")
	if err != nil {
		return err
	}
	defer file.Close()

	writer := csv.NewWriter(file)
	defer writer.Flush()

	// CSV header
	if err := writer.Write([]string{
		"Run",
		"SearchTime_ms",
		"TotalLookupTime_ms",
		"RPCCalls",
	}); err != nil {
		return err
	}

	id := hashString(filename)

	for i := 1; i <= runs; i++ {
		lookupStart := time.Now()

		// Find the file owner
		owner, rpcCalls, searchTime, err := find(id, n.SelfRef.Address)
		if err != nil {
			return fmt.Errorf("run %d: %w", i, err)
		}

		// Retrieve the file
		var content string
		if err := call(owner.Address, "Node.GetFile", &filename, &content); err != nil {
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

	fmt.Printf("Benchmark completed. Results saved to chord_results.csv\n")
	return nil
}
