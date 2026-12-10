package main

import (
	"bufio"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

// main starts one Kademlia node:
//  1. read and validate the flags
//  2. build the node and start listening for RPCs
//  3. join an existing network if --ja/--jp are given
//  4. read commands from stdin (Lookup, StoreFile, PrintState)
func main() {

	// read the flag
	cfg := parseFlags()
	err := validate(cfg)
	if err != nil {
		log.Println("invalid input:", err)
		os.Exit(1)
	}
	n, err := NewNode(cfg)
	if err != nil {
		log.Println("could not build a new node:", err)
		os.Exit(1)
	}
	err = n.listen()
	if err != nil {
		log.Println("could not start listening:", err)
		os.Exit(1)
	}
	log.Println(n.SelfRef)

	if cfg.JoinIP != "" {
		joinAddr := fmt.Sprintf("%s:%d", cfg.JoinIP, cfg.JoinPort)
		err = n.join(joinAddr)
		if err != nil {
			log.Println("could not join:", err)
			os.Exit(1)
		}

	}

	// republish every 5 s: send our files to the K closest nodes again
	go func() {
		for {
			time.Sleep(5 * time.Second)
			n.republish()
		}
	}()

	// command loop (also keeps the program running)
	s := bufio.NewScanner(os.Stdin)
	for s.Scan() {
		line := s.Text()
		words := strings.Fields(line)
		if len(words) == 0 {
			continue
		}

		switch words[0] {

		case "Lookup":
			if len(words) < 2 {
				fmt.Println("Usage: Lookup <filename>")
				continue
			}
			rpcCalls, searchTime, err := n.lookup(words[1])
			if err != nil {
				fmt.Println("error:", err)
			}
			fmt.Printf("Search time: %v | RPC calls: %d\n", searchTime, rpcCalls)
		case "StoreFile":
			if len(words) < 2 {
				fmt.Println("Usage: StoreFile <path>")
				continue
			}
			if err := n.storeFile(words[1]); err != nil {
				fmt.Println("error:", err)
			}

		case "PrintState":

			n.printState()

		case "Benchmark":
			if len(words) < 3 {
				fmt.Println("Usage: Benchmark <filename> <runs>")
				continue
			}

			runs, err := strconv.Atoi(words[2])
			if err != nil || runs <= 0 {
				fmt.Println("Invalid number of runs")
				continue
			}

			if err := n.benchmark(words[1], runs); err != nil {
				fmt.Println("Benchmark error:", err)
			}
		default:
			fmt.Println("unknown command:", words[0])
		}

	}

}

// lookup finds the K nodes closest to the file's hash (including ourselves),
func (n *Node) lookup(filename string) (int, time.Duration, error) {

	id := hashString(filename)
	searchStart := time.Now()
	owners, rpcCalls := n.findClosestInNetwork(id)
	searchTime := time.Since(searchStart)
	owners = append(owners, n.SelfRef)

	sort.Slice(owners, func(i, j int) bool {
		destI := distance(owners[i].ID, id)
		destJ := distance(owners[j].ID, id)
		return destI.Cmp(destJ) < 0
	})

	if len(owners) > K {
		owners = owners[:K]
	}

	for _, node := range owners {

		var content string
		rpcCalls++
		if err := call(node.Address, "Node.GetFile", &filename, &content); err != nil {

			if strings.Contains(err.Error(), "not found") {
				fmt.Println("File not on", node.Address)
			} else {

				fmt.Println("Node is down", node.Address, err)
			}
			continue
		}

		log.Println("ID:", node.ID)
		ip, port, err := net.SplitHostPort(node.Address)
		if err != nil {
			return rpcCalls, searchTime, err
		}
		log.Println("IP:", ip)
		log.Println("Port:", port)

		log.Println("content of the file:", content)
		return rpcCalls, searchTime, nil
	}

	return rpcCalls, searchTime, errors.New("file not found")
}

// storeToClosest saves a file on the K nodes closest to its key (ourselves included).
func (n *Node) storeToClosest(name string, content string) []NodeRef {

	id := hashString(name)
	owners, _ := n.findClosestInNetwork(id)
	owners = append(owners, n.SelfRef)

	sort.Slice(owners, func(i, j int) bool {
		destI := distance(owners[i].ID, id)
		destJ := distance(owners[j].ID, id)
		return destI.Cmp(destJ) < 0
	})

	if len(owners) > K {
		owners = owners[:K]
	}

	args := StoreArgs{Name: name, Content: content, Sender: n.SelfRef}
	for _, node := range owners {
		var ok bool
		if node.ID.Cmp(n.SelfRef.ID) == 0 {
			n.Store(&args, &ok)
	
		}else {
			call(node.Address, "Node.Store", &args, &ok)
		}
	}
	return owners
	
}

//storeFile reads a local file and stores it on the K closest nodes.
func (n *Node) storeFile(path string) error {
	contents, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	owners := n.storeToClosest(filepath.Base(path), string(contents))
	for _, node := range owners {
		fmt.Println("Stored on:", node.Address)
	}
	return nil
}
 
// republish: store every file we hold again, so lost copies are replaced.
func (n *Node) republish() {
	n.mu.Lock()
	files := make(map[string]string)
	for name, content := range n.Files {
		files[name] = content
	}
	n.mu.Unlock()
 
	for name, content := range files {
		n.storeToClosest(name, content)
	}
}

// printState prints our own ID, IP and port, every non-empty bucket with
func (n *Node) printState() {

	n.mu.Lock()
	defer n.mu.Unlock()

	log.Println("selfRef ID:", n.SelfRef.ID)

	ip, port, err := net.SplitHostPort(n.SelfRef.Address)
	if err != nil {
		log.Println("Failed to parse successor", n.SelfRef.Address)
		return
	}
	log.Println("SelfRef IP:", ip)
	log.Println("SelfRef Port:", port)

	// buckets
	for i := 0; i < len(n.Buckets); i++ {

		if len(n.Buckets[i]) == 0 {
			continue
		}
		log.Println("Buckets:", i)
		for _, node := range n.Buckets[i] {

			log.Println("ID:", node.ID)
			ip, port, err := net.SplitHostPort(node.Address)
			if err != nil {
				log.Println("failed to parse address node.Address", node.Address)
				continue
			}
			log.Println("Node IP:", ip)
			log.Println("Node Port:", port)
		}
	}
	for name := range n.Files {
		log.Println("Stored file:", name)
	}
}
