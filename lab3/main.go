package main

import (
	"bufio"
	"fmt"
	"log"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// main starts one Chord node:
//
//  1. read and validate the flags
//  2. build the node, then create a new ring or join an existing one
//  3. start listening for RPCs from other nodes
//  4. start the three periodic jobs (stabilize, check_predecessor, fix_fingers)
//  5. read commands from stdin until the program is stopped (Ctrl+C)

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
		log.Println("Could not build a new node:", err)
		os.Exit(1)
	}
	// if no --ja : n.create()
	if cfg.JoinIP == "" {
		n.create()
	} else {
		joinAddr := fmt.Sprintf("%s:%d", cfg.JoinIP, cfg.JoinPort)
		err = n.join(joinAddr)
		if err != nil {
			log.Println("could not join:", err)
			os.Exit(1)
		}
	}
	log.Println("successor:", n.Successors[0].Address)

	err = n.listen()
	if err != nil {
		log.Println("could not start listening:", err)
		os.Exit(1)
	}
	log.Println(n.SelfRef)

	// every --ts ms
	go func() {
		for {

			n.stabilize()
			n.promoteBackups()
			n.replicateFiles()
			time.Sleep(time.Duration(cfg.TS) * time.Millisecond)
		}
	}()

	// every --tcp ms: if the predecessor doesn't answer, set it to nil
	go func() {
		for {

			n.check_predecessor()
			time.Sleep(time.Duration(cfg.TCP) * time.Millisecond)
		}
	}()

	// every --tff ms
	go func() {
		for {

			n.fix_fingers()
			time.Sleep(time.Duration(cfg.TFF) * time.Millisecond)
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
			err := n.lookup(words[1])
			if err != nil {
				fmt.Println("error:", err)
			}

		case "StoreFile":
			if len(words) < 2 {
				fmt.Println("Usage: StoreFile <path>")
				continue
			}
			err := n.storeFile(words[1])
			if err != nil {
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

			err = n.benchmark(words[1], runs)
			if err != nil {
				fmt.Println("Benchmark error:", err)
			}
		default:
			fmt.Println("unknown command:", words[0])
		}

	}

}

// lookup: find the file's owner, print it, and print the file.
func (n *Node) lookup(filename string) error {

	lookupStart := time.Now()
	id := hashString(filename)
	succ, rpcCalls, searchTime, err := find(id, n.SelfRef.Address)
	if err != nil {
		return err
	}

	fmt.Printf("Search time: %v, RPC calls: %d\n", searchTime, rpcCalls)
	fmt.Println("ID:", succ.ID)
	ip, port, err := net.SplitHostPort(succ.Address)
	if err != nil {
		return err
	}
	fmt.Println("IP:", ip)
	fmt.Println("Port:", port)

	var content string
	err = call(succ.Address, "Node.GetFile", &filename, &content)
	if err != nil {
		return err
	}

	fmt.Println("content of the file:", content)
	fmt.Printf("Total lookup time: %v\n", time.Since(lookupStart))
	return nil
}

// storeFile: read a local file, upload it to its owner (key = hash of the name),
// and store a backup copy on the owner's successor.
func (n *Node) storeFile(path string) error {

	filename := filepath.Base(path)
	id := hashString(filename)
	owner, _, _, err := find(id, n.SelfRef.Address)
	if err != nil {
		return err
	}
	contents, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	args := StoreArgs{Name: filename, Content: string(contents)}
	var ok bool
	if err := call(owner.Address, "Node.Store", &args, &ok); err != nil {
		return err
	}

	// backup: ask the owner for its successors, copy the file to the first one
	var succList []NodeRef
	if err := call(owner.Address, "Node.GetSuccessors", &ok, &succList); err != nil {
		log.Println("warning: no backup made:", err)
		return nil // the file is stored on the owner, so StoreFile still worked
	}

	if len(succList) > 0 && succList[0].Address != owner.Address {
		backup := succList[0]
		if err := call(backup.Address, "Node.StoreBackup", &args, &ok); err != nil {
			log.Println("warning: backup failed:", err)
		}
	}

	return nil
}

func (n *Node) replicateFiles() {
 
	// copy our files to every node in the successor list (r replicas),
	// so files survive up to r-1 consecutive failures
	n.mu.Lock()
	self := n.SelfRef
	succs := make([]NodeRef, len(n.Successors))
	copy(succs, n.Successors)
	
	copyFile := make(map[string]string)
	for name, content := range n.Files {
		copyFile[name] = content
	}
	n.mu.Unlock()
 
	done := map[string]bool{self.Address: true}
	for _, succ := range succs {
		if done[succ.Address] {
			continue
		}
		done[succ.Address] = true
		for name, content := range copyFile {
			args := StoreArgs{Name: name, Content: content}
			var ok bool
			if err := call(succ.Address, "Node.StoreBackup", &args, &ok); err != nil {
				break // this successor is down; try the next one
			}
		}
	}
 
}

// printState: print self, successors, fingers (repeats skipped), files, predecessor.
func (n *Node) printState() {

	n.mu.Lock()
	defer n.mu.Unlock()

	log.Println("selfRef ID:", n.SelfRef.ID)

	ip, port, err := net.SplitHostPort(n.SelfRef.Address)
	if err != nil {
		log.Println("Failed to parse successor", n.SelfRef.Address)
		return
	}
	fmt.Println("SelfRef IP:", ip)
	fmt.Println("SelfRef P:", port)

	for i := 0; i < len(n.Successors); i++ {
		fmt.Println("Each successor ID:", n.Successors[i].ID)

		succIP, succPort, err := net.SplitHostPort(n.Successors[i].Address)
		if err != nil {
			fmt.Println("Failed to parse successor", i, n.Successors[i].Address, err)
			continue
		}
		fmt.Println("Each successor IP:", succIP)
		fmt.Println("Each successor Port:", succPort)

	}

	for i := 1; i < M+1; i++ {
		if i > 1 && n.FingerTable[i].Address == n.FingerTable[i-1].Address {
			continue
		}
		fmt.Println("Finger", i, "ID:", n.FingerTable[i].ID)

		finIP, finPort, err := net.SplitHostPort(n.FingerTable[i].Address)
		if err != nil {
			log.Println("Failed to parse FingerTable", i, n.FingerTable[i].Address, err)
			continue
		}
		fmt.Println("Each finger table IP:", finIP)
		fmt.Println("Each finger table Port:", finPort)

	}

	for name := range n.Files {
		fmt.Println("Stored file:", name)
	}

	for name := range n.BackFiles {
		fmt.Println("Stored BackFiles:", name)
	}

	if n.Predecessor != nil {
		fmt.Println("Predecessor:", n.Predecessor.Address)
	} else {
		fmt.Println("Predecessor: none")
	}
}
