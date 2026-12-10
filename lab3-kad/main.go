package main

import (
	"bufio"
	"crypto/sha1"
	"errors"
	"flag"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const m = 160 // bits in an ID (SHA-1)

var hashMod = new(big.Int).Lsh(big.NewInt(1), m) // 2^m

type config struct {
	ip, joinIP     string
	port, joinPort int
	ts, tff, tcp   int // milliseconds
	r              int
	idStr          string
	k, alpha       int
}

func parseFlags() config {
	var c config
	flag.StringVar(&c.ip, "a", "", "IP to bind to and advertise")
	flag.IntVar(&c.port, "p", 0, "port to listen on")
	flag.StringVar(&c.joinIP, "ja", "", "IP address of the machine running a Chord node") // Must be specified if --jp is specified
	flag.IntVar(&c.joinPort, "jp", 0, "port of the machine running a Chord node")         // Must be specified if --ja is specified
	flag.IntVar(&c.ts, "ts", 0, "time between stabilize calls (ms) [1,60000]")
	flag.IntVar(&c.tff, "tff", 0, "time between fix fingers calls(ms), [1,60000]")
	flag.IntVar(&c.tcp, "tcp", 0, "time between check predecessor calls (ms), [1,60000]")
	flag.IntVar(&c.r, "r", 0, "number of successors maintained by the Chord client, [1,32]")
	flag.StringVar(&c.idStr, "i", "", "node ID in hex (optional)")
	flag.IntVar(&c.k, "k", 4, "bucket size for Kademlia, [1,32]")
	flag.IntVar(&c.alpha, "alpha", 3, "lookup parallelism for Kademlia, [1,32]")
	flag.Parse()
	return c
}

func (c *config) validate() error {
	if c.ip == "" {
		return errors.New("IP address must be specified with -a")
	}

	if c.port <= 0 || c.port > 65535 {
		return errors.New("port must be specified with -p and be in the range [1,65535]")
	}

	if (c.joinIP == "") != (c.joinPort == 0) {
		return errors.New("both --ja and --jp must be specified together")
	}

	if c.joinPort < 0 || c.joinPort > 65535 {
		return errors.New("join port must be in the range [1,65535]")
	}

	if c.ts < 1 || c.ts > 60000 {
		return errors.New("ts must be in the range [1,60000]")
	}

	if c.tff < 1 || c.tff > 60000 {
		return errors.New("tff must be in the range [1,60000]")
	}

	if c.tcp < 1 || c.tcp > 60000 {
		return errors.New("tcp must be in the range [1,60000]")
	}

	if c.r < 1 || c.r > 32 {
		return errors.New("r must be in the range [1,32]")
	}

	if c.idStr == "" {
		c.idStr = fmt.Sprintf("%040x", hashString(fmt.Sprintf("%s:%d", c.ip, c.port)))
	}

	if c.k < 1 || c.k > 32 {
		return errors.New("k must be in the range [1,32]")
	}

	if c.alpha < 1 || c.alpha > 32 {
		return errors.New("alpha must be in the range [1,32]")
	}

	return nil
}

// hashString returns the SHA-1 hash of a string as a big.Int
func hashString(s string) *big.Int {
	h := sha1.Sum([]byte(s))
	return new(big.Int).SetBytes(h[:])
}

func nodeID(c config) (*big.Int, error) {
	if c.idStr != "" {
		id, ok := new(big.Int).SetString(c.idStr, 16)
		if !ok {
			return nil, errors.New("failed to parse node ID")
		}

		if id.Cmp(hashMod) >= 0 || id.Sign() < 0 {
			return nil, errors.New("node ID must be in the range [0, 2^m)")
		}
		return id, nil

	}
	return nil, errors.New("node ID can be specified with -i")
}

func main() {
	c := parseFlags()
	if err := c.validate(); err != nil {
		flag.Usage()
		fmt.Fprintln(os.Stderr, "Error:", err)
		os.Exit(1)
	}

	id, err := nodeID(c)
	if err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		os.Exit(1)
	}

	self := NodeRef{
		Address: fmt.Sprintf("%s:%d", c.ip, c.port),
		ID:      id,
	}

	node := &Node{SelfRef: self, ts: time.Duration(c.ts) * time.Millisecond, tcp: time.Duration(c.tcp) * time.Millisecond, k: c.k, alpha: c.alpha, Files: make(map[string]FileCopy)}
	if c.joinIP == "" {
		node.create(c.r)
	} else {
		err := node.join(fmt.Sprintf("%s:%d", c.joinIP, c.joinPort), c.r)
		if err != nil {
			fmt.Fprintln(os.Stderr, "Error:", err)
			os.Exit(1)
		}
	}
	if startErr := startServer(node, self.Address); startErr != nil {
		fmt.Fprintln(os.Stderr, "Error:", startErr)
		os.Exit(1)
	}
	go every(time.Duration(c.ts)*time.Millisecond, node.stabilize)
	go every(time.Duration(c.tff)*time.Millisecond, node.refreshBuckets)
	go every(time.Duration(c.tcp)*time.Millisecond, node.checkPredecessor)

	fmt.Printf("Node started at %s with ID %040x\n", self.Address, self.ID)
	commandLoop(node)
}

// commandLoop reads one command per line from stdin until stdin coloses
func commandLoop(node *Node) {
	scanner := bufio.NewScanner(os.Stdin)
	fmt.Print("> ")
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) > 0 {

			switch strings.ToLower(fields[0]) {

			case "ping":

				if len(fields) != 2 {
					fmt.Println("Usage: ping <address>")
					break
				}

				var reply NodeRef
				err := call(fields[1], "Node.Ping", &Empty{}, &reply)

				if err != nil {
					fmt.Println("Error:", err)
				} else {
					fmt.Printf("Reply from %s: ID=%040x\n", reply.Address, reply.ID)
				}

			case "lookupid":

				if len(fields) != 2 {
					fmt.Println("Usage: lookupid <hex ID>")
					break
				}

				key, ok := new(big.Int).SetString(fields[1], 16)
				if !ok {
					fmt.Println("Error: invalid hex ID")
					break
				}

				foundNode, err := node.find(key, node.SelfRef)
				if err != nil {
					fmt.Println("Error:", err)
				} else {
					fmt.Printf("Owner of %040x is %s with ID %040x\n", key, foundNode.Address, foundNode.ID)
				}

			case "lookup":

				if len(fields) != 2 {
					fmt.Println("Usage: lookup <name>")
					break
				}

				key := hashString(fields[1])
				foundNode, err := node.find(key, node.SelfRef)
				if err != nil {
					fmt.Println("Error:", err)
					break
				} else {
					fmt.Printf("Owner of %s (hash %040x) is %s with ID %040x\n", fields[1], key, foundNode.Address, foundNode.ID)
				}

				reply := GetFileReply{}
				getErr := call(foundNode.Address, "Node.GetFile", &GetFileArgs{Name: fields[1]}, &reply)

				if getErr != nil {
					fmt.Println("Error:", getErr)
				}

				if reply.Found {
					fmt.Printf("Content of %s:\n%s\n", fields[1], reply.Content)
				} else {
					fmt.Printf("File %s not found on node %s\n", fields[1], foundNode.Address)
				}

			case "printstate", "state":

				node.mu.Lock()
				fmt.Printf("Self: %s, ID: %040x\n", node.SelfRef.Address, node.SelfRef.ID)
				if node.Predecessor != nil {
					fmt.Printf("Predecessor: %s, ID: %040x\n", node.Predecessor.Address, node.Predecessor.ID)
				} else {
					fmt.Println("Predecessor: nil")
				}

				for i, succ := range node.Successors {
					fmt.Printf("Successor[%d]: %s, ID: %040x\n", i, succ.Address, succ.ID)
				}

				for i, bucket := range node.Buckets {

					if len(bucket) == 0 {
						continue
					}

					fmt.Printf("Bucket[%d]:\n", i)
					for _, node := range bucket {
						fmt.Printf("  %s, ID: %040x\n", node.Address, node.ID)
					}
				}

				for name, file := range node.Files {
					if node.owns(hashString(name)) {
						fmt.Printf("File: %s, Content: %s\n", name, file.Content)
					} else {
						fmt.Printf("Copy: %s, Content: %s, Expires: %.1f seconds\n", name, file.Content, time.Until(file.Expires).Seconds())
					}
				}

				node.mu.Unlock()

			case "bench": // bench [N]: N random lookups from this node
				count := 100
				if len(fields) == 2 {
					fmt.Sscanf(fields[1], "%d", &count)
				}
				node.bench(count)

			case "storefile":

				if len(fields) != 2 {
					fmt.Println("Usage: storefile <path>")
					break
				}

				data, err := os.ReadFile(fields[1])
				if err != nil {
					fmt.Println("Error reading file:", err)
					break
				}

				name := filepath.Base(fields[1])
				owner, err := node.find(hashString(name), node.SelfRef)
				if err != nil {
					fmt.Println("Error finding owner:", err)
					break
				}

				var reply Empty
				err = call(owner.Address, "Node.Store", &StoreArgs{Name: name, Content: string(data)}, &reply)

				if err != nil {
					fmt.Println("Error storing file:", err)
				} else {
					fmt.Printf("Stored file %s on node %s (ID %040x)\n", name, owner.Address, owner.ID)
				}

			default:
				fmt.Println("Unknown command:", fields[0])
			}
		}
		fmt.Print("> ")
	}
	if err := scanner.Err(); err != nil {
		fmt.Fprintln(os.Stderr, "Error reading from stdin:", err)
	}
}
