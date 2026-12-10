package main

import (
	"errors"
	"flag"
	"fmt"
	"net"
)

// Config holds every command-line input in one place.

type Config struct {
	IP       string
	Port     int
	JoinIP   string // ja
	JoinPort int    // jp
	TS       int
	TFF      int
	TCP      int
	R        int
	ID       string
}

// parseFlags reads the command line into a Config.
// --ts --tff --tcp -r are accepted so the same start command works for Chord
// and Kademlia; Kademlia does not use them.
func parseFlags() Config {
	var c Config
	flag.StringVar(&c.IP, "a", "", "IP address to bind to and advertise (required)")
	flag.IntVar(&c.Port, "p", 0, "port to bind to and listen on (required)")
	flag.StringVar(&c.JoinIP, "ja", "", "IP address of an existing node to join")
	flag.IntVar(&c.JoinPort, "jp", 0, "port of an existing node to join")
	flag.IntVar(&c.TS, "ts", 0, "accepted, not used by Kademlia")
	flag.IntVar(&c.TFF, "tff", 0, "accepted, not used by Kademlia")
	flag.IntVar(&c.TCP, "tcp", 0, "accepted, not used by Kademlia")
	flag.IntVar(&c.R, "r", 0, "accepted, not used by Kademlia")
	flag.StringVar(&c.ID, "i", "", "optional ID that overrides the SHA1 of ip:port")
	flag.Parse()
	return c
}

// validateAddr checks -a and -p.
func validateAddr(ip string, port int) error {
	if ip == "" {
		return errors.New("-a is required")
	}
	if net.ParseIP(ip) == nil {
		return fmt.Errorf("-a %q is not a valid IP address", ip)
	}
	if port < 1 || port > 65535 {
		return fmt.Errorf("-p must be in [1,65535], got %d", port)
	}
	return nil

}

// validateJoin checks --ja and --jp: both given, or neither.
func validateJoin(ja string, jp int) error {
	if ja == "" && jp == 0 {
		return nil // no join: start a new ring
	}
	if ja == "" || jp == 0 {
		return errors.New("--ja and --jp must be given together")
	}
	return validateAddr(ja, jp)
}

// checkRange checks that a number is inside [min,max].
func checkRange(name string, v, min, max int) error {
	if v < min || v > max {
		return fmt.Errorf("%s must be in [%d,%d], got %d", name, min, max, v)
	}
	return nil
}

// validate runs every check and returns the first error.
func validate(c Config) error {
	if err := validateAddr(c.IP, c.Port); err != nil {
		return err
	}

	if err := validateJoin(c.JoinIP, c.JoinPort); err != nil {
		return err
	}
	return nil
}
