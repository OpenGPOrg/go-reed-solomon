// Command rs-p2p is the CLI entry point for the standalone go-reed-solomon storage mesh.
package main

import (
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/OpenGPOrg/go-reed-solomon/internal/config"
)

// Build-time version metadata overridable via -ldflags.
var (
	Version = "0.1.0-dev"
	Commit  = "none"
)

type stringListFlag []string

func (f *stringListFlag) String() string {
	return strings.Join(*f, ",")
}

func (f *stringListFlag) Set(val string) error {
	for _, part := range strings.Split(val, ",") {
		trimmed := strings.TrimSpace(part)
		if trimmed != "" {
			*f = append(*f, trimmed)
		}
	}
	return nil
}

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	cmd := os.Args[1]
	args := os.Args[2:]

	switch cmd {
	case "-h", "--help", "help":
		printUsage()
	case "version":
		fmt.Printf("rs-p2p %s (commit %s)\n", Version, Commit)
	case "relay":
		runRelay(args)
	case "seed":
		runSeed(args)
	case "peer":
		runPeer(args)
	case "store", "store-activation":
		runStore(args)
	case "restore", "restore-activation":
		runRestore(args)
	default:
		fmt.Fprintf(os.Stderr, "Unknown subcommand: %q\n\n", cmd)
		printUsage()
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Println(`Usage: rs-p2p <command> [flags]

Commands:
  relay               Run a Circuit Relay v2 + Bootstrap daemon
  seed                Run a KadDHT bootstrap seed + passive storage peer
  peer                Run a passive volunteer storage daemon
  store               RS-encode and store a checkpoint (alias: store-activation)
  restore             Retrieve and reconstruct a checkpoint (alias: restore-activation)
  version             Print version and commit metadata

Run "rs-p2p <command> --help" for command-specific flags.`)
}

func runRelay(args []string) {
	fs := flag.NewFlagSet("relay", flag.ExitOnError)
	fs.String("host", "0.0.0.0", "Host interface to bind (IPv4 or IPv6)")
	fs.Int("port", config.DefaultRelayPort, "Base TCP/UDP listen port")
	fs.String("advertise-host", "", "Public IP/hostname advertised in multiaddrs")
	fs.String("dir", "", "Directory to store persistent peer.key")
	fs.String("psk", "", "Optional private network PSK")
	fs.Int("max-reservations", config.DefaultRelayMaxReservations, "Max concurrent relay reservations")
	fs.Int("max-circuits", config.DefaultRelayMaxCircuits, "Max concurrent circuit connections")
	fs.Int64("max-circuit-bytes", config.DefaultRelayMaxCircuitBytes, "Max bytes transferred per circuit")
	_ = fs.Parse(args)

	fmt.Fprintln(os.Stderr, "rs-p2p relay: scaffold only — go-libp2p runtime pending Step 0/Step 1")
	os.Exit(1)
}

func runSeed(args []string) {
	fs := flag.NewFlagSet("seed", flag.ExitOnError)
	fs.String("node-id", "seed_bootstrap", "Unique node identifier")
	fs.String("host", "0.0.0.0", "Host interface to bind (IPv4 or IPv6)")
	fs.Int("port", config.DefaultP2PPort, "Base TCP/UDP listen port")
	fs.String("advertise-host", "", "Reachable LAN/WAN host advertised in multiaddrs")
	var seeds, relays stringListFlag
	fs.Var(&seeds, "seeds", "Bootstrap peer multiaddr (repeatable or comma-separated)")
	fs.Var(&relays, "relays", "Circuit Relay v2 multiaddr (repeatable or comma-separated)")
	fs.String("psk", "", "Optional private network PSK")
	fs.String("dir", "", "Directory to store chunks, peer.key, and DHT state")
	fs.Float64("timeout", 0, "Override RPC/DHT timeout in seconds")
	_ = fs.Parse(args)

	fmt.Fprintln(os.Stderr, "rs-p2p seed: scaffold only — go-libp2p runtime pending Step 0/Step 1")
	os.Exit(1)
}

func runPeer(args []string) {
	fs := flag.NewFlagSet("peer", flag.ExitOnError)
	nodeID := fs.String("node-id", "", "Unique node identifier (required)")
	fs.String("host", "0.0.0.0", "Host interface to bind (IPv4 or IPv6)")
	fs.Int("port", config.DefaultP2PPort, "Base TCP/UDP listen port")
	fs.String("advertise-host", "", "Reachable LAN/WAN host advertised in multiaddrs")
	var seeds, relays stringListFlag
	fs.Var(&seeds, "seeds", "Bootstrap peer multiaddr (repeatable or comma-separated)")
	fs.Var(&relays, "relays", "Circuit Relay v2 multiaddr (repeatable or comma-separated)")
	fs.String("psk", "", "Optional private network PSK")
	fs.String("dir", "", "Directory to store chunks, peer.key, and DHT state")
	fs.Float64("timeout", 0, "Override RPC/DHT timeout in seconds")
	_ = fs.Parse(args)

	if strings.TrimSpace(*nodeID) == "" {
		fmt.Fprintln(os.Stderr, "error: --node-id is required")
		os.Exit(1)
	}
	fmt.Fprintln(os.Stderr, "rs-p2p peer: scaffold only — go-libp2p runtime pending Step 0/Step 1")
	os.Exit(1)
}

func runStore(args []string) {
	fs := flag.NewFlagSet("store", flag.ExitOnError)
	fs.String("checkpoint-id", "", "Optional checkpoint ID")
	var seeds, relays stringListFlag
	fs.Var(&seeds, "seeds", "Bootstrap passive peer multiaddr (required; repeatable or comma-separated)")
	fs.Var(&relays, "relays", "Circuit Relay v2 multiaddr (repeatable or comma-separated)")
	fs.String("psk", "", "Optional private network PSK")
	fs.Int("k", config.DefaultK, "Data shards (k)")
	fs.Int("m", config.DefaultM, "Parity shards (m)")
	fs.String("serializer", "tensor", "Activation serializer: tensor, raw, or json")
	fs.Float64("timeout", 0, "Override store RPC/DHT timeout in seconds")
	_ = fs.Parse(args)

	if fs.NArg() < 1 {
		fmt.Fprintln(os.Stderr, "error: input file path is required")
		os.Exit(1)
	}
	if len(seeds) == 0 {
		fmt.Fprintln(os.Stderr, "error: --seeds is required")
		os.Exit(1)
	}
	fmt.Fprintln(os.Stderr, "rs-p2p store: scaffold only — go-libp2p runtime pending Step 0/Step 1")
	os.Exit(1)
}

func runRestore(args []string) {
	fs := flag.NewFlagSet("restore", flag.ExitOnError)
	outPath := fs.String("out", "", "Path to write restored data (required)")
	var seeds, relays stringListFlag
	fs.Var(&seeds, "seeds", "Bootstrap passive peer multiaddr (required; repeatable or comma-separated)")
	fs.Var(&relays, "relays", "Circuit Relay v2 multiaddr (repeatable or comma-separated)")
	fs.String("psk", "", "Optional private network PSK")
	fs.String("serializer", "tensor", "Activation serializer: tensor, raw, or json")
	fs.Float64("timeout", 0, "Override restore/chunk/DHT timeout in seconds")
	_ = fs.Parse(args)

	if fs.NArg() < 1 {
		fmt.Fprintln(os.Stderr, "error: checkpoint ID is required")
		os.Exit(1)
	}
	if strings.TrimSpace(*outPath) == "" {
		fmt.Fprintln(os.Stderr, "error: --out is required")
		os.Exit(1)
	}
	if len(seeds) == 0 {
		fmt.Fprintln(os.Stderr, "error: --seeds is required")
		os.Exit(1)
	}
	fmt.Fprintln(os.Stderr, "rs-p2p restore: scaffold only — go-libp2p runtime pending Step 0/Step 1")
	os.Exit(1)
}
