// Command rs-p2p is the CLI entry point for the standalone go-reed-solomon storage mesh.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/OpenGPOrg/go-reed-solomon/internal/config"
	"github.com/OpenGPOrg/go-reed-solomon/internal/p2p"
	"github.com/OpenGPOrg/go-reed-solomon/internal/raid"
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

	var err error
	switch cmd {
	case "-h", "--help", "help":
		printUsage()
	case "version":
		fmt.Printf("rs-p2p %s (commit %s)\n", Version, Commit)
	case "relay":
		err = runRelay(args)
	case "seed":
		err = runSeed(args)
	case "peer":
		err = runPeer(args)
	case "store", "store-activation":
		err = runStore(args)
	case "restore", "restore-activation":
		err = runRestore(args)
	default:
		fmt.Fprintf(os.Stderr, "Unknown subcommand: %q\n\n", cmd)
		printUsage()
		os.Exit(1)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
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

func applyTimeoutOverride(t config.Timeouts, sec float64) config.Timeouts {
	if sec <= 0 {
		return t
	}
	d := time.Duration(sec * float64(time.Second))
	t.DHT = d
	t.StoreChunk = d
	t.StoreCheckpoint = d
	t.GetChunk = d
	t.Restore = d
	return t
}

func printPeerEndpoints(label, nodeID string, peerID string, listen, relayed []string) {
	if nodeID != "" {
		fmt.Printf("%s [%s] running (PeerID: %s)\n", label, nodeID, peerID)
	} else {
		fmt.Printf("%s running (PeerID: %s)\n", label, peerID)
	}
	for _, addr := range listen {
		fmt.Printf("  listen:  %s\n", addr)
	}
	for _, addr := range relayed {
		fmt.Printf("  relayed: %s\n", addr)
	}
}

func runRelay(args []string) error {
	fs := flag.NewFlagSet("relay", flag.ExitOnError)
	host := fs.String("host", "", "Host interface to bind (default: dual-stack IPv4+IPv6)")
	port := fs.Int("port", config.DefaultRelayPort, "Base TCP/UDP listen port")
	advertiseHost := fs.String("advertise-host", "", "Public IP/hostname advertised in multiaddrs")
	dir := fs.String("dir", "", "Directory to store persistent peer.key")
	psk := fs.String("psk", "", "Optional private network PSK (string, hex, V1 format, or file path)")
	maxReservations := fs.Int("max-reservations", config.DefaultRelayMaxReservations, "Max concurrent relay reservations")
	maxCircuits := fs.Int("max-circuits", config.DefaultRelayMaxCircuits, "Max concurrent circuit connections")
	maxCircuitBytes := fs.Int64("max-circuit-bytes", config.DefaultRelayMaxCircuitBytes, "Max bytes transferred per circuit")
	_ = fs.Parse(args)

	relayDir := strings.TrimSpace(*dir)
	if relayDir == "" {
		relayDir = filepath.Join("volunteer_storage", "relay")
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	cfg := p2p.DefaultNodeConfig(p2p.RoleRelay)
	cfg.NodeID = "relay"
	cfg.ListenHost = *host
	cfg.ListenPort = *port
	cfg.AdvertiseHost = *advertiseHost
	cfg.KeyPath = filepath.Join(relayDir, "peer.key")
	cfg.PSK = *psk
	cfg.MaxReservations = *maxReservations
	cfg.MaxCircuits = *maxCircuits
	cfg.MaxCircuitBytes = *maxCircuitBytes

	node, err := p2p.NewNode(ctx, cfg)
	if err != nil {
		return fmt.Errorf("start relay node: %w", err)
	}
	defer node.Close()

	printPeerEndpoints("Circuit Relay v2 node", "", node.PeerID().String(), node.ListenAddrs(), nil)
	<-ctx.Done()
	return nil
}

func runSeed(args []string) error {
	fs := flag.NewFlagSet("seed", flag.ExitOnError)
	nodeID := fs.String("node-id", "seed_bootstrap", "Unique node identifier")
	host := fs.String("host", "", "Host interface to bind (default: dual-stack IPv4+IPv6)")
	port := fs.Int("port", config.DefaultP2PPort, "Base TCP/UDP listen port")
	advertiseHost := fs.String("advertise-host", "", "Reachable LAN/WAN host advertised in multiaddrs")
	var seeds, relays stringListFlag
	fs.Var(&seeds, "seeds", "Bootstrap peer multiaddr (repeatable or comma-separated)")
	fs.Var(&relays, "relays", "Circuit Relay v2 multiaddr (repeatable or comma-separated)")
	psk := fs.String("psk", "", "Optional private network PSK (string, hex, V1 format, or file path)")
	dir := fs.String("dir", "", "Directory to store chunks, peer.key, and DHT state")
	timeoutSec := fs.Float64("timeout", 0, "Override RPC/DHT timeout in seconds")
	_ = fs.Parse(args)

	return runPassivePeer(p2p.RoleSeed, "KadDHT Bootstrap Seed", *nodeID, *host, *port, *advertiseHost, *dir, seeds, relays, *psk, *timeoutSec)
}

func runPeer(args []string) error {
	fs := flag.NewFlagSet("peer", flag.ExitOnError)
	nodeID := fs.String("node-id", "", "Unique node identifier (required)")
	host := fs.String("host", "", "Host interface to bind (default: dual-stack IPv4+IPv6)")
	port := fs.Int("port", config.DefaultP2PPort, "Base TCP/UDP listen port")
	advertiseHost := fs.String("advertise-host", "", "Reachable LAN/WAN host advertised in multiaddrs")
	var seeds, relays stringListFlag
	fs.Var(&seeds, "seeds", "Bootstrap peer multiaddr (repeatable or comma-separated)")
	fs.Var(&relays, "relays", "Circuit Relay v2 multiaddr (repeatable or comma-separated)")
	psk := fs.String("psk", "", "Optional private network PSK (string, hex, V1 format, or file path)")
	dir := fs.String("dir", "", "Directory to store chunks, peer.key, and DHT state")
	timeoutSec := fs.Float64("timeout", 0, "Override RPC/DHT timeout in seconds")
	_ = fs.Parse(args)

	if strings.TrimSpace(*nodeID) == "" {
		return fmt.Errorf("--node-id is required")
	}
	return runPassivePeer(p2p.RolePeer, "Volunteer Peer", *nodeID, *host, *port, *advertiseHost, *dir, seeds, relays, *psk, *timeoutSec)
}

func runPassivePeer(
	role p2p.Role,
	label string,
	nodeID string,
	host string,
	port int,
	advertiseHost string,
	dir string,
	seeds []string,
	relays []string,
	psk string,
	timeoutSec float64,
) error {
	storageDir := strings.TrimSpace(dir)
	if storageDir == "" {
		storageDir = filepath.Join("volunteer_storage", nodeID)
	}
	timeouts := applyTimeoutOverride(config.DefaultTimeouts(), timeoutSec)

	srv, err := raid.NewPeerServer(raid.PeerServerConfig{
		NodeID:        nodeID,
		Role:          role,
		Host:          host,
		Port:          port,
		AdvertiseHost: advertiseHost,
		StorageDir:    storageDir,
		SeedAddrs:     seeds,
		RelayAddrs:    relays,
		PSK:           psk,
		Timeouts:      timeouts,
	})
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := srv.Start(ctx); err != nil {
		return err
	}
	defer srv.Close()

	printPeerEndpoints(label, nodeID, srv.PeerID().String(), srv.ListenAddrs(), srv.RelayedAddrs())
	<-ctx.Done()
	return nil
}

func runStore(args []string) error {
	fs := flag.NewFlagSet("store", flag.ExitOnError)
	checkpointID := fs.String("checkpoint-id", "", "Optional checkpoint ID")
	var seeds, relays stringListFlag
	fs.Var(&seeds, "seeds", "Bootstrap passive peer multiaddr (required; repeatable or comma-separated)")
	fs.Var(&relays, "relays", "Circuit Relay v2 multiaddr (repeatable or comma-separated)")
	psk := fs.String("psk", "", "Optional private network PSK (string, hex, V1 format, or file path)")
	k := fs.Int("k", config.DefaultK, "Data shards (k)")
	m := fs.Int("m", config.DefaultM, "Parity shards (m)")
	serName := fs.String("serializer", "tensor", "Activation serializer: tensor, raw, or json")
	timeoutSec := fs.Float64("timeout", 0, "Override store RPC/DHT timeout in seconds")
	_ = fs.Parse(args)

	if fs.NArg() < 1 {
		return fmt.Errorf("input file path is required")
	}
	if len(seeds) == 0 {
		return fmt.Errorf("--seeds is required")
	}

	inPath := fs.Arg(0)
	data, err := os.ReadFile(inPath)
	if err != nil {
		return fmt.Errorf("read input file %q: %w", inPath, err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	timeouts := applyTimeoutOverride(config.DefaultTimeouts(), *timeoutSec)
	client, err := raid.NewClient(ctx, raid.ClientConfig{
		Host:       "",
		Port:       0,
		SeedAddrs:  seeds,
		RelayAddrs: relays,
		PSK:        *psk,
		Timeouts:   timeouts,
	})
	if err != nil {
		return err
	}
	defer client.Close()

	manifest, err := client.StoreCheckpoint(ctx, data, raid.StoreOptions{
		CheckpointID: *checkpointID,
		K:            *k,
		M:            *m,
		Serializer:   *serName,
		Metadata: map[string]any{
			"filename": filepath.Base(inPath),
			"size":     len(data),
		},
	})
	if err != nil {
		return err
	}

	fmt.Printf("Stored checkpoint: %s\n", manifest.CheckpointID)
	fmt.Printf("  Coordinator: %s\n", manifest.CoordinatorEndpoint)
	for _, chk := range manifest.Chunks {
		target := chk.PeerID
		if target == "" {
			target = chk.Endpoint
		}
		fmt.Printf("  - Chunk #%d (%s) -> %s\n", chk.ChunkIndex, chk.ChunkType, target)
	}
	return nil
}

func runRestore(args []string) error {
	fs := flag.NewFlagSet("restore", flag.ExitOnError)
	outPath := fs.String("out", "", "Path to write restored data (required)")
	var seeds, relays stringListFlag
	fs.Var(&seeds, "seeds", "Bootstrap passive peer multiaddr (required; repeatable or comma-separated)")
	fs.Var(&relays, "relays", "Circuit Relay v2 multiaddr (repeatable or comma-separated)")
	psk := fs.String("psk", "", "Optional private network PSK (string, hex, V1 format, or file path)")
	serName := fs.String("serializer", "tensor", "Activation serializer: tensor, raw, or json")
	timeoutSec := fs.Float64("timeout", 0, "Override restore/chunk/DHT timeout in seconds")
	_ = fs.Parse(args)

	if fs.NArg() < 1 {
		return fmt.Errorf("checkpoint ID is required")
	}
	if strings.TrimSpace(*outPath) == "" {
		return fmt.Errorf("--out is required")
	}
	if len(seeds) == 0 {
		return fmt.Errorf("--seeds is required")
	}

	chkID := fs.Arg(0)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	timeouts := applyTimeoutOverride(config.DefaultTimeouts(), *timeoutSec)
	client, err := raid.NewClient(ctx, raid.ClientConfig{
		Host:       "",
		Port:       0,
		SeedAddrs:  seeds,
		RelayAddrs: relays,
		PSK:        *psk,
		Timeouts:   timeouts,
	})
	if err != nil {
		return err
	}
	defer client.Close()

	payload, meta, err := client.RestoreCheckpoint(ctx, raid.RestoreOptions{
		CheckpointID: chkID,
		Serializer:   *serName,
	})
	if err != nil {
		return err
	}

	if err := writeFileAtomic(*outPath, payload); err != nil {
		return fmt.Errorf("write restored file %q: %w", *outPath, err)
	}

	metaJSON, _ := json.Marshal(meta)
	fmt.Printf("Restored checkpoint [%s] to: %s (%d bytes)\n", chkID, *outPath, len(payload))
	fmt.Printf("  Metadata: %s\n", string(metaJSON))
	return nil
}

func writeFileAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".rs-restore-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	cleanup = false
	return nil
}
