// Command rs-p2p is the CLI entry point for the standalone go-reed-solomon storage mesh.
package main

import (
	"context"
	"encoding/json"
	"errors"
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
	case "client-daemon":
		err = runClientDaemon(args)
	default:
		fmt.Fprintf(os.Stderr, "Unknown subcommand: %q\n\n", cmd)
		printUsage()
		os.Exit(1)
	}
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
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
  client-daemon       Run persistent non-storage HTTP client sidecar (dht.ModeClient)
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
	noRelay := fs.Bool("no-relay", false, "Disable relay servers completely (direct P2P only)")
	noRelayMedia := fs.Bool("no-relay-media", false, "Allow relay for signaling/DCUtR only; forbid chunk data over relay")
	psk := fs.String("psk", "", "Optional private network PSK (string, hex, V1 format, or file path)")
	dir := fs.String("dir", "", "Directory to store chunks, peer.key, and DHT state")
	timeoutSec := fs.Float64("timeout", 0, "Override RPC/DHT timeout in seconds")
	_ = fs.Parse(args)

	return runPassivePeer(p2p.RoleSeed, "KadDHT Bootstrap Seed", *nodeID, *host, *port, *advertiseHost, *dir, seeds, relays, *noRelay, *noRelayMedia, *psk, *timeoutSec)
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
	noRelay := fs.Bool("no-relay", false, "Disable relay servers completely (direct P2P only)")
	noRelayMedia := fs.Bool("no-relay-media", false, "Allow relay for signaling/DCUtR only; forbid chunk data over relay")
	psk := fs.String("psk", "", "Optional private network PSK (string, hex, V1 format, or file path)")
	dir := fs.String("dir", "", "Directory to store chunks, peer.key, and DHT state")
	timeoutSec := fs.Float64("timeout", 0, "Override RPC/DHT timeout in seconds")
	_ = fs.Parse(args)

	if strings.TrimSpace(*nodeID) == "" {
		return fmt.Errorf("--node-id is required")
	}
	return runPassivePeer(p2p.RolePeer, "Volunteer Peer", *nodeID, *host, *port, *advertiseHost, *dir, seeds, relays, *noRelay, *noRelayMedia, *psk, *timeoutSec)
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
	noRelay bool,
	noRelayMedia bool,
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
		NoRelay:       noRelay,
		NoRelayMedia:  noRelayMedia,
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

type storeCLIOptions struct {
	inputPath    string
	checkpointID string
	host         string
	seeds        []string
	relays       []string
	noRelay      bool
	noRelayMedia bool
	psk          string
	k            int
	m            int
	serializer   string
	timeoutSec   float64
}

func parseStoreFlags(args []string) (storeCLIOptions, error) {
	fs := flag.NewFlagSet("store", flag.ContinueOnError)
	inputPath := fs.String("input", "", "Path to input file to store (required)")
	checkpointID := fs.String("checkpoint-id", "", "Optional checkpoint ID")
	host := fs.String("host", "", "Host interface to bind (default: dual-stack IPv4+IPv6)")
	var seeds, relays stringListFlag
	fs.Var(&seeds, "seeds", "Bootstrap passive peer multiaddr (required; repeatable or comma-separated)")
	fs.Var(&relays, "relays", "Circuit Relay v2 multiaddr (repeatable or comma-separated)")
	noRelay := fs.Bool("no-relay", false, "Disable relay servers completely (direct P2P only)")
	noRelayMedia := fs.Bool("no-relay-media", false, "Allow relay for signaling/DCUtR only; forbid chunk data over relay")
	psk := fs.String("psk", "", "Optional private network PSK (string, hex, V1 format, or file path)")
	k := fs.Int("k", config.DefaultK, "Data shards (k)")
	m := fs.Int("m", config.DefaultM, "Parity shards (m)")
	serName := fs.String("serializer", "tensor", "Activation serializer: tensor, raw, or json")
	timeoutSec := fs.Float64("timeout", 0, "Override store RPC/DHT timeout in seconds")
	if err := fs.Parse(args); err != nil {
		return storeCLIOptions{}, err
	}

	resolvedInput := strings.TrimSpace(*inputPath)
	if resolvedInput != "" {
		if fs.NArg() > 0 {
			return storeCLIOptions{}, fmt.Errorf("unexpected positional arguments %v when --input is set", fs.Args())
		}
	} else {
		switch fs.NArg() {
		case 0:
			return storeCLIOptions{}, fmt.Errorf("--input is required")
		case 1:
			resolvedInput = strings.TrimSpace(fs.Arg(0))
			if resolvedInput == "" {
				return storeCLIOptions{}, fmt.Errorf("--input is required")
			}
		default:
			return storeCLIOptions{}, fmt.Errorf("unexpected positional arguments %v; pass --input <path>", fs.Args())
		}
	}

	if len(seeds) == 0 {
		return storeCLIOptions{}, fmt.Errorf("--seeds is required")
	}

	return storeCLIOptions{
		inputPath:    resolvedInput,
		checkpointID: *checkpointID,
		host:         *host,
		seeds:        seeds,
		relays:       relays,
		noRelay:      *noRelay,
		noRelayMedia: *noRelayMedia,
		psk:          *psk,
		k:            *k,
		m:            *m,
		serializer:   *serName,
		timeoutSec:   *timeoutSec,
	}, nil
}

func runStore(args []string) error {
	opts, err := parseStoreFlags(args)
	if err != nil {
		return err
	}

	info, err := os.Stat(opts.inputPath)
	if err != nil {
		return fmt.Errorf("stat input file %q: %w", opts.inputPath, err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	timeouts := applyTimeoutOverride(config.DefaultTimeouts(), opts.timeoutSec)
	client, err := raid.NewClient(ctx, raid.ClientConfig{
		Host:         opts.host,
		Port:         0,
		SeedAddrs:    opts.seeds,
		RelayAddrs:   opts.relays,
		NoRelay:      opts.noRelay,
		NoRelayMedia: opts.noRelayMedia,
		PSK:          opts.psk,
		Timeouts:     timeouts,
	})
	if err != nil {
		return err
	}
	defer client.Close()

	storeOpts := raid.StoreOptions{
		CheckpointID: opts.checkpointID,
		K:            opts.k,
		M:            opts.m,
		Serializer:   opts.serializer,
		Metadata: map[string]any{
			"filename": filepath.Base(opts.inputPath),
			"size":     info.Size(),
		},
		Progress: true,
	}

	var manifest *raid.CheckpointManifest
	if opts.serializer == "raw" {
		manifest, err = client.StoreCheckpointFile(ctx, opts.inputPath, storeOpts)
	} else {
		data, rerr := os.ReadFile(opts.inputPath)
		if rerr != nil {
			return fmt.Errorf("read input file %q: %w", opts.inputPath, rerr)
		}
		manifest, err = client.StoreCheckpoint(ctx, data, storeOpts)
	}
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

type restoreCLIOptions struct {
	checkpointID string
	outPath      string
	host         string
	seeds        []string
	relays       []string
	noRelay      bool
	noRelayMedia bool
	psk          string
	serializer   string
	timeoutSec   float64
}

func parseRestoreFlags(args []string) (restoreCLIOptions, error) {
	fs := flag.NewFlagSet("restore", flag.ContinueOnError)
	checkpointID := fs.String("checkpoint-id", "", "Checkpoint ID to restore (required)")
	outPath := fs.String("out", "", "Path to write restored data (required)")
	host := fs.String("host", "", "Host interface to bind (default: dual-stack IPv4+IPv6)")
	var seeds, relays stringListFlag
	fs.Var(&seeds, "seeds", "Bootstrap passive peer multiaddr (required; repeatable or comma-separated)")
	fs.Var(&relays, "relays", "Circuit Relay v2 multiaddr (repeatable or comma-separated)")
	noRelay := fs.Bool("no-relay", false, "Disable relay servers completely (direct P2P only)")
	noRelayMedia := fs.Bool("no-relay-media", false, "Allow relay for signaling/DCUtR only; forbid chunk data over relay")
	psk := fs.String("psk", "", "Optional private network PSK (string, hex, V1 format, or file path)")
	serName := fs.String("serializer", "tensor", "Activation serializer: tensor, raw, or json")
	timeoutSec := fs.Float64("timeout", 0, "Override restore/chunk/DHT timeout in seconds")
	if err := fs.Parse(args); err != nil {
		return restoreCLIOptions{}, err
	}

	resolvedID := strings.TrimSpace(*checkpointID)
	if resolvedID != "" {
		if fs.NArg() > 0 {
			return restoreCLIOptions{}, fmt.Errorf("unexpected positional arguments %v when --checkpoint-id is set", fs.Args())
		}
	} else {
		switch fs.NArg() {
		case 0:
			return restoreCLIOptions{}, fmt.Errorf("--checkpoint-id is required")
		case 1:
			resolvedID = strings.TrimSpace(fs.Arg(0))
			if resolvedID == "" {
				return restoreCLIOptions{}, fmt.Errorf("--checkpoint-id is required")
			}
		default:
			return restoreCLIOptions{}, fmt.Errorf("unexpected positional arguments %v; pass --checkpoint-id <id>", fs.Args())
		}
	}

	if strings.TrimSpace(*outPath) == "" {
		return restoreCLIOptions{}, fmt.Errorf("--out is required")
	}
	if len(seeds) == 0 {
		return restoreCLIOptions{}, fmt.Errorf("--seeds is required")
	}

	return restoreCLIOptions{
		checkpointID: resolvedID,
		outPath:      *outPath,
		host:         *host,
		seeds:        seeds,
		relays:       relays,
		noRelay:      *noRelay,
		noRelayMedia: *noRelayMedia,
		psk:          *psk,
		serializer:   *serName,
		timeoutSec:   *timeoutSec,
	}, nil
}

func runRestore(args []string) error {
	opts, err := parseRestoreFlags(args)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	timeouts := applyTimeoutOverride(config.DefaultTimeouts(), opts.timeoutSec)
	client, err := raid.NewClient(ctx, raid.ClientConfig{
		Host:         opts.host,
		Port:         0,
		SeedAddrs:    opts.seeds,
		RelayAddrs:   opts.relays,
		NoRelay:      opts.noRelay,
		NoRelayMedia: opts.noRelayMedia,
		PSK:          opts.psk,
		Timeouts:     timeouts,
	})
	if err != nil {
		return err
	}
	defer client.Close()

	restoreOpts := raid.RestoreOptions{
		CheckpointID: opts.checkpointID,
		Serializer:   opts.serializer,
		Progress:     true,
	}

	var (
		nBytes int64
		meta   map[string]any
	)
	if opts.serializer == "raw" {
		nBytes, meta, err = client.RestoreCheckpointFile(ctx, opts.outPath, restoreOpts)
		if err != nil {
			return err
		}
	} else {
		var payload []byte
		payload, meta, err = client.RestoreCheckpoint(ctx, restoreOpts)
		if err != nil {
			return err
		}
		if err := writeFileAtomic(opts.outPath, payload); err != nil {
			return fmt.Errorf("write restored file %q: %w", opts.outPath, err)
		}
		nBytes = int64(len(payload))
	}

	metaJSON, _ := json.Marshal(meta)
	fmt.Printf("Restored checkpoint [%s] to: %s (%d bytes)\n", opts.checkpointID, opts.outPath, nBytes)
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
