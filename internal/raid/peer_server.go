package raid

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"

	"github.com/OpenGPOrg/go-reed-solomon/internal/config"
	"github.com/OpenGPOrg/go-reed-solomon/internal/p2p"
	"github.com/OpenGPOrg/go-reed-solomon/internal/storage"
)

const knownPeersFilename = "known_peers.json"

// PeerServerConfig configures a passive volunteer storage node (seed or peer).
type PeerServerConfig struct {
	NodeID          string
	Role            p2p.Role
	Host            string
	Port            int
	AdvertiseHost   string
	StorageDir      string
	SeedAddrs       []string
	RelayAddrs      []string
	NoRelay         bool
	NoRelayMedia    bool
	PSK             string
	RefreshInterval time.Duration
	Timeouts        config.Timeouts
}

// PeerServer bundles DiskStorage, a go-libp2p Node, the storage RPC Service,
// atomic known_peers.json persistence, and periodic DHT/relay maintenance.
type PeerServer struct {
	cfg     PeerServerConfig
	store   *storage.DiskStorage
	node    *p2p.Node
	service *Service
	logger  *slog.Logger

	maintCancel context.CancelFunc
	maintWG     sync.WaitGroup

	started   bool
	closeOnce sync.Once
	closeErr  error
}

// NewPeerServer validates cfg and initializes local disk storage for the peer.
func NewPeerServer(cfg PeerServerConfig) (*PeerServer, error) {
	if strings.TrimSpace(cfg.NodeID) == "" {
		return nil, errors.New("node_id must not be empty")
	}
	if cfg.Role == "" {
		cfg.Role = p2p.RolePeer
	}
	if cfg.Role != p2p.RoleSeed && cfg.Role != p2p.RolePeer {
		return nil, fmt.Errorf("invalid peer server role %q (expected seed or peer)", cfg.Role)
	}
	if strings.TrimSpace(cfg.StorageDir) == "" {
		cfg.StorageDir = filepath.Join("volunteer_storage", cfg.NodeID)
	}
	if cfg.RefreshInterval <= 0 {
		cfg.RefreshInterval = config.DHTRefreshInterval
	}
	cfg.Timeouts = withDefaultTimeouts(cfg.Timeouts)

	store, err := storage.NewDiskStorage(cfg.StorageDir, cfg.NodeID)
	if err != nil {
		return nil, fmt.Errorf("init disk storage: %w", err)
	}
	return &PeerServer{
		cfg:    cfg,
		store:  store,
		logger: slog.Default().With("component", "peer-server", "node_id", cfg.NodeID),
	}, nil
}

// Start launches the go-libp2p node, registers storage RPC handlers, persists
// known peers, and begins periodic relay/DHT maintenance.
func (ps *PeerServer) Start(ctx context.Context) error {
	if ps.started {
		return nil
	}

	persisted := loadKnownPeers(ps.knownPeersPath())
	seeds := dedupeStrings(append(append([]string(nil), ps.cfg.SeedAddrs...), persisted...))

	nodeCfg := p2p.DefaultNodeConfig(ps.cfg.Role)
	nodeCfg.NodeID = ps.cfg.NodeID
	nodeCfg.ListenHost = ps.cfg.Host
	nodeCfg.ListenPort = ps.cfg.Port
	nodeCfg.AdvertiseHost = ps.cfg.AdvertiseHost
	nodeCfg.KeyPath = filepath.Join(ps.cfg.StorageDir, "peer.key")
	nodeCfg.SeedAddrs = seeds
	nodeCfg.RelayAddrs = ps.cfg.RelayAddrs
	nodeCfg.NoRelay = ps.cfg.NoRelay
	nodeCfg.NoRelayMedia = ps.cfg.NoRelayMedia
	nodeCfg.PSK = ps.cfg.PSK
	nodeCfg.Timeouts = ps.cfg.Timeouts

	node, err := p2p.NewNode(ctx, nodeCfg)
	if err != nil {
		return fmt.Errorf("start p2p node: %w", err)
	}

	svc := NewService(node, ps.store, ps.cfg.Timeouts)
	svc.RegisterHandlers(node)

	ps.node = node
	ps.service = svc
	ps.started = true

	ps.saveKnownPeers()

	maintCtx, cancel := context.WithCancel(context.Background())
	ps.maintCancel = cancel
	ps.maintWG.Add(1)
	go ps.maintenanceLoop(maintCtx)

	ps.logger.Info(
		"passive peer started",
		"peer_id", node.PeerID().String(),
		"listen", node.ListenAddrs(),
		"relayed", node.RelayedAddrs(),
	)
	return nil
}

// Close stops background maintenance, persists known_peers.json, and closes the p2p node.
func (ps *PeerServer) Close() error {
	if ps == nil {
		return nil
	}
	ps.closeOnce.Do(func() {
		if ps.maintCancel != nil {
			ps.maintCancel()
		}
		ps.maintWG.Wait()
		if ps.started {
			ps.saveKnownPeers()
		}
		if ps.node != nil {
			ps.closeErr = ps.node.Close()
		}
		ps.started = false
	})
	return ps.closeErr
}

// PeerID returns the node's peer ID.
func (ps *PeerServer) PeerID() peer.ID { return ps.node.PeerID() }

// ListenAddrs returns direct full /p2p/<id> multiaddr strings.
func (ps *PeerServer) ListenAddrs() []string { return ps.node.ListenAddrs() }

// RelayedAddrs returns active /p2p-circuit/p2p/<id> multiaddr strings.
func (ps *PeerServer) RelayedAddrs() []string { return ps.node.RelayedAddrs() }

// AllAddrs returns deduplicated direct and relayed full /p2p/<id> multiaddr strings.
func (ps *PeerServer) AllAddrs() []string { return ps.node.AllAddrs() }

// PrimaryAddr returns the preferred reachable multiaddr string for this peer.
func (ps *PeerServer) PrimaryAddr() string { return ps.node.PrimaryAddr() }

// Storage returns the underlying DiskStorage.
func (ps *PeerServer) Storage() *storage.DiskStorage { return ps.store }

// Node returns the underlying p2p.Node.
func (ps *PeerServer) Node() *p2p.Node { return ps.node }

// Service returns the underlying storage RPC Service.
func (ps *PeerServer) Service() *Service { return ps.service }

func (ps *PeerServer) knownPeersPath() string {
	return filepath.Join(ps.cfg.StorageDir, knownPeersFilename)
}

func (ps *PeerServer) saveKnownPeers() {
	if ps.node == nil {
		return
	}
	addrs := ps.node.ExportKnownPeerAddrs()
	if err := saveKnownPeersAtomic(ps.knownPeersPath(), addrs); err != nil {
		ps.logger.Debug("failed saving known_peers.json", "err", err)
	}
}

func (ps *PeerServer) maintenanceLoop(ctx context.Context) {
	defer ps.maintWG.Done()
	ticker := time.NewTicker(ps.cfg.RefreshInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			rctx, cancel := context.WithTimeout(ctx, ps.cfg.Timeouts.DHT)
			ps.node.EnsureRelayReservations(rctx)
			_ = ps.node.RefreshDHT(rctx)
			cancel()
			ps.saveKnownPeers()
		}
	}
}

func saveKnownPeersAtomic(path string, addrs []string) error {
	if addrs == nil {
		addrs = []string{}
	}
	raw, err := json.MarshalIndent(addrs, "", "  ")
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".known_peers.*.tmp")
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

	if _, err := tmp.Write(raw); err != nil {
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

func loadKnownPeers(path string) []string {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	var parsed []string
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil
	}
	infos, err := p2p.ParseAddrInfos(parsed)
	if err != nil {
		return nil
	}
	var out []string
	for _, info := range infos {
		out = append(out, formatAddrStrings(info.Addrs, info.ID)...)
	}
	return dedupeStrings(out)
}

func dedupeStrings(in []string) []string {
	seen := make(map[string]struct{}, len(in))
	var out []string
	for _, s := range in {
		trimmed := strings.TrimSpace(s)
		if trimmed == "" {
			continue
		}
		if _, dup := seen[trimmed]; dup {
			continue
		}
		seen[trimmed] = struct{}{}
		out = append(out, trimmed)
	}
	return out
}
