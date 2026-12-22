package p2p

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/libp2p/go-libp2p"
	dht "github.com/libp2p/go-libp2p-kad-dht"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/multiformats/go-multiaddr"

	"github.com/OpenGPOrg/go-reed-solomon/internal/config"
)

// Role identifies the operational role of a go-libp2p node in the storage mesh.
type Role string

const (
	RoleRelay  Role = "relay"
	RoleSeed   Role = "seed"
	RolePeer   Role = "peer"
	RoleClient Role = "client"
)

// RPCHandler handles a single framed RPC payload on config.StorageProtocolID.
type RPCHandler func(ctx context.Context, req []byte) ([]byte, error)

// ErrNotImplemented is returned by scaffolded runtime methods pending Step 0/Step 1 completion.
var ErrNotImplemented = errors.New("p2p node runtime not yet implemented")

// NodeConfig configures a go-libp2p node.
type NodeConfig struct {
	Role            Role
	NodeID          string
	ListenHost      string
	ListenPort      int
	AdvertiseHost   string
	KeyPath         string
	SeedAddrs       []string
	RelayAddrs      []string
	PSK             string
	MaxReservations int
	MaxCircuits     int
	MaxCircuitBytes int64
	Timeouts        config.Timeouts
}

// DefaultNodeConfig returns a NodeConfig populated with role-appropriate defaults.
func DefaultNodeConfig(role Role) NodeConfig {
	listenPort := config.DefaultP2PPort
	if role == RoleRelay {
		listenPort = config.DefaultRelayPort
	} else if role == RoleClient {
		listenPort = 0
	}
	return NodeConfig{
		Role:            role,
		ListenHost:      "0.0.0.0",
		ListenPort:      listenPort,
		MaxReservations: config.DefaultRelayMaxReservations,
		MaxCircuits:     config.DefaultRelayMaxCircuits,
		MaxCircuitBytes: config.DefaultRelayMaxCircuitBytes,
		Timeouts:        config.DefaultTimeouts(),
	}
}

// Node wraps a go-libp2p Host, KadDHT instance, and RPC handler registry.
type Node struct {
	cfg      NodeConfig
	host     host.Host
	dht      *dht.IpfsDHT
	mu       sync.RWMutex
	handlers map[string]RPCHandler
	opts     []libp2p.Option
}

// NewNode validates cfg and prepares the scaffolded Node configuration.
//
// TODO(Step 0 / Step 1): Construct the live go-libp2p host and KadDHT with:
//   - Dual-stack QUIC (/udp/<port>/quic-v1) and TCP (/tcp/<port>) listeners on IPv4 & IPv6
//   - quicreuse / SO_REUSEPORT + libp2p.EnableHolePunching() (DCUtR) + AutoNATv2
//   - Circuit Relay v2 service (RoleRelay) with raised relay.WithLimit(...) defaults
//   - Explicit network.WithAllowLimitedConn(ctx, "storage") fallback for relayed streams
//   - KadDHT dht.ModeServer on seed/peer nodes with dht.ProtocolPrefix(config.DHTProtocolPrefix)
//     and dht.Validator(NewDHTValidator())
//   - AddrsFactory filtering temporary SLAAC IPv6 addresses when appropriate
func NewNode(_ context.Context, cfg NodeConfig) (*Node, error) {
	switch cfg.Role {
	case RoleRelay, RoleSeed, RolePeer, RoleClient:
	default:
		return nil, fmt.Errorf("invalid node role %q", cfg.Role)
	}
	if cfg.ListenPort < 0 || cfg.ListenPort > 65535 {
		return nil, fmt.Errorf("invalid listen port %d", cfg.ListenPort)
	}

	_ = network.WithAllowLimitedConn
	n := &Node{
		cfg:      cfg,
		handlers: make(map[string]RPCHandler),
		opts: []libp2p.Option{
			libp2p.EnableHolePunching(),
			libp2p.EnableRelay(),
		},
	}
	return n, ErrNotImplemented
}

// PeerID returns the node's peer ID, or empty if the host has not been started.
func (n *Node) PeerID() peer.ID {
	if n == nil || n.host == nil {
		return ""
	}
	return n.host.ID()
}

// Addrs returns the node's active multiaddrs, or nil if the host has not been started.
func (n *Node) Addrs() []multiaddr.Multiaddr {
	if n == nil || n.host == nil {
		return nil
	}
	return n.host.Addrs()
}

// RegisterRPCHandler registers a framed RPC handler under method name.
func (n *Node) RegisterRPCHandler(method string, h RPCHandler) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.handlers == nil {
		n.handlers = make(map[string]RPCHandler)
	}
	n.handlers[method] = h
}

// Close shuts down the KadDHT and libp2p host if initialized.
func (n *Node) Close() error {
	if n == nil {
		return nil
	}
	var firstErr error
	if n.dht != nil {
		if err := n.dht.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if n.host != nil {
		if err := n.host.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
