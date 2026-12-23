package p2p

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p"
	dht "github.com/libp2p/go-libp2p-kad-dht"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/peerstore"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/libp2p/go-libp2p/core/routing"
	"github.com/libp2p/go-libp2p/p2p/host/autorelay"
	circuitclient "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/client"
	relayv2 "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/relay"
	quic "github.com/libp2p/go-libp2p/p2p/transport/quic"
	"github.com/libp2p/go-libp2p/p2p/transport/tcp"
	"github.com/multiformats/go-multiaddr"

	"github.com/OpenGPOrg/go-reed-solomon/internal/config"
	"github.com/OpenGPOrg/go-reed-solomon/internal/proto/storagepb"
)

// Role identifies the operational role of a go-libp2p node in the storage mesh.
type Role string

const (
	RoleRelay  Role = "relay"
	RoleSeed   Role = "seed"
	RolePeer   Role = "peer"
	RoleClient Role = "client"
)

// ErrRelayMediaForbidden is returned when --no-relay-media is enabled and no direct
// (non-relayed) connection can be established for a storage media stream.
var ErrRelayMediaForbidden = errors.New("relay media transmission forbidden (--no-relay-media)")

// StreamMeta captures the transport path and remote multiaddr for an inbound RPC stream.
type StreamMeta struct {
	Path   string // "direct" or "relayed"
	Remote string
}

type streamMetaKey struct{}

// WithStreamMeta attaches stream metadata to ctx.
func WithStreamMeta(ctx context.Context, meta StreamMeta) context.Context {
	return context.WithValue(ctx, streamMetaKey{}, meta)
}

// StreamMetaFromContext retrieves StreamMeta from ctx, returning ("unknown", "") if absent.
func StreamMetaFromContext(ctx context.Context) StreamMeta {
	if m, ok := ctx.Value(streamMetaKey{}).(StreamMeta); ok {
		return m
	}
	return StreamMeta{Path: "unknown"}
}

// ConnPathInfo reports whether stream s traverses a direct connection or a relayed circuit.
func ConnPathInfo(s network.Stream) StreamMeta {
	if s == nil || s.Conn() == nil {
		return StreamMeta{Path: "unknown"}
	}
	remote := ""
	if ra := s.Conn().RemoteMultiaddr(); ra != nil {
		remote = ra.String()
	}
	isRelayed := s.Conn().Stat().Limited || IsRelayAddr(s.Conn().RemoteMultiaddr())
	if isRelayed {
		return StreamMeta{Path: "relayed", Remote: remote}
	}
	return StreamMeta{Path: "direct", Remote: remote}
}

// RPCHandler handles a single framed RPC payload on config.StorageProtocolID.
type RPCHandler func(ctx context.Context, req []byte) ([]byte, error)

// StreamRPCHandler handles a multi-frame streaming RPC on config.StorageProtocolID.
// firstFrame is the already-read initial RpcFrame carrying the RPC header.
type StreamRPCHandler func(ctx context.Context, s network.Stream, firstFrame *storagepb.RpcFrame) error

// RPCTarget describes one peer invocation in RPCCallFirstK.
type RPCTarget struct {
	PeerID  peer.ID
	Addrs   []multiaddr.Multiaddr
	Payload []byte
}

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
	NoRelay         bool
	NoRelayMedia    bool
	PSK             string
	MaxReservations int
	MaxCircuits     int
	MaxCircuitBytes int64
	Timeouts        config.Timeouts
}

// DefaultNodeConfig returns a NodeConfig populated with role-appropriate defaults.
// ListenHost defaults to "" (dual-stack IPv4 0.0.0.0 + IPv6 :: when available).
func DefaultNodeConfig(role Role) NodeConfig {
	listenPort := config.DefaultP2PPort
	if role == RoleRelay {
		listenPort = config.DefaultRelayPort
	} else if role == RoleClient {
		listenPort = 0
	}
	return NodeConfig{
		Role:            role,
		ListenHost:      "",
		ListenPort:      listenPort,
		MaxReservations: config.DefaultRelayMaxReservations,
		MaxCircuits:     config.DefaultRelayMaxCircuits,
		MaxCircuitBytes: config.DefaultRelayMaxCircuitBytes,
		Timeouts:        config.DefaultTimeouts(),
	}
}

// limitedConnHost wraps host.Host so KadDHT streams can traverse relayed (Limited) connections.
type limitedConnHost struct {
	host.Host
}

func (h limitedConnHost) Connect(ctx context.Context, pi peer.AddrInfo) error {
	return h.Host.Connect(network.WithAllowLimitedConn(ctx, "dht"), pi)
}

func (h limitedConnHost) NewStream(ctx context.Context, p peer.ID, pids ...protocol.ID) (network.Stream, error) {
	return h.Host.NewStream(network.WithAllowLimitedConn(ctx, "dht"), p, pids...)
}

// Node wraps a go-libp2p Host, optional Circuit Relay v2 service, KadDHT instance,
// and framed protobuf RPC dispatcher.
type Node struct {
	cfg        NodeConfig
	host       host.Host
	relay      *relayv2.Relay
	dht        *dht.IpfsDHT
	seedInfos  []peer.AddrInfo
	relayInfos []peer.AddrInfo
	logger     *slog.Logger

	mu             sync.RWMutex
	handlers       map[string]RPCHandler
	streamHandlers map[string]StreamRPCHandler
	relayedAddrs   []multiaddr.Multiaddr

	closeOnce sync.Once
	closeErr  error
}

// NewNode constructs and starts a live go-libp2p Node according to cfg.
func NewNode(ctx context.Context, cfg NodeConfig) (*Node, error) {
	switch cfg.Role {
	case RoleRelay, RoleSeed, RolePeer, RoleClient:
	default:
		return nil, fmt.Errorf("invalid node role %q", cfg.Role)
	}
	if cfg.ListenPort < 0 || cfg.ListenPort > 65535 {
		return nil, fmt.Errorf("invalid listen port %d", cfg.ListenPort)
	}

	cfg = fillConfigDefaults(cfg)

	priv, err := LoadOrGenerateKey(cfg.KeyPath)
	if err != nil {
		return nil, fmt.Errorf("load identity key: %w", err)
	}

	psk, err := ParsePSK(cfg.PSK)
	if err != nil {
		return nil, fmt.Errorf("parse PSK: %w", err)
	}
	// go-libp2p rejects QUIC when a private network PSK protector is enabled.
	enableQUIC := len(psk) == 0

	listenAddrs, err := BuildListenAddrs(cfg.ListenHost, cfg.ListenPort, enableQUIC)
	if err != nil {
		return nil, fmt.Errorf("build listen addrs: %w", err)
	}

	if cfg.NoRelay {
		cfg.RelayAddrs = nil
	}

	relayInfos, err := ParseAddrInfos(cfg.RelayAddrs)
	if err != nil {
		return nil, fmt.Errorf("parse relay addrs: %w", err)
	}
	seedInfos, err := ParseAddrInfos(cfg.SeedAddrs)
	if err != nil {
		return nil, fmt.Errorf("parse seed addrs: %w", err)
	}

	n := &Node{
		cfg:            cfg,
		seedInfos:      seedInfos,
		relayInfos:     relayInfos,
		handlers:       make(map[string]RPCHandler),
		streamHandlers: make(map[string]StreamRPCHandler),
		logger:         slog.Default().With("component", "p2p", "role", string(cfg.Role), "node_id", cfg.NodeID),
	}

	opts := []libp2p.Option{
		libp2p.Identity(priv),
		libp2p.ListenAddrStrings(listenAddrs...),
		libp2p.DefaultSecurity,
		libp2p.DefaultMuxers,
		libp2p.Transport(tcp.NewTCPTransport),
		libp2p.EnableRelay(),
		libp2p.EnableHolePunching(),
		libp2p.EnableAutoNATv2(),
		libp2p.AddrsFactory(BuildAddrsFactoryWithOptions(
			cfg.AdvertiseHost,
			cfg.Role == RoleClient && strings.TrimSpace(cfg.ListenHost) == "",
			n.getRelayedMultiaddrs,
		)),
	}
	if enableQUIC {
		opts = append(opts, libp2p.Transport(quic.NewTransport))
	}
	if len(psk) > 0 {
		opts = append(opts, libp2p.PrivateNetwork(psk))
	}
	if cfg.Role == RoleRelay {
		opts = append(opts,
			libp2p.ForceReachabilityPublic(),
			libp2p.EnableNATService(),
		)
	}
	if (cfg.Role == RoleSeed || cfg.Role == RolePeer) && len(relayInfos) > 0 {
		opts = append(opts, libp2p.EnableAutoRelayWithStaticRelays(
			relayInfos,
			autorelay.WithBootDelay(0),
			autorelay.WithBackoff(15*time.Second),
		))
	}

	h, err := libp2p.New(opts...)
	if err != nil {
		return nil, fmt.Errorf("create libp2p host: %w", err)
	}
	n.host = h

	cleanup := true
	defer func() {
		if cleanup {
			_ = n.Close()
		}
	}()

	// Persist configured relay and seed addresses permanently so reconnects never lose them.
	for _, ri := range relayInfos {
		if ri.ID != h.ID() {
			h.Peerstore().AddAddrs(ri.ID, ri.Addrs, peerstore.PermanentAddrTTL)
		}
	}
	for _, si := range seedInfos {
		if si.ID != h.ID() {
			h.Peerstore().AddAddrs(si.ID, si.Addrs, peerstore.PermanentAddrTTL)
		}
	}

	if cfg.Role == RoleRelay {
		res := relayv2.DefaultResources()
		res.Limit = &relayv2.RelayLimit{
			Duration: config.DefaultRelayMaxDuration,
			Data:     cfg.MaxCircuitBytes,
		}
		res.ReservationTTL = config.DefaultRelayReservationTTL
		res.MaxReservations = cfg.MaxReservations
		res.MaxCircuits = cfg.MaxCircuits
		res.BufferSize = 64 * 1024
		res.MaxReservationsPerPeer = 4
		res.MaxReservationsPerIP = cfg.MaxReservations
		res.MaxReservationsPerASN = cfg.MaxReservations

		hasPublic := false
		for _, a := range h.Addrs() {
			if IsPublicOrDNSAddr(a) {
				hasPublic = true
				break
			}
		}
		filter := func(a multiaddr.Multiaddr) bool {
			if hasPublic {
				return IsPublicOrDNSAddr(a)
			}
			return !IsWildcardAddr(a) && !IsRelayAddr(a)
		}
		r, err := relayv2.New(
			h,
			relayv2.WithResources(res),
			relayv2.WithReservationAddressFilter(filter),
		)
		if err != nil {
			return nil, fmt.Errorf("start circuit relay v2: %w", err)
		}
		n.relay = r
		cleanup = false
		return n, nil
	}

	if cfg.Role == RoleSeed || cfg.Role == RolePeer {
		h.SetStreamHandler(protocol.ID(config.StorageProtocolID), n.handleRPCStream)
	}

	startupCtx, cancelStartup := context.WithTimeout(ctx, cfg.Timeouts.Startup)
	defer cancelStartup()

	if len(relayInfos) > 0 {
		if cfg.Role == RoleSeed || cfg.Role == RolePeer {
			n.EnsureRelayReservations(startupCtx)
		} else {
			n.connectInfosParallel(startupCtx, relayInfos, cfg.Timeouts.Connect)
		}
	}

	dhtMode := dht.ModeServer
	if cfg.Role == RoleClient {
		dhtMode = dht.ModeClient
	}
	dhtOpts := []dht.Option{
		dht.Mode(dhtMode),
		dht.ProtocolPrefix(protocol.ID(config.DHTProtocolPrefix)),
		dht.Validator(NewDHTValidator()),
		dht.RoutingTableRefreshPeriod(config.DHTRefreshInterval),
	}
	if len(seedInfos) > 0 {
		dhtOpts = append(dhtOpts, dht.BootstrapPeers(seedInfos...))
	}

	d, err := dht.New(limitedConnHost{Host: h}, dhtOpts...)
	if err != nil {
		return nil, fmt.Errorf("create KadDHT: %w", err)
	}
	n.dht = d

	connectedSeeds := 0
	if len(seedInfos) > 0 {
		connectedSeeds = n.connectInfosParallel(startupCtx, seedInfos, cfg.Timeouts.Connect)
	}

	if err := n.dht.Bootstrap(startupCtx); err != nil {
		n.logger.Warn("DHT bootstrap returned error", "err", err)
	}
	if connectedSeeds > 0 {
		rtWait := 3 * time.Second
		if dl, ok := startupCtx.Deadline(); ok {
			if rem := time.Until(dl); rem < rtWait {
				rtWait = rem
			}
		}
		if rtWait > 0 {
			rtDeadline := time.Now().Add(rtWait)
			for n.dht.RoutingTable().Size() == 0 && time.Now().Before(rtDeadline) && startupCtx.Err() == nil {
				timer := time.NewTimer(25 * time.Millisecond)
				select {
				case <-timer.C:
				case <-startupCtx.Done():
					timer.Stop()
				}
			}
		}

		waitDur := 2 * time.Second
		if dl, ok := startupCtx.Deadline(); ok {
			if rem := time.Until(dl); rem < waitDur {
				waitDur = rem
			}
		}
		if waitDur > 0 {
			timer := time.NewTimer(waitDur)
			select {
			case <-n.dht.RefreshRoutingTable():
			case <-timer.C:
			case <-startupCtx.Done():
			}
			timer.Stop()
		}
	}

	cleanup = false
	return n, nil
}

func fillConfigDefaults(cfg NodeConfig) NodeConfig {
	def := DefaultNodeConfig(cfg.Role)
	if cfg.MaxReservations <= 0 {
		cfg.MaxReservations = def.MaxReservations
	}
	if cfg.MaxCircuits <= 0 {
		cfg.MaxCircuits = def.MaxCircuits
	}
	if cfg.MaxCircuitBytes <= 0 {
		cfg.MaxCircuitBytes = def.MaxCircuitBytes
	}
	if cfg.Timeouts.Startup <= 0 {
		cfg.Timeouts.Startup = def.Timeouts.Startup
	}
	if cfg.Timeouts.Connect <= 0 {
		cfg.Timeouts.Connect = def.Timeouts.Connect
	}
	if cfg.Timeouts.DHT <= 0 {
		cfg.Timeouts.DHT = def.Timeouts.DHT
	}
	if cfg.Timeouts.StoreChunk <= 0 {
		cfg.Timeouts.StoreChunk = def.Timeouts.StoreChunk
	}
	if cfg.Timeouts.StoreCheckpoint <= 0 {
		cfg.Timeouts.StoreCheckpoint = def.Timeouts.StoreCheckpoint
	}
	if cfg.Timeouts.GetChunk <= 0 {
		cfg.Timeouts.GetChunk = def.Timeouts.GetChunk
	}
	if cfg.Timeouts.Restore <= 0 {
		cfg.Timeouts.Restore = def.Timeouts.Restore
	}
	if cfg.Timeouts.DeleteChunk <= 0 {
		cfg.Timeouts.DeleteChunk = def.Timeouts.DeleteChunk
	}
	return cfg
}

// Host returns the underlying libp2p Host.
func (n *Node) Host() host.Host { return n.host }

// DHT returns the underlying KadDHT instance (nil on RoleRelay).
func (n *Node) DHT() *dht.IpfsDHT { return n.dht }

// PeerID returns the node's peer ID, or empty if the host has not been started.
func (n *Node) PeerID() peer.ID {
	if n == nil || n.host == nil {
		return ""
	}
	return n.host.ID()
}

// Addrs returns the node's active multiaddrs (without trailing /p2p/<self>).
func (n *Node) Addrs() []multiaddr.Multiaddr {
	if n == nil || n.host == nil {
		return nil
	}
	return n.host.Addrs()
}

// ListenAddrs returns full /p2p/<self> multiaddr strings for non-relayed addresses.
func (n *Node) ListenAddrs() []string {
	if n == nil || n.host == nil {
		return nil
	}
	var out []string
	seen := make(map[string]struct{})
	for _, a := range n.host.Addrs() {
		if IsRelayAddr(a) {
			continue
		}
		full := formatFullAddr(a, n.host.ID())
		if _, dup := seen[full]; dup {
			continue
		}
		seen[full] = struct{}{}
		out = append(out, full)
	}
	return out
}

// RelayedAddrs returns full /p2p-circuit/p2p/<self> multiaddr strings for active relay reservations.
func (n *Node) RelayedAddrs() []string {
	if n == nil || n.host == nil {
		return nil
	}
	base := n.getRelayedMultiaddrs()
	out := make([]string, 0, len(base))
	seen := make(map[string]struct{}, len(base))
	for _, a := range base {
		full := formatFullAddr(a, n.host.ID())
		if _, dup := seen[full]; dup {
			continue
		}
		seen[full] = struct{}{}
		out = append(out, full)
	}
	return out
}

// AllAddrs returns deduplicated direct and relayed full /p2p/<self> multiaddr strings.
func (n *Node) AllAddrs() []string {
	direct := n.ListenAddrs()
	relayed := n.RelayedAddrs()
	out := make([]string, 0, len(direct)+len(relayed))
	seen := make(map[string]struct{}, len(direct)+len(relayed))
	for _, list := range [][]string{direct, relayed} {
		for _, a := range list {
			if _, dup := seen[a]; dup {
				continue
			}
			seen[a] = struct{}{}
			out = append(out, a)
		}
	}
	return out
}

// PrimaryAddr returns the preferred non-wildcard multiaddr string for this node,
// falling back to the first relayed or listen address.
func (n *Node) PrimaryAddr() string {
	if n == nil || n.host == nil {
		return ""
	}
	var firstDirect string
	for _, a := range n.host.Addrs() {
		if IsRelayAddr(a) {
			continue
		}
		full := formatFullAddr(a, n.host.ID())
		if !IsWildcardAddr(a) {
			return full
		}
		if firstDirect == "" {
			firstDirect = full
		}
	}
	if relayed := n.RelayedAddrs(); len(relayed) > 0 {
		return relayed[0]
	}
	return firstDirect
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

// RegisterStreamRPCHandler registers a streaming RPC handler under method name.
func (n *Node) RegisterStreamRPCHandler(method string, h StreamRPCHandler) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.streamHandlers == nil {
		n.streamHandlers = make(map[string]StreamRPCHandler)
	}
	n.streamHandlers[method] = h
}

// NoRelayMedia reports whether relay media forwarding is strictly forbidden.
func (n *Node) NoRelayMedia() bool {
	if n == nil {
		return false
	}
	return n.cfg.NoRelayMedia
}

// OpenStorageStream opens a /opengp/storage/1.0.0 stream to targetID.
// When --no-relay-media is enabled, relayed connections are permitted only for
// signaling/DCUtR hole punching; the storage stream itself must be direct.
func (n *Node) OpenStorageStream(ctx context.Context, targetID peer.ID, targetAddrs []multiaddr.Multiaddr) (network.Stream, error) {
	if n == nil || n.host == nil {
		return nil, errors.New("node is not running")
	}
	if dialable := filterDialableAddrs(targetAddrs); len(dialable) > 0 {
		n.host.Peerstore().AddAddrs(targetID, dialable, peerstore.TempAddrTTL)
	}

	if !n.cfg.NoRelayMedia {
		return n.host.NewStream(
			network.WithAllowLimitedConn(ctx, "storage"),
			targetID,
			protocol.ID(config.StorageProtocolID),
		)
	}

	// Ensure a direct connection exists; if only relayed/disconnected, signal and wait for DCUtR.
	if !n.hasDirectConn(targetID) {
		if !n.cfg.NoRelay {
			sigAddrs := mergeUniqueMultiaddrs(n.host.Peerstore().Addrs(targetID), n.synthesizedCircuitAddrs(targetID))
			if len(sigAddrs) > 0 {
				sigCtx, sigCancel := context.WithTimeout(ctx, config.DefaultDirectUpgradeWait)
				_ = n.host.Connect(network.WithAllowLimitedConn(sigCtx, "dcutr-signal"), peer.AddrInfo{
					ID:    targetID,
					Addrs: sigAddrs,
				})
				sigCancel()
			}
		}

		waitDur := config.DefaultDirectUpgradeWait
		if dl, ok := ctx.Deadline(); ok {
			if rem := time.Until(dl); rem < waitDur {
				waitDur = rem
			}
		}
		if waitDur > 0 {
			deadline := time.Now().Add(waitDur)
			var lastDirectDial time.Time
			for !n.hasDirectConn(targetID) {
				if time.Now().After(deadline) || ctx.Err() != nil {
					break
				}
				if time.Since(lastDirectDial) >= time.Second {
					lastDirectDial = time.Now()
					if directAddrs := nonRelayAddrs(n.host.Peerstore().Addrs(targetID)); len(directAddrs) > 0 {
						dctx, dcancel := context.WithTimeout(ctx, 2*time.Second)
						_ = n.host.Connect(dctx, peer.AddrInfo{ID: targetID, Addrs: directAddrs})
						dcancel()
					}
				}
				timer := time.NewTimer(100 * time.Millisecond)
				select {
				case <-timer.C:
				case <-ctx.Done():
					timer.Stop()
				}
			}
		}
	}

	if !n.hasDirectConn(targetID) {
		return nil, fmt.Errorf("%w: no direct connection to %s after hole-punch wait", ErrRelayMediaForbidden, targetID)
	}

	s, err := n.host.NewStream(ctx, targetID, protocol.ID(config.StorageProtocolID))
	if err != nil {
		return nil, err
	}
	info := ConnPathInfo(s)
	if info.Path == "relayed" {
		_ = s.Reset()
		return nil, fmt.Errorf("%w: stream to %s resolved to relayed path %s", ErrRelayMediaForbidden, targetID, info.Remote)
	}
	return s, nil
}

func (n *Node) hasDirectConn(pid peer.ID) bool {
	for _, c := range n.host.Network().ConnsToPeer(pid) {
		if !c.Stat().Limited && !IsRelayAddr(c.RemoteMultiaddr()) {
			return true
		}
	}
	return false
}

func nonRelayAddrs(addrs []multiaddr.Multiaddr) []multiaddr.Multiaddr {
	var out []multiaddr.Multiaddr
	for _, a := range addrs {
		if a == nil || IsRelayAddr(a) || IsWildcardAddr(a) {
			continue
		}
		out = append(out, a)
	}
	return out
}

// synthesizedCircuitAddrs builds <relay>/p2p/<relayID>/p2p-circuit signaling addrs
// from configured relays so fresh clients can initiate DCUtR even when a manifest
// only lists the target peer's direct addresses.
func (n *Node) synthesizedCircuitAddrs(targetID peer.ID) []multiaddr.Multiaddr {
	if len(n.relayInfos) == 0 || targetID == "" {
		return nil
	}
	var out []multiaddr.Multiaddr
	for _, ri := range n.relayInfos {
		if ri.ID == "" || ri.ID == targetID {
			continue
		}
		for _, ra := range ri.Addrs {
			if ra == nil || IsRelayAddr(ra) {
				continue
			}
			full := fmt.Sprintf("%s/p2p/%s/p2p-circuit", ra.String(), ri.ID.String())
			if ma, err := multiaddr.NewMultiaddr(full); err == nil {
				out = append(out, ma)
			}
		}
	}
	return out
}

func mergeUniqueMultiaddrs(a, b []multiaddr.Multiaddr) []multiaddr.Multiaddr {
	seen := make(map[string]struct{}, len(a)+len(b))
	out := make([]multiaddr.Multiaddr, 0, len(a)+len(b))
	for _, list := range [][]multiaddr.Multiaddr{a, b} {
		for _, m := range list {
			if m == nil {
				continue
			}
			k := m.String()
			if _, dup := seen[k]; dup {
				continue
			}
			seen[k] = struct{}{}
			out = append(out, m)
		}
	}
	return out
}

// ConnectPeer parses addrStr, connects to the peer (allowing relayed circuits),
// and waits briefly for Identify to populate supported protocols.
func (n *Node) ConnectPeer(ctx context.Context, addrStr string) (peer.ID, error) {
	if n == nil || n.host == nil {
		return "", errors.New("node is not running")
	}
	infos, err := ParseAddrInfos([]string{addrStr})
	if err != nil {
		return "", err
	}
	if len(infos) == 0 {
		return "", fmt.Errorf("empty peer address %q", addrStr)
	}
	info := infos[0]
	if info.ID == n.host.ID() {
		return info.ID, nil
	}
	if err := n.host.Connect(network.WithAllowLimitedConn(ctx, "connect"), info); err != nil {
		return "", err
	}
	n.waitForIdentifyProtocols(ctx, info.ID, 500*time.Millisecond)
	return info.ID, nil
}

// EnsureRelayReservations connects to all configured relays, reserves Circuit Relay v2
// slots, and updates this node's advertised /p2p-circuit addresses.
func (n *Node) EnsureRelayReservations(ctx context.Context) []string {
	if n == nil || n.host == nil || n.cfg.Role == RoleRelay || len(n.relayInfos) == 0 {
		return nil
	}

	var mu sync.Mutex
	var active []multiaddr.Multiaddr
	seen := make(map[string]struct{})
	var wg sync.WaitGroup

	for _, ri := range n.relayInfos {
		if ri.ID == n.host.ID() {
			continue
		}
		wg.Add(1)
		go func(info peer.AddrInfo) {
			defer wg.Done()
			rctx, cancel := context.WithTimeout(ctx, n.cfg.Timeouts.Connect)
			defer cancel()

			rsvp, err := circuitclient.Reserve(rctx, n.host, info)
			if err != nil {
				n.logger.Warn("relay reservation failed", "relay", info.ID.String(), "err", err)
				return
			}

			bases := make([]multiaddr.Multiaddr, 0, len(rsvp.Addrs)+len(info.Addrs))
			for _, a := range rsvp.Addrs {
				if !IsWildcardAddr(a) && !IsRelayAddr(a) {
					bases = append(bases, a)
				}
			}
			if len(bases) == 0 {
				bases = filterDialableAddrs(info.Addrs)
			}

			mu.Lock()
			for _, base := range bases {
				circuitStr := formatFullAddr(base, info.ID) + "/p2p-circuit"
				cm, err := multiaddr.NewMultiaddr(circuitStr)
				if err != nil {
					continue
				}
				if _, dup := seen[circuitStr]; dup {
					continue
				}
				seen[circuitStr] = struct{}{}
				active = append(active, cm)
			}
			mu.Unlock()
		}(ri)
	}
	wg.Wait()

	if ctx.Err() == nil {
		n.mu.Lock()
		n.relayedAddrs = active
		n.mu.Unlock()
	}

	return n.RelayedAddrs()
}

// RefreshDHT triggers a routing table refresh and waits for it or ctx cancellation.
func (n *Node) RefreshDHT(ctx context.Context) error {
	if n == nil || n.dht == nil {
		return nil
	}
	select {
	case err := <-n.dht.RefreshRoutingTable():
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// IsStoragePeer reports whether pid advertises config.StorageProtocolID in the peerstore.
func (n *Node) IsStoragePeer(pid peer.ID) bool {
	if n == nil || n.host == nil || pid == "" || pid == n.host.ID() {
		return false
	}
	proto, err := n.host.Peerstore().FirstSupportedProtocol(pid, protocol.ID(config.StorageProtocolID))
	return err == nil && proto != ""
}

// KnownStoragePeers returns deduplicated non-self peers advertising config.StorageProtocolID
// gathered from connected peers, the DHT routing table, and the peerstore.
func (n *Node) KnownStoragePeers() []peer.AddrInfo {
	if n == nil || n.host == nil {
		return nil
	}
	seen := make(map[peer.ID]struct{})
	var candidates []peer.ID
	addCand := func(pid peer.ID) {
		if pid == "" || pid == n.host.ID() {
			return
		}
		if _, dup := seen[pid]; dup {
			return
		}
		seen[pid] = struct{}{}
		candidates = append(candidates, pid)
	}

	for _, pid := range n.host.Network().Peers() {
		addCand(pid)
	}
	if n.dht != nil {
		for _, pid := range n.dht.RoutingTable().ListPeers() {
			addCand(pid)
		}
	}
	for _, pid := range n.host.Peerstore().Peers() {
		addCand(pid)
	}

	var out []peer.AddrInfo
	for _, pid := range candidates {
		if !n.IsStoragePeer(pid) {
			continue
		}
		addrs := filterDialableAddrs(n.host.Peerstore().Addrs(pid))
		if len(addrs) == 0 && n.host.Network().Connectedness(pid) != network.Connected {
			continue
		}
		out = append(out, peer.AddrInfo{ID: pid, Addrs: addrs})
	}
	return out
}

// ExportKnownPeerAddrs returns deduplicated full /p2p/<id> multiaddr strings for
// known storage peers with non-wildcard addresses (suitable for known_peers.json).
func (n *Node) ExportKnownPeerAddrs() []string {
	peers := n.KnownStoragePeers()
	seen := make(map[string]struct{})
	var out []string
	for _, pi := range peers {
		for _, a := range pi.Addrs {
			if IsWildcardAddr(a) {
				continue
			}
			full := formatFullAddr(a, pi.ID)
			if _, dup := seen[full]; dup {
				continue
			}
			seen[full] = struct{}{}
			out = append(out, full)
		}
	}
	return out
}

// DHTPutValue validates and publishes a key/value record to KadDHT.
func (n *Node) DHTPutValue(ctx context.Context, key string, val []byte) error {
	if n == nil || n.dht == nil {
		return errors.New("DHT is not initialized")
	}
	return n.dht.PutValue(ctx, key, val)
}

// DHTGetValue searches KadDHT for key using SearchValue so a valid value received
// before ctx deadline is still returned if unreachable peers stall the rest of the lookup.
func (n *Node) DHTGetValue(ctx context.Context, key string) ([]byte, error) {
	if n == nil || n.dht == nil {
		return nil, errors.New("DHT is not initialized")
	}
	ch, err := n.dht.SearchValue(ctx, key)
	if err != nil {
		return nil, err
	}
	var best []byte
	for val := range ch {
		if len(val) > 0 {
			best = val
		}
	}
	if best != nil {
		return best, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return nil, routing.ErrNotFound
}

// DHTGetClosestPeers returns the closest peers to key known to KadDHT.
func (n *Node) DHTGetClosestPeers(ctx context.Context, key string) ([]peer.ID, error) {
	if n == nil || n.dht == nil {
		return nil, errors.New("DHT is not initialized")
	}
	return n.dht.GetClosestPeers(ctx, key)
}

// DHTFindPeer looks up addresses for pid in KadDHT.
func (n *Node) DHTFindPeer(ctx context.Context, pid peer.ID) (peer.AddrInfo, error) {
	if n == nil || n.dht == nil {
		return peer.AddrInfo{}, errors.New("DHT is not initialized")
	}
	return n.dht.FindPeer(ctx, pid)
}

// RPCCall opens a storage protocol stream to targetID (allowing relayed circuits),
// sends one length-prefixed RpcFrame, half-closes the write side, and returns the response payload.
func (n *Node) RPCCall(
	ctx context.Context,
	targetID peer.ID,
	targetAddrs []multiaddr.Multiaddr,
	method string,
	payload []byte,
) ([]byte, error) {
	if n == nil || n.host == nil {
		return nil, errors.New("node is not running")
	}
	s, err := n.OpenStorageStream(ctx, targetID, targetAddrs)
	if err != nil {
		return nil, fmt.Errorf("open stream to %s for %s: %w", targetID, method, err)
	}

	if dl, ok := ctx.Deadline(); ok {
		_ = s.SetDeadline(dl)
	}

	stopCancel := context.AfterFunc(ctx, func() {
		_ = s.Reset()
	})
	defer stopCancel()

	reqFrame := &storagepb.RpcFrame{
		Method:  method,
		Payload: payload,
		IsEnd:   true,
	}
	if err := WriteFrame(s, reqFrame, config.MaxFrameBytes); err != nil {
		_ = s.Reset()
		return nil, fmt.Errorf("write %s request to %s: %w", method, targetID, err)
	}
	if err := s.CloseWrite(); err != nil {
		_ = s.Reset()
		return nil, fmt.Errorf("close write %s stream to %s: %w", method, targetID, err)
	}

	respFrame, err := ReadFrame(s, config.MaxFrameBytes)
	if err != nil {
		_ = s.Reset()
		return nil, fmt.Errorf("read %s response from %s: %w", method, targetID, err)
	}
	_ = s.Close()

	if respFrame.ErrorCode != "" {
		return nil, &RPCError{Code: respFrame.ErrorCode, Message: respFrame.Error}
	}
	return respFrame.Payload, nil
}

// RPCCallFirstK races method against all targets concurrently and cancels stragglers
// as soon as k valid results are accepted by validate.
// validate may be called concurrently from multiple goroutines.
func (n *Node) RPCCallFirstK(
	ctx context.Context,
	targets []RPCTarget,
	method string,
	k int,
	perCallTimeout time.Duration,
	validate func(idx int, resp []byte) (any, bool),
) ([]any, error) {
	if k <= 0 || len(targets) == 0 {
		return nil, nil
	}

	callCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		mu      sync.Mutex
		results = make([]any, 0, k)
		wg      sync.WaitGroup
	)

	for i, tgt := range targets {
		wg.Add(1)
		go func(idx int, target RPCTarget) {
			defer wg.Done()

			tctx := callCtx
			var tcancel context.CancelFunc
			if perCallTimeout > 0 {
				tctx, tcancel = context.WithTimeout(callCtx, perCallTimeout)
				defer tcancel()
			}

			resp, err := n.RPCCall(tctx, target.PeerID, target.Addrs, method, target.Payload)
			if err != nil {
				return
			}
			if callCtx.Err() != nil {
				return
			}

			val, ok := validate(idx, resp)
			if !ok {
				return
			}

			mu.Lock()
			if len(results) < k {
				results = append(results, val)
				if len(results) >= k {
					cancel()
				}
			}
			mu.Unlock()
		}(i, tgt)
	}

	wg.Wait()
	return results, nil
}

// Close cleanly shuts down the KadDHT, Circuit Relay v2 service, and libp2p Host.
// It is safe to call multiple times.
func (n *Node) Close() error {
	if n == nil {
		return nil
	}
	n.closeOnce.Do(func() {
		var errs []error
		if n.dht != nil {
			if err := n.dht.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		if n.relay != nil {
			if err := n.relay.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		if n.host != nil {
			if err := n.host.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		n.closeErr = errors.Join(errs...)
	})
	return n.closeErr
}

func (n *Node) getRelayedMultiaddrs() []multiaddr.Multiaddr {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if len(n.relayedAddrs) == 0 {
		return nil
	}
	cp := make([]multiaddr.Multiaddr, len(n.relayedAddrs))
	copy(cp, n.relayedAddrs)
	return cp
}

func (n *Node) connectInfosParallel(ctx context.Context, infos []peer.AddrInfo, perPeerTimeout time.Duration) int {
	var (
		mu        sync.Mutex
		connected int
		wg        sync.WaitGroup
	)
	for _, info := range infos {
		if info.ID == n.host.ID() {
			continue
		}
		wg.Add(1)
		go func(ai peer.AddrInfo) {
			defer wg.Done()
			cctx, cancel := context.WithTimeout(ctx, perPeerTimeout)
			defer cancel()
			if err := n.host.Connect(network.WithAllowLimitedConn(cctx, "bootstrap"), ai); err != nil {
				n.logger.Debug("bootstrap connect failed", "peer", ai.ID.String(), "err", err)
				return
			}
			n.waitForIdentifyProtocols(cctx, ai.ID, time.Second)
			mu.Lock()
			connected++
			mu.Unlock()
		}(info)
	}
	wg.Wait()
	return connected
}

func (n *Node) waitForIdentifyProtocols(ctx context.Context, pid peer.ID, maxWait time.Duration) {
	deadline := time.Now().Add(maxWait)
	for {
		if protos, err := n.host.Peerstore().GetProtocols(pid); err == nil && len(protos) > 0 {
			return
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			return
		}
		timer := time.NewTimer(20 * time.Millisecond)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return
		}
	}
}

func isMediaMethod(method string) bool {
	switch method {
	case "StoreChunk", "StoreChunkStream", "GetChunk", "GetChunkStream", "StoreCheckpoint", "StoreCheckpointStream":
		return true
	default:
		return false
	}
}

func (n *Node) handleRPCStream(s network.Stream) {
	defer s.Close()
	_ = s.SetDeadline(time.Now().Add(2 * time.Minute))

	reqFrame, err := ReadFrame(s, config.MaxFrameBytes)
	if err != nil {
		_ = s.Reset()
		return
	}

	meta := ConnPathInfo(s)
	if n.cfg.NoRelayMedia && meta.Path == "relayed" && isMediaMethod(reqFrame.Method) {
		n.logger.Warn("rejected relayed media RPC (--no-relay-media)", "method", reqFrame.Method, "remote", meta.Remote)
		resp := &storagepb.RpcFrame{
			Method:    reqFrame.Method,
			IsEnd:     true,
			ErrorCode: "RELAY_MEDIA_FORBIDDEN",
			Error:     ErrRelayMediaForbidden.Error(),
		}
		_ = WriteFrame(s, resp, config.MaxFrameBytes)
		_ = s.CloseWrite()
		return
	}

	n.mu.RLock()
	streamHandler := n.streamHandlers[reqFrame.Method]
	handler := n.handlers[reqFrame.Method]
	n.mu.RUnlock()

	if streamHandler != nil {
		ctx := WithStreamMeta(context.Background(), meta)
		if err := invokeStreamRPCHandler(streamHandler, ctx, s, reqFrame); err != nil {
			n.logger.Warn("stream RPC handler failed", "method", reqFrame.Method, "path", meta.Path, "remote", meta.Remote, "err", err)
			_ = s.Reset()
		}
		return
	}

	if handler == nil {
		resp := &storagepb.RpcFrame{
			Method:    reqFrame.Method,
			IsEnd:     true,
			ErrorCode: "UNAVAILABLE",
			Error:     fmt.Sprintf("unknown RPC method %q", reqFrame.Method),
		}
		if err := WriteFrame(s, resp, config.MaxFrameBytes); err != nil {
			_ = s.Reset()
			return
		}
		_ = s.CloseWrite()
		return
	}

	ctx := WithStreamMeta(context.Background(), meta)
	respBytes, callErr := invokeRPCHandler(handler, ctx, reqFrame.Payload)
	var respFrame *storagepb.RpcFrame
	if callErr != nil {
		code := "INTERNAL"
		msg := callErr.Error()
		var rpcErr *RPCError
		if errors.As(callErr, &rpcErr) {
			if rpcErr.Code != "" {
				code = rpcErr.Code
			}
			msg = rpcErr.Message
		}
		respFrame = &storagepb.RpcFrame{
			Method:    reqFrame.Method,
			IsEnd:     true,
			ErrorCode: code,
			Error:     msg,
		}
	} else {
		respFrame = &storagepb.RpcFrame{
			Method:  reqFrame.Method,
			Payload: respBytes,
			IsEnd:   true,
		}
	}

	if err := WriteFrame(s, respFrame, config.MaxFrameBytes); err != nil {
		_ = s.Reset()
		return
	}
	_ = s.CloseWrite()
}

func invokeRPCHandler(h RPCHandler, ctx context.Context, payload []byte) (resp []byte, err error) {
	defer func() {
		if r := recover(); r != nil {
			resp = nil
			err = fmt.Errorf("handler panic: %v", r)
		}
	}()
	return h(ctx, payload)
}

func invokeStreamRPCHandler(h StreamRPCHandler, ctx context.Context, s network.Stream, first *storagepb.RpcFrame) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("stream handler panic: %v", r)
		}
	}()
	return h(ctx, s, first)
}
