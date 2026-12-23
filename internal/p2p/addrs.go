package p2p

import (
	"fmt"
	"net"
	"strings"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/multiformats/go-multiaddr"
	manet "github.com/multiformats/go-multiaddr/net"
)

// ParseAddrInfos parses multiaddrs containing /p2p/<peerID>, merging multiple
// transport addresses that belong to the same peer ID and deduplicating addrs.
func ParseAddrInfos(rawAddrs []string) ([]peer.AddrInfo, error) {
	byID := make(map[peer.ID]*peer.AddrInfo)
	seen := make(map[peer.ID]map[string]struct{})
	var order []peer.ID

	for _, raw := range rawAddrs {
		s := strings.TrimSpace(raw)
		if s == "" {
			continue
		}
		maddr, err := multiaddr.NewMultiaddr(s)
		if err != nil {
			return nil, fmt.Errorf("invalid multiaddr %q: %w", s, err)
		}
		info, err := peer.AddrInfoFromP2pAddr(maddr)
		if err != nil {
			return nil, fmt.Errorf("multiaddr %q missing valid /p2p/<id>: %w", s, err)
		}
		entry, exists := byID[info.ID]
		if !exists {
			entry = &peer.AddrInfo{ID: info.ID}
			byID[info.ID] = entry
			seen[info.ID] = make(map[string]struct{})
			order = append(order, info.ID)
		}
		for _, a := range info.Addrs {
			key := a.String()
			if _, dup := seen[info.ID][key]; dup {
				continue
			}
			seen[info.ID][key] = struct{}{}
			entry.Addrs = append(entry.Addrs, a)
		}
	}

	out := make([]peer.AddrInfo, 0, len(order))
	for _, id := range order {
		out = append(out, *byID[id])
	}
	return out, nil
}

// IsWildcardAddr reports whether a multiaddr binds an unspecified IP (0.0.0.0 or ::).
func IsWildcardAddr(a multiaddr.Multiaddr) bool {
	if a == nil {
		return true
	}
	if IsRelayAddr(a) {
		return false
	}
	ip, err := manet.ToIP(a)
	if err != nil {
		return false
	}
	return ip.IsUnspecified()
}

// IsRelayAddr reports whether a multiaddr contains a /p2p-circuit component.
func IsRelayAddr(a multiaddr.Multiaddr) bool {
	if a == nil {
		return false
	}
	_, err := a.ValueForProtocol(multiaddr.P_CIRCUIT)
	return err == nil
}

// IsPublicOrDNSAddr reports whether a multiaddr targets a globally routable IP or DNS name.
func IsPublicOrDNSAddr(a multiaddr.Multiaddr) bool {
	if a == nil {
		return false
	}
	if manet.IsPublicAddr(a) {
		return true
	}
	for _, p := range a.Protocols() {
		switch p.Code {
		case multiaddr.P_DNS, multiaddr.P_DNS4, multiaddr.P_DNS6, multiaddr.P_DNSADDR:
			return true
		}
	}
	return false
}

// BuildListenAddrs builds TCP (and optionally QUIC v1) listen multiaddrs for listenHost and port.
// An empty listenHost enables dual-stack binding (0.0.0.0 and :: when IPv6 loopback is available).
func BuildListenAddrs(listenHost string, port int, enableQUIC bool) ([]string, error) {
	if port < 0 || port > 65535 {
		return nil, fmt.Errorf("invalid listen port %d", port)
	}

	host := strings.TrimSpace(listenHost)
	var hosts []string
	if host == "" {
		hosts = append(hosts, "0.0.0.0")
		if ln, err := net.Listen("tcp6", "[::1]:0"); err == nil {
			_ = ln.Close()
			hosts = append(hosts, "::")
		}
	} else {
		hosts = append(hosts, host)
	}

	addrs := make([]string, 0, len(hosts)*2)
	for _, h := range hosts {
		ip := net.ParseIP(h)
		if ip == nil {
			return nil, fmt.Errorf("invalid listen host IP %q", h)
		}
		var prefix string
		if ip.To4() != nil {
			prefix = fmt.Sprintf("/ip4/%s", ip.To4().String())
		} else {
			prefix = fmt.Sprintf("/ip6/%s", ip.String())
		}
		addrs = append(addrs, fmt.Sprintf("%s/tcp/%d", prefix, port))
		if enableQUIC {
			addrs = append(addrs, fmt.Sprintf("%s/udp/%d/quic-v1", prefix, port))
		}
	}
	return addrs, nil
}

// BuildAddrsFactory returns a libp2p AddrsFactory that optionally rewrites direct
// listen addrs onto advertiseHost, filters temporary/deprecated IPv6 SLAAC addrs,
// and appends active relayed /p2p-circuit addresses returned by getRelayed.
func BuildAddrsFactory(advertiseHost string, getRelayed func() []multiaddr.Multiaddr) func([]multiaddr.Multiaddr) []multiaddr.Multiaddr {
	return BuildAddrsFactoryWithOptions(advertiseHost, false, getRelayed)
}

// BuildAddrsFactoryWithOptions behaves like BuildAddrsFactory, with keepTempIPv6
// allowing ephemeral clients (RoleClient on wildcard bind) to retain temporary IPv6
// SLAAC addresses so DCUtR advertises the same source IPv6 used by outbound UDP sockets.
func BuildAddrsFactoryWithOptions(advertiseHost string, keepTempIPv6 bool, getRelayed func() []multiaddr.Multiaddr) func([]multiaddr.Multiaddr) []multiaddr.Multiaddr {
	adv := strings.TrimSpace(advertiseHost)
	advIP := net.ParseIP(adv)
	advProto := ""
	if adv != "" {
		switch {
		case advIP != nil && advIP.To4() != nil:
			advProto = "ip4"
			adv = advIP.To4().String()
		case advIP != nil:
			advProto = "ip6"
			adv = advIP.String()
		default:
			advProto = "dns"
		}
	}

	return func(addrs []multiaddr.Multiaddr) []multiaddr.Multiaddr {
		seen := make(map[string]struct{}, len(addrs))
		var out []multiaddr.Multiaddr
		addUnique := func(a multiaddr.Multiaddr) {
			if a == nil {
				return
			}
			k := a.String()
			if _, dup := seen[k]; dup {
				return
			}
			seen[k] = struct{}{}
			out = append(out, a)
		}

		if adv != "" {
			for _, a := range addrs {
				if IsRelayAddr(a) {
					addUnique(a)
					continue
				}
				rewritten := rewriteAdvertiseAddr(a, advProto, adv, advIP)
				if rewritten != nil {
					addUnique(rewritten)
				}
			}
		} else {
			var tempV6 map[[16]byte]struct{}
			if !keepTempIPv6 {
				tempV6 = temporaryIPv6Set()
			}
			var directAll []multiaddr.Multiaddr
			var directFiltered []multiaddr.Multiaddr
			var relayedIn []multiaddr.Multiaddr

			for _, a := range addrs {
				if IsRelayAddr(a) {
					relayedIn = append(relayedIn, a)
					continue
				}
				directAll = append(directAll, a)
				if !keepTempIPv6 && isTemporaryIPv6(a, tempV6) {
					continue
				}
				directFiltered = append(directFiltered, a)
			}

			chosen := directFiltered
			if len(chosen) == 0 {
				chosen = directAll
			}
			for _, a := range chosen {
				addUnique(a)
			}
			for _, a := range relayedIn {
				addUnique(a)
			}
		}

		if getRelayed != nil {
			for _, a := range getRelayed() {
				addUnique(a)
			}
		}
		return out
	}
}

func rewriteAdvertiseAddr(a multiaddr.Multiaddr, advProto, adv string, advIP net.IP) multiaddr.Multiaddr {
	s := a.String()
	var rest string
	switch {
	case strings.HasPrefix(s, "/ip4/"):
		if advIP != nil && advIP.To4() == nil {
			return nil
		}
		parts := strings.SplitN(s, "/", 4)
		if len(parts) < 4 {
			return nil
		}
		rest = "/" + parts[3]
	case strings.HasPrefix(s, "/ip6/"):
		if advIP != nil && advIP.To4() != nil {
			return nil
		}
		parts := strings.SplitN(s, "/", 4)
		if len(parts) < 4 {
			return nil
		}
		rest = "/" + parts[3]
	default:
		return a
	}

	maStr := fmt.Sprintf("/%s/%s%s", advProto, adv, rest)
	rewritten, err := multiaddr.NewMultiaddr(maStr)
	if err != nil {
		return nil
	}
	return rewritten
}

func isTemporaryIPv6(a multiaddr.Multiaddr, tempV6 map[[16]byte]struct{}) bool {
	if len(tempV6) == 0 {
		return false
	}
	ip, err := manet.ToIP(a)
	if err != nil || ip.To4() != nil {
		return false
	}
	ip16 := ip.To16()
	if ip16 == nil {
		return false
	}
	var key [16]byte
	copy(key[:], ip16)
	_, found := tempV6[key]
	return found
}

func filterDialableAddrs(addrs []multiaddr.Multiaddr) []multiaddr.Multiaddr {
	out := make([]multiaddr.Multiaddr, 0, len(addrs))
	for _, a := range addrs {
		if a == nil || IsWildcardAddr(a) {
			continue
		}
		out = append(out, a)
	}
	return out
}

func formatFullAddr(base multiaddr.Multiaddr, pid peer.ID) string {
	s := base.String()
	suffix := "/p2p/" + pid.String()
	if strings.HasSuffix(s, suffix) {
		return s
	}
	return s + suffix
}
