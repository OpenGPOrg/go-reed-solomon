package p2p

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/multiformats/go-multiaddr"

	"github.com/OpenGPOrg/go-reed-solomon/internal/config"
)

func fastTimeouts() config.Timeouts {
	return config.Timeouts{
		Startup:         10 * time.Second,
		Connect:         5 * time.Second,
		DHT:             8 * time.Second,
		StoreChunk:      10 * time.Second,
		StoreCheckpoint: 15 * time.Second,
		GetChunk:        10 * time.Second,
		Restore:         15 * time.Second,
		DeleteChunk:     5 * time.Second,
	}
}

func testNodeCfg(role Role, id string) NodeConfig {
	cfg := DefaultNodeConfig(role)
	cfg.NodeID = id
	cfg.ListenHost = "127.0.0.1"
	cfg.ListenPort = 0
	cfg.Timeouts = fastTimeouts()
	return cfg
}

func TestDirectRPCRoundTripAndLargePayload(t *testing.T) {
	ctx := context.Background()

	server, err := NewNode(ctx, testNodeCfg(RoleSeed, "srv"))
	if err != nil {
		t.Fatalf("start server: %v", err)
	}
	defer server.Close()

	server.RegisterRPCHandler("Echo", func(_ context.Context, req []byte) ([]byte, error) {
		return req, nil
	})
	server.RegisterRPCHandler("Fail", func(_ context.Context, _ []byte) ([]byte, error) {
		return nil, &RPCError{Code: "INVALID_ARGUMENT", Message: "bad input"}
	})

	clientCfg := testNodeCfg(RoleClient, "cli")
	clientCfg.SeedAddrs = server.ListenAddrs()
	client, err := NewNode(ctx, clientCfg)
	if err != nil {
		t.Fatalf("start client: %v", err)
	}
	defer client.Close()

	// Small unary echo.
	got, err := client.RPCCall(ctx, server.PeerID(), nil, "Echo", []byte("ping"))
	if err != nil {
		t.Fatalf("small RPCCall: %v", err)
	}
	if !bytes.Equal(got, []byte("ping")) {
		t.Fatalf("got %q, want ping", got)
	}

	// Structured error propagation.
	_, err = client.RPCCall(ctx, server.PeerID(), nil, "Fail", nil)
	var rpcErr *RPCError
	if !errors.As(err, &rpcErr) || rpcErr.Code != "INVALID_ARGUMENT" {
		t.Fatalf("Fail err = %v, want RPCError INVALID_ARGUMENT", err)
	}

	// 4 MiB payload round-trip.
	large := make([]byte, 4*1024*1024)
	if _, err := rand.Read(large); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	gotLarge, err := client.RPCCall(ctx, server.PeerID(), nil, "Echo", large)
	if err != nil {
		t.Fatalf("large RPCCall: %v", err)
	}
	if !bytes.Equal(gotLarge, large) {
		t.Fatalf("large payload mismatch: got len %d, want %d", len(gotLarge), len(large))
	}
}

func TestRelayedRPCRoundTripAndLargePayload(t *testing.T) {
	ctx := context.Background()

	relayNode, err := NewNode(ctx, testNodeCfg(RoleRelay, "relay"))
	if err != nil {
		t.Fatalf("start relay: %v", err)
	}
	defer relayNode.Close()

	targetCfg := testNodeCfg(RolePeer, "target")
	targetCfg.RelayAddrs = relayNode.ListenAddrs()
	target, err := NewNode(ctx, targetCfg)
	if err != nil {
		t.Fatalf("start target: %v", err)
	}
	defer target.Close()

	relayed := target.RelayedAddrs()
	if len(relayed) == 0 {
		t.Fatal("expected target to reserve at least one relayed /p2p-circuit address")
	}

	target.RegisterRPCHandler("Echo", func(_ context.Context, req []byte) ([]byte, error) {
		return req, nil
	})

	clientCfg := testNodeCfg(RoleClient, "cli-relayed")
	clientCfg.RelayAddrs = relayNode.ListenAddrs()
	client, err := NewNode(ctx, clientCfg)
	if err != nil {
		t.Fatalf("start client: %v", err)
	}
	defer client.Close()

	circuitInfos, err := ParseAddrInfos(relayed)
	if err != nil {
		t.Fatalf("ParseAddrInfos(relayed): %v", err)
	}
	if len(circuitInfos) != 1 || len(circuitInfos[0].Addrs) == 0 {
		t.Fatalf("unexpected circuit infos: %+v", circuitInfos)
	}

	// Verify relayed 4 MiB round-trip with only /p2p-circuit addresses supplied.
	payload := make([]byte, 4*1024*1024)
	if _, err := rand.Read(payload); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	callCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	got, err := client.RPCCall(callCtx, target.PeerID(), circuitInfos[0].Addrs, "Echo", payload)
	if err != nil {
		t.Fatalf("relayed 4 MiB RPCCall: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("relayed payload mismatch: got len %d, want %d", len(got), len(payload))
	}
}

func TestDHTManifestPutGetAndValidation(t *testing.T) {
	ctx := context.Background()

	seed, err := NewNode(ctx, testNodeCfg(RoleSeed, "seed"))
	if err != nil {
		t.Fatalf("start seed: %v", err)
	}
	defer seed.Close()

	p1Cfg := testNodeCfg(RolePeer, "p1")
	p1Cfg.SeedAddrs = seed.ListenAddrs()
	p1, err := NewNode(ctx, p1Cfg)
	if err != nil {
		t.Fatalf("start p1: %v", err)
	}
	defer p1.Close()

	p2Cfg := testNodeCfg(RolePeer, "p2")
	p2Cfg.SeedAddrs = seed.ListenAddrs()
	p2, err := NewNode(ctx, p2Cfg)
	if err != nil {
		t.Fatalf("start p2: %v", err)
	}
	defer p2.Close()

	key := ManifestDHTKey("chk_dht_test")
	invalid := []byte(`{"checkpoint_id":"chk_dht_test","k":0,"m":2,"chunks":[]}`)
	if err := p1.DHTPutValue(ctx, key, invalid); err == nil {
		t.Fatal("expected invalid manifest to be rejected by DHT validator")
	}

	valid := []byte(`{"checkpoint_id":"chk_dht_test","k":4,"m":2,"chunks":[],"created_at":123}`)
	putCtx, cancelPut := context.WithTimeout(ctx, 10*time.Second)
	defer cancelPut()
	if err := p1.DHTPutValue(putCtx, key, valid); err != nil {
		t.Fatalf("DHTPutValue valid: %v", err)
	}

	getCtx, cancelGet := context.WithTimeout(ctx, 10*time.Second)
	defer cancelGet()
	got, err := p2.DHTGetValue(getCtx, key)
	if err != nil {
		t.Fatalf("DHTGetValue: %v", err)
	}
	if !bytes.Equal(got, valid) {
		t.Fatalf("DHTGetValue = %q, want %q", got, valid)
	}
}

func TestRPCCallFirstKEarlyCancel(t *testing.T) {
	ctx := context.Background()

	fastNodes := make([]*Node, 4)
	slowNodes := make([]*Node, 2)
	var targets []RPCTarget

	for i := range fastNodes {
		n, err := NewNode(ctx, testNodeCfg(RolePeer, "fast"))
		if err != nil {
			t.Fatalf("start fast[%d]: %v", i, err)
		}
		defer n.Close()
		idx := i
		n.RegisterRPCHandler("Ping", func(_ context.Context, _ []byte) ([]byte, error) {
			return []byte{byte(idx)}, nil
		})
		fastNodes[i] = n
		ai, _ := ParseAddrInfos(n.ListenAddrs())
		targets = append(targets, RPCTarget{PeerID: n.PeerID(), Addrs: ai[0].Addrs})
	}
	for i := range slowNodes {
		n, err := NewNode(ctx, testNodeCfg(RolePeer, "slow"))
		if err != nil {
			t.Fatalf("start slow[%d]: %v", i, err)
		}
		defer n.Close()
		n.RegisterRPCHandler("Ping", func(_ context.Context, _ []byte) ([]byte, error) {
			time.Sleep(10 * time.Second)
			return []byte{99}, nil
		})
		slowNodes[i] = n
		ai, _ := ParseAddrInfos(n.ListenAddrs())
		targets = append(targets, RPCTarget{PeerID: n.PeerID(), Addrs: ai[0].Addrs})
	}

	client, err := NewNode(ctx, testNodeCfg(RoleClient, "cli"))
	if err != nil {
		t.Fatalf("start client: %v", err)
	}
	defer client.Close()

	start := time.Now()
	results, err := client.RPCCallFirstK(ctx, targets, "Ping", 4, 15*time.Second, func(_ int, resp []byte) (any, bool) {
		if len(resp) != 1 || resp[0] == 99 {
			return nil, false
		}
		return resp[0], true
	})
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("RPCCallFirstK: %v", err)
	}
	if len(results) != 4 {
		t.Fatalf("got %d results, want 4", len(results))
	}
	if elapsed > 3*time.Second {
		t.Fatalf("RPCCallFirstK took %s, expected fast completion before slow nodes", elapsed)
	}
}

func TestPSKPrivateNetwork(t *testing.T) {
	ctx := context.Background()
	shared := strings.Repeat("ab", 32)
	wrong := strings.Repeat("cd", 32)

	sCfg := testNodeCfg(RoleSeed, "psk-srv")
	sCfg.PSK = shared
	srv, err := NewNode(ctx, sCfg)
	if err != nil {
		t.Fatalf("start psk server: %v", err)
	}
	defer srv.Close()
	srv.RegisterRPCHandler("Echo", func(_ context.Context, req []byte) ([]byte, error) {
		return req, nil
	})

	okCfg := testNodeCfg(RoleClient, "psk-ok")
	okCfg.PSK = shared
	okCfg.SeedAddrs = srv.ListenAddrs()
	okCli, err := NewNode(ctx, okCfg)
	if err != nil {
		t.Fatalf("start matching psk client: %v", err)
	}
	defer okCli.Close()

	got, err := okCli.RPCCall(ctx, srv.PeerID(), nil, "Echo", []byte("secret"))
	if err != nil || string(got) != "secret" {
		t.Fatalf("matching PSK call got (%q, %v), want (\"secret\", nil)", got, err)
	}

	badCfg := testNodeCfg(RoleClient, "psk-bad")
	badCfg.PSK = wrong
	badCli, err := NewNode(ctx, badCfg)
	if err != nil {
		t.Fatalf("start wrong psk client: %v", err)
	}
	defer badCli.Close()

	cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if _, err := badCli.ConnectPeer(cctx, srv.ListenAddrs()[0]); err == nil {
		t.Fatal("expected wrong PSK client to fail connecting")
	}
}

func TestAddrsAndPSKHelpers(t *testing.T) {
	// ParsePSK: empty, hex, passphrase, V1 PSK file.
	if p, err := ParsePSK(""); err != nil || p != nil {
		t.Fatalf("empty PSK got (%v, %v), want (nil, nil)", p, err)
	}
	hexKey := strings.Repeat("0f", 32)
	pHex, err := ParsePSK(hexKey)
	if err != nil || hex.EncodeToString(pHex) != hexKey {
		t.Fatalf("hex PSK mismatch: %x, err=%v", pHex, err)
	}
	pPass, err := ParsePSK("my-cluster-passphrase")
	if err != nil || len(pPass) != 32 {
		t.Fatalf("passphrase PSK len=%d err=%v", len(pPass), err)
	}
	pskFile := filepath.Join(t.TempDir(), "swarm.key")
	v1 := "/key/swarm/psk/1.0.0/\n/base16/\n" + hexKey + "\n"
	if err := os.WriteFile(pskFile, []byte(v1), 0o600); err != nil {
		t.Fatalf("write psk file: %v", err)
	}
	pFile, err := ParsePSK(pskFile)
	if err != nil || hex.EncodeToString(pFile) != hexKey {
		t.Fatalf("file PSK mismatch: %x, err=%v", pFile, err)
	}

	// BuildListenAddrs.
	addrsTCP, err := BuildListenAddrs("127.0.0.1", 0, false)
	if err != nil || len(addrsTCP) != 1 || addrsTCP[0] != "/ip4/127.0.0.1/tcp/0" {
		t.Fatalf("BuildListenAddrs TCP-only = (%v, %v)", addrsTCP, err)
	}
	addrsBoth, err := BuildListenAddrs("127.0.0.1", 4001, true)
	if err != nil || len(addrsBoth) != 2 {
		t.Fatalf("BuildListenAddrs TCP+QUIC = (%v, %v)", addrsBoth, err)
	}

	// BuildAddrsFactory with AdvertiseHost.
	factory := BuildAddrsFactory("203.0.113.10", nil)
	in := []multiaddr.Multiaddr{
		multiaddr.StringCast("/ip4/0.0.0.0/tcp/4001"),
		multiaddr.StringCast("/ip4/0.0.0.0/udp/4001/quic-v1"),
	}
	out := factory(in)
	if len(out) != 2 || out[0].String() != "/ip4/203.0.113.10/tcp/4001" || out[1].String() != "/ip4/203.0.113.10/udp/4001/quic-v1" {
		t.Fatalf("BuildAddrsFactory output = %v", out)
	}

	// ParseAddrInfos merges transport addrs for the same peer.
	n, err := NewNode(context.Background(), testNodeCfg(RoleSeed, "merge"))
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	defer n.Close()
	infos, err := ParseAddrInfos(n.ListenAddrs())
	if err != nil {
		t.Fatalf("ParseAddrInfos: %v", err)
	}
	if len(infos) != 1 || len(infos[0].Addrs) < 2 {
		t.Fatalf("expected merged single AddrInfo with >=2 addrs, got %+v", infos)
	}
}
