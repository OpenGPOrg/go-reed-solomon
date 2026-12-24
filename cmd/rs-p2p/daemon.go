package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/OpenGPOrg/go-reed-solomon/internal/config"
	"github.com/OpenGPOrg/go-reed-solomon/internal/raid"
)

// runClientDaemon starts a persistent, non-storage KadDHT client sidecar
// (dht.ModeClient) beside each active/standby OpenGP executor.
//
// Endpoints:
//   GET  /health
//   POST /v1/checkpoint/store?group_key=...&checkpoint_id=...&start_pos=0&n_tokens=26[&k=2&m=1]
//   POST /v1/checkpoint/restore-group?group_key=...
func runClientDaemon(args []string) error {
	fs := flag.NewFlagSet("client-daemon", flag.ContinueOnError)
	listen := fs.String("listen", "127.0.0.1:7070", "Local HTTP listen address for OpenGP executor")
	host := fs.String("host", "", "Local libp2p interface IP to bind (default: dual-stack)")
	port := fs.Int("port", 0, "Local libp2p port (0 = ephemeral)")
	defaultK := fs.Int("k", 2, "Default Reed-Solomon data shards")
	defaultM := fs.Int("m", 1, "Default Reed-Solomon parity shards")
	timeoutSec := fs.Float64("timeout", 0, "Override DHT/store/restore timeout in seconds")
	psk := fs.String("psk", "", "Optional private-network PSK")
	noRelay := fs.Bool("no-relay", false, "Disable relay servers completely")
	noRelayMedia := fs.Bool("no-relay-media", false, "Allow relays for signaling only")
	var seeds, relays stringListFlag
	fs.Var(&seeds, "seeds", "Bootstrap passive storage peer multiaddr(s), repeatable or comma-separated")
	fs.Var(&relays, "relays", "Circuit Relay v2 multiaddr(s), repeatable or comma-separated")

	if err := fs.Parse(args); err != nil {
		return err
	}
	if len(seeds) == 0 {
		return errors.New("client-daemon requires at least one --seeds multiaddr")
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	timeouts := applyTimeoutOverride(config.DefaultTimeouts(), *timeoutSec)
	client, err := raid.NewClient(ctx, raid.ClientConfig{
		ClientID:     "opengp-client-daemon",
		Host:         *host,
		Port:         *port,
		SeedAddrs:    seeds,
		RelayAddrs:   relays,
		NoRelay:      *noRelay,
		NoRelayMedia: *noRelayMedia,
		PSK:          *psk,
		Timeouts:     timeouts,
	})
	if err != nil {
		return err
	}
	defer client.Close()

	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":          true,
			"peer_id":     client.Node().PeerID().String(),
			"known_peers": len(client.Node().KnownStoragePeers()),
		})
	})

	mux.HandleFunc("/v1/checkpoint/store", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		q := r.URL.Query()
		groupKey := strings.TrimSpace(q.Get("group_key"))
		cpID := strings.TrimSpace(q.Get("checkpoint_id"))
		if groupKey == "" || cpID == "" {
			http.Error(w, "group_key and checkpoint_id are required", http.StatusBadRequest)
			return
		}
		startPos, _ := strconv.ParseUint(q.Get("start_pos"), 10, 32)
		nTokens, _ := strconv.ParseUint(q.Get("n_tokens"), 10, 32)
		k := *defaultK
		if kv, err := strconv.Atoi(q.Get("k")); err == nil && kv >= 1 {
			k = kv
		}
		m := *defaultM
		if mv, err := strconv.Atoi(q.Get("m")); err == nil && mv >= 1 {
			m = mv
		}

		payload, err := io.ReadAll(io.LimitReader(r.Body, config.MaxFrameBytes))
		if err != nil {
			http.Error(w, "read body: "+err.Error(), http.StatusBadRequest)
			return
		}

		gm, err := client.StoreGroupCheckpoint(r.Context(), payload, raid.GroupStoreOptions{
			GroupKey:     groupKey,
			CheckpointID: cpID,
			StartPos:     uint32(startPos),
			NTokens:      uint32(nTokens),
			K:            k,
			M:            m,
		})
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":                true,
			"group_key":         groupKey,
			"checkpoint_id":     cpID,
			"total_checkpoints": len(gm.Checkpoints),
		})
	})

	mux.HandleFunc("/v1/checkpoint/restore-group", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost && r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		groupKey := strings.TrimSpace(r.URL.Query().Get("group_key"))
		if groupKey == "" {
			http.Error(w, "group_key is required", http.StatusBadRequest)
			return
		}

		cps, err := client.RestoreGroup(r.Context(), groupKey)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		var buf bytes.Buffer
		var hdr [4]byte
		binary.LittleEndian.PutUint32(hdr[:], uint32(len(cps)))
		_, _ = buf.Write(hdr[:])
		for _, cp := range cps {
			var rec [12]byte
			binary.LittleEndian.PutUint32(rec[0:4], cp.StartPos)
			binary.LittleEndian.PutUint32(rec[4:8], cp.NTokens)
			binary.LittleEndian.PutUint32(rec[8:12], uint32(len(cp.Payload)))
			_, _ = buf.Write(rec[:])
			_, _ = buf.Write(cp.Payload)
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", strconv.Itoa(buf.Len()))
		_, _ = w.Write(buf.Bytes())
	})

	srv := &http.Server{
		Addr:    *listen,
		Handler: mux,
	}

	errCh := make(chan error, 1)
	go func() {
		fmt.Printf("rs-p2p client-daemon running on http://%s (PeerID: %s, Mode: dht.ModeClient, k=%d, m=%d)\n",
			*listen, client.Node().PeerID().String(), *defaultK, *defaultM)
		errCh <- srv.ListenAndServe()
	}()

	select {
	case <-ctx.Done():
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return srv.Shutdown(shutCtx)
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}
