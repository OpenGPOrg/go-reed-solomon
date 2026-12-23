package raid

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/multiformats/go-multiaddr"
	"google.golang.org/protobuf/proto"

	"github.com/OpenGPOrg/go-reed-solomon/internal/codec"
	"github.com/OpenGPOrg/go-reed-solomon/internal/config"
	"github.com/OpenGPOrg/go-reed-solomon/internal/p2p"
	"github.com/OpenGPOrg/go-reed-solomon/internal/progress"
	"github.com/OpenGPOrg/go-reed-solomon/internal/proto/storagepb"
)

const (
	// Stream method names multiplexed on /opengp/storage/1.0.0.
	MethodStoreChunkStream      = "StoreChunkStream"
	MethodGetChunkStream        = "GetChunkStream"
	MethodStoreCheckpointStream = "StoreCheckpointStream"

	streamIdleTimeout = 2 * time.Minute
)

func dynamicStreamTimeout(base time.Duration, totalBytes int64) time.Duration {
	scaled := 2*time.Minute + time.Duration(totalBytes/(2*1024*1024))*time.Second
	if scaled > 2*time.Hour {
		scaled = 2 * time.Hour
	}
	if base > scaled {
		return base
	}
	return scaled
}

func transferRateMiB(bytes int64, elapsed time.Duration) float64 {
	sec := elapsed.Seconds()
	if sec <= 0 {
		return 0
	}
	return (float64(bytes) / (1024 * 1024)) / sec
}

// registerStreamHandlers binds streaming RPC handlers onto node.
func (s *Service) registerStreamHandlers(node *p2p.Node) {
	node.RegisterStreamRPCHandler(MethodStoreChunkStream, s.handleStoreChunkStream)
	node.RegisterStreamRPCHandler(MethodGetChunkStream, s.handleGetChunkStream)
	node.RegisterStreamRPCHandler(MethodStoreCheckpointStream, s.handleStoreCheckpointStream)
}

func writeStreamError(s network.Stream, method, code, msg string) {
	resp := &storagepb.RpcFrame{
		Method:    method,
		IsEnd:     true,
		ErrorCode: code,
		Error:     msg,
	}
	_ = p2p.WriteFrame(s, resp, config.MaxFrameBytes)
	_ = s.CloseWrite()
}

func sendStreamResponse(s network.Stream, method string, msg proto.Message) error {
	raw, err := proto.Marshal(msg)
	if err != nil {
		return err
	}
	_ = s.SetDeadline(time.Now().Add(streamIdleTimeout))
	if err := p2p.WriteFrame(s, &storagepb.RpcFrame{
		Method:  method,
		Payload: raw,
		IsEnd:   true,
	}, config.MaxFrameBytes); err != nil {
		return err
	}
	return s.CloseWrite()
}

// receiveFramesToWriter reads payload frames following firstFrame until IsEnd=true.
func receiveFramesToWriter(s network.Stream, method string, w io.Writer) (int64, error) {
	var total int64
	for {
		_ = s.SetReadDeadline(time.Now().Add(streamIdleTimeout))
		frame, err := p2p.ReadFrame(s, config.MaxFrameBytes)
		if err != nil {
			return total, fmt.Errorf("read %s data frame: %w", method, err)
		}
		if len(frame.Payload) > 0 {
			n, err := w.Write(frame.Payload)
			total += int64(n)
			if err != nil {
				return total, fmt.Errorf("write %s data frame: %w", method, err)
			}
		}
		if frame.IsEnd {
			return total, nil
		}
	}
}

func sendReaderAsFrames(ctx context.Context, s network.Stream, method string, r io.Reader, bar *progress.Bar) (int64, error) {
	buf := make([]byte, config.StreamFrameBytes)
	var total int64
	for {
		if ctx.Err() != nil {
			return total, ctx.Err()
		}
		n, readErr := r.Read(buf)
		if n > 0 {
			_ = s.SetWriteDeadline(time.Now().Add(streamIdleTimeout))
			if err := p2p.WriteFrame(s, &storagepb.RpcFrame{
				Method:  method,
				Payload: buf[:n],
				IsEnd:   false,
			}, config.MaxFrameBytes); err != nil {
				return total, fmt.Errorf("write %s data frame: %w", method, err)
			}
			total += int64(n)
			if bar != nil {
				bar.Add(int64(n))
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return total, fmt.Errorf("read source for %s: %w", method, readErr)
		}
	}

	_ = s.SetWriteDeadline(time.Now().Add(streamIdleTimeout))
	if err := p2p.WriteFrame(s, &storagepb.RpcFrame{
		Method: method,
		IsEnd:  true,
	}, config.MaxFrameBytes); err != nil {
		return total, fmt.Errorf("write %s end frame: %w", method, err)
	}
	return total, nil
}

// handleStoreChunkStream receives a chunk in bounded frames and writes it atomically to disk.
func (s *Service) handleStoreChunkStream(ctx context.Context, stream network.Stream, first *storagepb.RpcFrame) error {
	start := time.Now()
	meta := p2p.StreamMetaFromContext(ctx)

	var req storagepb.StoreChunkRequest
	if err := proto.Unmarshal(first.Payload, &req); err != nil {
		writeStreamError(stream, MethodStoreChunkStream, "INVALID_ARGUMENT", err.Error())
		return err
	}

	pr, pw := io.Pipe()
	type writeRes struct {
		n   int64
		sum string
		err error
	}
	done := make(chan writeRes, 1)
	go func() {
		n, sum, err := s.store.WriteChunkFromReader(req.ChunkId, pr, req.ChecksumSha256)
		done <- writeRes{n: n, sum: sum, err: err}
	}()

	var recvErr error
	if !first.IsEnd {
		_, recvErr = receiveFramesToWriter(stream, MethodStoreChunkStream, pw)
	}
	if recvErr != nil {
		_ = pw.CloseWithError(recvErr)
	} else {
		_ = pw.Close()
	}

	res := <-done
	if recvErr != nil {
		_ = sendStreamResponse(stream, MethodStoreChunkStream, &storagepb.StoreChunkResponse{
			Success:      false,
			ErrorMessage: recvErr.Error(),
		})
		return recvErr
	}
	if res.err != nil {
		s.logger.Warn("stream chunk write failed", "chunk_id", req.ChunkId, "err", res.err)
		return sendStreamResponse(stream, MethodStoreChunkStream, &storagepb.StoreChunkResponse{
			Success:      false,
			ErrorMessage: res.err.Error(),
		})
	}

	elapsed := time.Since(start)
	s.logger.Info("chunk received",
		"chunk_id", req.ChunkId,
		"bytes", res.n,
		"elapsed_ms", elapsed.Milliseconds(),
		"rate_mib_s", fmt.Sprintf("%.2f", transferRateMiB(res.n, elapsed)),
		"path", meta.Path,
		"remote", meta.Remote,
	)
	return sendStreamResponse(stream, MethodStoreChunkStream, &storagepb.StoreChunkResponse{
		Success:      true,
		BytesWritten: res.n,
	})
}

// handleGetChunkStream opens a chunk on disk and streams it back in bounded frames.
func (s *Service) handleGetChunkStream(ctx context.Context, stream network.Stream, first *storagepb.RpcFrame) error {
	start := time.Now()
	meta := p2p.StreamMetaFromContext(ctx)

	var req storagepb.GetChunkRequest
	if err := proto.Unmarshal(first.Payload, &req); err != nil {
		writeStreamError(stream, MethodGetChunkStream, "INVALID_ARGUMENT", err.Error())
		return err
	}

	f, size, err := s.store.OpenChunk(req.ChunkId)
	if err != nil || f == nil {
		hdrBytes, _ := proto.Marshal(&storagepb.GetChunkResponse{Found: false})
		_ = p2p.WriteFrame(stream, &storagepb.RpcFrame{
			Method:  MethodGetChunkStream,
			Payload: hdrBytes,
			IsEnd:   true,
		}, config.MaxFrameBytes)
		return stream.CloseWrite()
	}
	defer f.Close()

	hdrBytes, _ := proto.Marshal(&storagepb.GetChunkResponse{Found: true})
	_ = stream.SetWriteDeadline(time.Now().Add(streamIdleTimeout))
	if err := p2p.WriteFrame(stream, &storagepb.RpcFrame{
		Method:  MethodGetChunkStream,
		Payload: hdrBytes,
		IsEnd:   false,
	}, config.MaxFrameBytes); err != nil {
		return err
	}

	sent, err := sendReaderAsFrames(ctx, stream, MethodGetChunkStream, f, nil)
	if err != nil {
		return err
	}
	if err := stream.CloseWrite(); err != nil {
		return err
	}

	elapsed := time.Since(start)
	s.logger.Info("chunk sent",
		"chunk_id", req.ChunkId,
		"bytes", sent,
		"size", size,
		"elapsed_ms", elapsed.Milliseconds(),
		"rate_mib_s", fmt.Sprintf("%.2f", transferRateMiB(sent, elapsed)),
		"path", meta.Path,
		"remote", meta.Remote,
	)
	return nil
}

// handleStoreCheckpointStream streams an entire checkpoint to disk, RS-encodes it in constant
// RAM via EncodeFile, stores chunk #0 locally, streams chunks 1..k+m-1 to peers in parallel,
// publishes the manifest to KadDHT, and replies with the manifest.
func (s *Service) handleStoreCheckpointStream(ctx context.Context, stream network.Stream, first *storagepb.RpcFrame) error {
	if s.node == nil || s.node.Host() == nil {
		return sendStreamResponse(stream, MethodStoreCheckpointStream, &storagepb.StoreCheckpointResponse{
			Success:      false,
			ErrorMessage: "p2p node not attached or not running",
		})
	}

	recvStart := time.Now()
	metaInfo := p2p.StreamMetaFromContext(ctx)

	var req storagepb.StoreCheckpointRequest
	if err := proto.Unmarshal(first.Payload, &req); err != nil {
		writeStreamError(stream, MethodStoreCheckpointStream, "INVALID_ARGUMENT", err.Error())
		return err
	}

	k := int(req.K)
	if k == 0 {
		k = config.DefaultK
	}
	m := int(req.M)
	if m == 0 {
		m = config.DefaultM
	}
	rs, err := codec.New(k, m)
	if err != nil {
		return sendStreamResponse(stream, MethodStoreCheckpointStream, &storagepb.StoreCheckpointResponse{
			Success:      false,
			ErrorMessage: err.Error(),
		})
	}

	meta := map[string]any{}
	if req.MetadataJson != "" {
		if err := json.Unmarshal([]byte(req.MetadataJson), &meta); err != nil {
			return sendStreamResponse(stream, MethodStoreCheckpointStream, &storagepb.StoreCheckpointResponse{
				Success:      false,
				ErrorMessage: fmt.Sprintf("invalid metadata_json: %v", err),
			})
		}
	}

	chkID := req.CheckpointId
	if chkID == "" {
		chkID = randomCheckpointID()
	}
	serName := req.SerializerName
	if serName == "" {
		serName = "raw"
	}

	stageDir, err := os.MkdirTemp(s.store.Dir(), ".stage-"+chkID+"-*")
	if err != nil {
		return sendStreamResponse(stream, MethodStoreCheckpointStream, &storagepb.StoreCheckpointResponse{
			Success:      false,
			CheckpointId: chkID,
			ErrorMessage: fmt.Sprintf("create staging dir: %v", err),
		})
	}
	defer os.RemoveAll(stageDir)

	srcPath := filepath.Join(stageDir, "input.bin")
	srcFile, err := os.OpenFile(srcPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return sendStreamResponse(stream, MethodStoreCheckpointStream, &storagepb.StoreCheckpointResponse{
			Success:      false,
			CheckpointId: chkID,
			ErrorMessage: fmt.Sprintf("create staging file: %v", err),
		})
	}

	var recvBytes int64
	if len(req.SerializedPayload) > 0 {
		n, werr := srcFile.Write(req.SerializedPayload)
		recvBytes += int64(n)
		if werr != nil {
			_ = srcFile.Close()
			return sendStreamResponse(stream, MethodStoreCheckpointStream, &storagepb.StoreCheckpointResponse{
				Success:      false,
				CheckpointId: chkID,
				ErrorMessage: fmt.Sprintf("write staging file: %v", werr),
			})
		}
	}
	if !first.IsEnd {
		n, rerr := receiveFramesToWriter(stream, MethodStoreCheckpointStream, srcFile)
		recvBytes += n
		if rerr != nil {
			_ = srcFile.Close()
			return rerr
		}
	}
	if err := srcFile.Close(); err != nil {
		return sendStreamResponse(stream, MethodStoreCheckpointStream, &storagepb.StoreCheckpointResponse{
			Success:      false,
			CheckpointId: chkID,
			ErrorMessage: fmt.Sprintf("close staging file: %v", err),
		})
	}

	recvElapsed := time.Since(recvStart)
	s.logger.Info("checkpoint received",
		"checkpoint_id", chkID,
		"bytes", recvBytes,
		"elapsed_ms", recvElapsed.Milliseconds(),
		"rate_mib_s", fmt.Sprintf("%.2f", transferRateMiB(recvBytes, recvElapsed)),
		"path", metaInfo.Path,
		"remote", metaInfo.Remote,
	)

	totalChunks := k + m
	neededRemote := totalChunks - 1
	remoteCandidates := s.selectRemoteCandidates(ctx, chkID, totalChunks, false)
	if len(remoteCandidates) < neededRemote {
		return sendStreamResponse(stream, MethodStoreCheckpointStream, &storagepb.StoreCheckpointResponse{
			Success:      false,
			CheckpointId: chkID,
			ErrorMessage: fmt.Sprintf(
				"insufficient passive peers available: need %d (1 local + %d remote), found %d",
				totalChunks, neededRemote, 1+len(remoteCandidates),
			),
		})
	}

	shardPaths := make([]string, totalChunks)
	for i := 0; i < totalChunks; i++ {
		shardPaths[i] = filepath.Join(stageDir, fmt.Sprintf("shard_%d.chunk", i))
	}
	origLen, shardSize, checksums, err := rs.EncodeFile(srcPath, shardPaths)
	if err != nil {
		return sendStreamResponse(stream, MethodStoreCheckpointStream, &storagepb.StoreCheckpointResponse{
			Success:      false,
			CheckpointId: chkID,
			ErrorMessage: fmt.Sprintf("RS encode file: %v", err),
		})
	}

	// Store chunk #0 locally on this coordinator peer.
	chunk0ID := fmt.Sprintf("%s_chunk_0", chkID)
	chunk0File, err := os.Open(shardPaths[0])
	if err != nil {
		return sendStreamResponse(stream, MethodStoreCheckpointStream, &storagepb.StoreCheckpointResponse{
			Success:      false,
			CheckpointId: chkID,
			ErrorMessage: fmt.Sprintf("open local shard 0: %v", err),
		})
	}
	_, _, werr := s.store.WriteChunkFromReader(chunk0ID, chunk0File, checksums[0])
	_ = chunk0File.Close()
	if werr != nil {
		return sendStreamResponse(stream, MethodStoreCheckpointStream, &storagepb.StoreCheckpointResponse{
			Success:      false,
			CheckpointId: chkID,
			ErrorMessage: fmt.Sprintf("write local chunk %s: %v", chunk0ID, werr),
		})
	}

	localRecord := ChunkRecord{
		ChunkID:        chunk0ID,
		ChunkIndex:     0,
		ChunkType:      "data",
		ChecksumSHA256: checksums[0],
		SizeBytes:      shardSize,
		PeerID:         s.node.PeerID().String(),
		Addrs:          s.node.AllAddrs(),
		Endpoint:       s.node.PrimaryAddr(),
	}

	primary := remoteCandidates[:neededRemote]
	backupQueue := append([]peer.AddrInfo(nil), remoteCandidates[neededRemote:]...)
	seenPIDs := make(map[peer.ID]struct{}, len(remoteCandidates))
	for _, c := range remoteCandidates {
		seenPIDs[c.ID] = struct{}{}
	}

	var (
		queueMu      sync.Mutex
		discoverMu   sync.Mutex
		dhtRefreshed bool
	)
	nextBackup := func() (peer.AddrInfo, bool) {
		queueMu.Lock()
		if len(backupQueue) > 0 {
			cand := backupQueue[0]
			backupQueue = backupQueue[1:]
			queueMu.Unlock()
			return cand, true
		}
		queueMu.Unlock()

		discoverMu.Lock()
		defer discoverMu.Unlock()

		queueMu.Lock()
		if len(backupQueue) > 0 {
			cand := backupQueue[0]
			backupQueue = backupQueue[1:]
			queueMu.Unlock()
			return cand, true
		}
		if dhtRefreshed {
			queueMu.Unlock()
			return peer.AddrInfo{}, false
		}
		dhtRefreshed = true
		queueMu.Unlock()

		refreshed := s.selectRemoteCandidates(ctx, chkID, totalChunks, true)
		queueMu.Lock()
		defer queueMu.Unlock()
		for _, cand := range refreshed {
			if _, seen := seenPIDs[cand.ID]; seen {
				continue
			}
			seenPIDs[cand.ID] = struct{}{}
			backupQueue = append(backupQueue, cand)
		}
		if len(backupQueue) == 0 {
			return peer.AddrInfo{}, false
		}
		cand := backupQueue[0]
		backupQueue = backupQueue[1:]
		return cand, true
	}

	type uploadResult struct {
		ok     bool
		record ChunkRecord
		addrs  []multiaddr.Multiaddr
		pid    peer.ID
		errMsg string
	}
	results := make([]uploadResult, neededRemote)
	var wg sync.WaitGroup

	for i := 0; i < neededRemote; i++ {
		idx := i + 1
		wg.Add(1)
		go func(slot, chunkIdx int, cand peer.AddrInfo) {
			defer wg.Done()
			chunkType := "data"
			if chunkIdx >= k {
				chunkType = "parity"
			}
			chunkID := fmt.Sprintf("%s_chunk_%d", chkID, chunkIdx)
			lastErr := "no candidate available"
			hasCand := true

			for hasCand {
				cctx, cancel := context.WithTimeout(ctx, dynamicStreamTimeout(s.timeouts.StoreChunk, shardSize))
				err := s.uploadChunkFileStream(cctx, cand, chunkID, chunkIdx, shardPaths[chunkIdx], checksums[chunkIdx])
				cancel()
				if err != nil {
					lastErr = err.Error()
					s.logger.Warn("failed streaming chunk", "chunk_id", chunkID, "peer", cand.ID.String(), "err", err)
					cand, hasCand = nextBackup()
					continue
				}
				addrStrings := formatAddrStrings(cand.Addrs, cand.ID)
				endpoint := cand.ID.String()
				if len(addrStrings) > 0 {
					endpoint = addrStrings[0]
				}
				results[slot] = uploadResult{
					ok: true,
					record: ChunkRecord{
						ChunkID:        chunkID,
						ChunkIndex:     chunkIdx,
						ChunkType:      chunkType,
						ChecksumSHA256: checksums[chunkIdx],
						SizeBytes:      shardSize,
						PeerID:         cand.ID.String(),
						Addrs:          addrStrings,
						Endpoint:       endpoint,
					},
					addrs: cand.Addrs,
					pid:   cand.ID,
				}
				return
			}
			results[slot] = uploadResult{errMsg: lastErr}
		}(i, idx, primary[i])
	}
	wg.Wait()

	type uploadedRef struct {
		chunkID string
		pid     peer.ID
		addrs   []multiaddr.Multiaddr
	}
	records := make([]ChunkRecord, 0, totalChunks)
	records = append(records, localRecord)
	remoteRefs := make([]uploadedRef, 0, neededRemote)
	var firstErr string
	for _, r := range results {
		if r.ok {
			records = append(records, r.record)
			remoteRefs = append(remoteRefs, uploadedRef{chunkID: r.record.ChunkID, pid: r.pid, addrs: r.addrs})
		} else if firstErr == "" {
			firstErr = r.errMsg
		}
	}

	rollback := func() {
		_, _ = s.store.DeleteChunk(chunk0ID)
		for _, ref := range remoteRefs {
			reqBytes, err := proto.Marshal(&storagepb.DeleteChunkRequest{ChunkId: ref.chunkID})
			if err != nil {
				continue
			}
			dctx, cancel := context.WithTimeout(context.Background(), s.timeouts.DeleteChunk)
			_, _ = s.node.RPCCall(dctx, ref.pid, ref.addrs, "DeleteChunk", reqBytes)
			cancel()
		}
	}

	if firstErr != "" {
		rollback()
		return sendStreamResponse(stream, MethodStoreCheckpointStream, &storagepb.StoreCheckpointResponse{
			Success:      false,
			CheckpointId: chkID,
			ErrorMessage: fmt.Sprintf("chunk dispersal failed: %s", firstErr),
		})
	}

	sort.Slice(records, func(i, j int) bool {
		return records[i].ChunkIndex < records[j].ChunkIndex
	})

	now := float64(time.Now().UnixNano()) / 1e9
	manifest := &CheckpointManifest{
		CheckpointID:        chkID,
		K:                   k,
		M:                   m,
		OriginalLength:      origLen,
		Serializer:          serName,
		CreatedAt:           now,
		UpdatedAt:           now,
		CoordinatorPeerID:   s.node.PeerID().String(),
		CoordinatorEndpoint: s.node.PrimaryAddr(),
		Metadata:            meta,
		Chunks:              records,
	}

	manifestBytes, err := manifest.Marshal()
	if err != nil {
		rollback()
		return sendStreamResponse(stream, MethodStoreCheckpointStream, &storagepb.StoreCheckpointResponse{
			Success:      false,
			CheckpointId: chkID,
			ErrorMessage: fmt.Sprintf("marshal manifest: %v", err),
		})
	}

	dhtCtx, cancelDHT := context.WithTimeout(ctx, s.timeouts.DHT)
	defer cancelDHT()
	if err := s.node.DHTPutValue(dhtCtx, p2p.ManifestDHTKey(chkID), manifestBytes); err != nil {
		rollback()
		return sendStreamResponse(stream, MethodStoreCheckpointStream, &storagepb.StoreCheckpointResponse{
			Success:      false,
			CheckpointId: chkID,
			ErrorMessage: fmt.Sprintf("publish manifest to DHT: %v", err),
		})
	}

	s.logger.Info("stored checkpoint (stream)", "checkpoint_id", chkID, "bytes", origLen, "peers", totalChunks)
	return sendStreamResponse(stream, MethodStoreCheckpointStream, &storagepb.StoreCheckpointResponse{
		Success:      true,
		CheckpointId: chkID,
		ManifestJson: string(manifestBytes),
	})
}

func (s *Service) uploadChunkFileStream(ctx context.Context, cand peer.AddrInfo, chunkID string, chunkIdx int, path, checksum string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()

	stream, err := s.node.OpenStorageStream(ctx, cand.ID, cand.Addrs)
	if err != nil {
		return err
	}
	stopCancel := context.AfterFunc(ctx, func() { _ = stream.Reset() })
	defer stopCancel()

	hdr, err := proto.Marshal(&storagepb.StoreChunkRequest{
		ChunkId:        chunkID,
		ChunkIndex:     int32(chunkIdx),
		ChecksumSha256: checksum,
	})
	if err != nil {
		_ = stream.Reset()
		return err
	}
	_ = stream.SetWriteDeadline(time.Now().Add(streamIdleTimeout))
	if err := p2p.WriteFrame(stream, &storagepb.RpcFrame{
		Method:  MethodStoreChunkStream,
		Payload: hdr,
		IsEnd:   false,
	}, config.MaxFrameBytes); err != nil {
		_ = stream.Reset()
		return err
	}

	if _, err := sendReaderAsFrames(ctx, stream, MethodStoreChunkStream, f, nil); err != nil {
		_ = stream.Reset()
		return err
	}
	if err := stream.CloseWrite(); err != nil {
		_ = stream.Reset()
		return err
	}

	_ = stream.SetReadDeadline(time.Now().Add(streamIdleTimeout))
	respFrame, err := p2p.ReadFrame(stream, config.MaxFrameBytes)
	if err != nil {
		_ = stream.Reset()
		return err
	}
	_ = stream.Close()
	if respFrame.ErrorCode != "" {
		return &p2p.RPCError{Code: respFrame.ErrorCode, Message: respFrame.Error}
	}

	var resp storagepb.StoreChunkResponse
	if err := proto.Unmarshal(respFrame.Payload, &resp); err != nil {
		return err
	}
	if !resp.Success {
		if resp.ErrorMessage == "" {
			return errors.New("StoreChunkStream returned success=false")
		}
		return errors.New(resp.ErrorMessage)
	}
	return nil
}

// StoreCheckpointFile streams inputPath directly to a passive coordinator peer in constant RAM
// with an optional live progress bar on stderr.
func (c *Client) StoreCheckpointFile(ctx context.Context, inputPath string, opts StoreOptions) (*CheckpointManifest, error) {
	k := opts.K
	if k == 0 {
		k = config.DefaultK
	}
	m := opts.M
	if m == 0 {
		m = config.DefaultM
	}
	if k < 1 || m < 1 || k+m > 256 {
		return nil, fmt.Errorf("invalid RS parameters k=%d, m=%d", k, m)
	}
	serName := opts.Serializer
	if serName == "" {
		serName = "raw"
	}

	info, err := os.Stat(inputPath)
	if err != nil {
		return nil, fmt.Errorf("stat input file %q: %w", inputPath, err)
	}
	fileSize := info.Size()

	meta := opts.Metadata
	if meta == nil {
		meta = map[string]any{}
	}
	metaJSON, err := json.Marshal(meta)
	if err != nil {
		return nil, fmt.Errorf("marshal metadata: %w", err)
	}
	chkID := opts.CheckpointID
	if chkID == "" {
		chkID = randomCheckpointID()
	}

	hdrBytes, err := proto.Marshal(&storagepb.StoreCheckpointRequest{
		CheckpointId:   chkID,
		K:              int32(k),
		M:              int32(m),
		SerializerName: serName,
		MetadataJson:   string(metaJSON),
	})
	if err != nil {
		return nil, fmt.Errorf("marshal StoreCheckpointStream header: %w", err)
	}

	tried := make(map[peer.ID]struct{})
	failedCoordinators := 0
	const maxCoordinators = 3
	lastErr := "no attempts executed"

	for _, forceDHT := range []bool{false, true} {
		if failedCoordinators >= maxCoordinators {
			break
		}
		prefer := ""
		if !forceDHT {
			prefer = opts.PreferPeer
		}
		candidates := c.selectCoordinatorCandidates(ctx, prefer, forceDHT)
		for _, cand := range candidates {
			if failedCoordinators >= maxCoordinators {
				break
			}
			if _, seen := tried[cand.ID]; seen {
				continue
			}
			tried[cand.ID] = struct{}{}

			f, err := os.Open(inputPath)
			if err != nil {
				return nil, fmt.Errorf("open input file %q: %w", inputPath, err)
			}

			stream, err := c.node.OpenStorageStream(ctx, cand.ID, cand.Addrs)
			if err != nil {
				_ = f.Close()
				lastErr = err.Error()
				c.logger.Warn("passive coordinator unreachable", "checkpoint_id", chkID, "peer", cand.ID.String(), "err", err)
				continue
			}

			connInfo := p2p.ConnPathInfo(stream)
			c.logger.Info("streaming checkpoint", "checkpoint_id", chkID, "coordinator", cand.ID.String(), "bytes", fileSize, "path", connInfo.Path, "remote", connInfo.Remote)

			stopCancel := context.AfterFunc(ctx, func() { _ = stream.Reset() })
			_ = stream.SetWriteDeadline(time.Now().Add(streamIdleTimeout))
			err = p2p.WriteFrame(stream, &storagepb.RpcFrame{
				Method:  MethodStoreCheckpointStream,
				Payload: hdrBytes,
				IsEnd:   false,
			}, config.MaxFrameBytes)

			var bar *progress.Bar
			if opts.Progress {
				bar = progress.New("Uploading", fileSize, os.Stderr)
			}
			if err == nil {
				_, err = sendReaderAsFrames(ctx, stream, MethodStoreCheckpointStream, f, bar)
			}
			if bar != nil {
				bar.Finish()
			}
			_ = f.Close()
			if err == nil {
				err = stream.CloseWrite()
			}
			if err != nil {
				stopCancel()
				_ = stream.Reset()
				lastErr = err.Error()
				c.logger.Warn("failed streaming checkpoint", "checkpoint_id", chkID, "peer", cand.ID.String(), "err", err)
				continue
			}

			_ = stream.SetReadDeadline(time.Now().Add(dynamicStreamTimeout(c.timeouts.StoreCheckpoint, fileSize)))
			respFrame, err := p2p.ReadFrame(stream, config.MaxFrameBytes)
			stopCancel()
			if err != nil {
				_ = stream.Reset()
				lastErr = err.Error()
				c.logger.Warn("failed reading checkpoint response", "checkpoint_id", chkID, "peer", cand.ID.String(), "err", err)
				continue
			}
			_ = stream.Close()

			if respFrame.ErrorCode != "" {
				lastErr = fmt.Sprintf("%s: %s", respFrame.ErrorCode, respFrame.Error)
				failedCoordinators++
				continue
			}

			var resp storagepb.StoreCheckpointResponse
			if err := proto.Unmarshal(respFrame.Payload, &resp); err != nil {
				lastErr = err.Error()
				failedCoordinators++
				continue
			}
			if resp.Success {
				manifest, err := ParseManifest([]byte(resp.ManifestJson))
				if err != nil {
					return nil, fmt.Errorf("parse coordinator manifest response: %w", err)
				}
				c.logger.Info("checkpoint stored", "checkpoint_id", chkID, "coordinator", cand.ID.String(), "chunks", len(manifest.Chunks), "path", connInfo.Path)
				return manifest, nil
			}
			failedCoordinators++
			lastErr = resp.ErrorMessage
			if lastErr == "" {
				lastErr = "StoreCheckpointStream returned success=false"
			}
		}
	}

	if len(tried) == 0 {
		return nil, errors.New("no passive storage peers available in DHT or seed list")
	}
	return nil, fmt.Errorf("failed storing checkpoint [%s] via passive peers (%d tried): %s", chkID, len(tried), lastErr)
}

// RestoreCheckpointFile fetches the manifest from KadDHT, races all shard holders in parallel
// using GetChunkStream, verifies SHA-256 on the fly, and reconstructs directly to outPath
// in constant RAM with an optional live progress bar on stderr.
func (c *Client) RestoreCheckpointFile(ctx context.Context, outPath string, opts RestoreOptions) (int64, map[string]any, error) {
	if strings.TrimSpace(opts.CheckpointID) == "" {
		return 0, nil, errors.New("checkpoint_id is required")
	}

	dhtKey := p2p.ManifestDHTKey(opts.CheckpointID)
	rawManifest := c.fetchManifest(ctx, dhtKey)
	if len(rawManifest) == 0 {
		return 0, nil, fmt.Errorf("checkpoint manifest not found in DHT storage_index for id %q", opts.CheckpointID)
	}
	manifest, err := ParseManifest(rawManifest)
	if err != nil {
		return 0, nil, err
	}

	tmpDir, err := os.MkdirTemp(filepath.Dir(outPath), ".rs-restore-*")
	if err != nil {
		return 0, nil, fmt.Errorf("create restore temp dir: %w", err)
	}
	defer os.RemoveAll(tmpDir)

	var totalExpected int64
	if len(manifest.Chunks) > 0 && manifest.Chunks[0].SizeBytes > 0 {
		totalExpected = manifest.Chunks[0].SizeBytes * int64(manifest.K)
	}
	var bar *progress.Bar
	if opts.Progress {
		bar = progress.New("Downloading", totalExpected, os.Stderr)
		defer bar.Finish()
	}

	type shardFile struct {
		index int
		path  string
	}
	callCtx, cancelAll := context.WithTimeout(ctx, dynamicStreamTimeout(c.timeouts.Restore, totalExpected))
	defer cancelAll()

	var (
		mu      sync.Mutex
		seenIdx = make(map[int]struct{}, manifest.K)
		results = make([]shardFile, 0, manifest.K)
		wg      sync.WaitGroup
	)

	for i, chk := range manifest.Chunks {
		pidStr := strings.TrimSpace(chk.PeerID)
		if pidStr == "" && strings.HasPrefix(strings.TrimSpace(chk.Endpoint), "/") {
			if infos, err := p2p.ParseAddrInfos([]string{chk.Endpoint}); err == nil && len(infos) > 0 {
				pidStr = infos[0].ID.String()
			}
		}
		pid, err := peer.Decode(pidStr)
		if err != nil {
			continue
		}
		addrs := parseChunkAddrs(pid, chk.Addrs, chk.Endpoint)
		if seedAddrs := c.seedByID[pid]; len(seedAddrs) > 0 {
			addrs = mergeUniqueAddrs(addrs, seedAddrs)
		}

		wg.Add(1)
		go func(slot int, meta ChunkRecord, targetID peer.ID, targetAddrs []multiaddr.Multiaddr) {
			defer wg.Done()
			dstPath := filepath.Join(tmpDir, fmt.Sprintf("shard_%d_%d.chunk", meta.ChunkIndex, slot))
			connInfo, err := c.fetchChunkFileStream(callCtx, targetID, targetAddrs, meta.ChunkID, meta.ChecksumSHA256, dstPath, bar)
			if err != nil {
				if callCtx.Err() == nil {
					c.logger.Warn("chunk stream fetch failed", "chunk_id", meta.ChunkID, "peer", targetID.String(), "err", err)
				}
				return
			}
			c.logger.Info("chunk fetched", "chunk_id", meta.ChunkID, "peer", targetID.String(), "path", connInfo.Path, "remote", connInfo.Remote)

			mu.Lock()
			if _, dup := seenIdx[meta.ChunkIndex]; !dup && len(results) < manifest.K {
				seenIdx[meta.ChunkIndex] = struct{}{}
				results = append(results, shardFile{index: meta.ChunkIndex, path: dstPath})
				if len(results) >= manifest.K {
					cancelAll()
				}
			}
			mu.Unlock()
		}(i, chk, pid, addrs)
	}
	wg.Wait()

	if len(results) < manifest.K {
		return 0, nil, fmt.Errorf(
			"failed to restore checkpoint [%s]: retrieved %d/%d chunks required for RS reconstruction",
			opts.CheckpointID, len(results), manifest.K,
		)
	}

	paths := make([]string, len(results))
	indices := make([]int, len(results))
	for i, sf := range results {
		paths[i] = sf.path
		indices[i] = sf.index
	}

	rs, err := codec.New(manifest.K, manifest.M)
	if err != nil {
		return 0, nil, err
	}
	if err := os.MkdirAll(filepath.Dir(outPath), 0o755); err != nil {
		return 0, nil, err
	}
	if err := rs.DecodeFiles(paths, indices, manifest.OriginalLength, outPath); err != nil {
		return 0, nil, fmt.Errorf("RS decode checkpoint [%s]: %w", opts.CheckpointID, err)
	}
	return manifest.OriginalLength, manifest.Metadata, nil
}

func (c *Client) fetchChunkFileStream(
	ctx context.Context,
	targetID peer.ID,
	targetAddrs []multiaddr.Multiaddr,
	chunkID string,
	expectedSHA256 string,
	dstPath string,
	bar *progress.Bar,
) (p2p.StreamMeta, error) {
	stream, err := c.node.OpenStorageStream(ctx, targetID, targetAddrs)
	if err != nil {
		return p2p.StreamMeta{Path: "unknown"}, err
	}
	connInfo := p2p.ConnPathInfo(stream)
	stopCancel := context.AfterFunc(ctx, func() { _ = stream.Reset() })
	defer stopCancel()

	reqBytes, err := proto.Marshal(&storagepb.GetChunkRequest{ChunkId: chunkID})
	if err != nil {
		_ = stream.Reset()
		return connInfo, err
	}
	_ = stream.SetWriteDeadline(time.Now().Add(streamIdleTimeout))
	if err := p2p.WriteFrame(stream, &storagepb.RpcFrame{
		Method:  MethodGetChunkStream,
		Payload: reqBytes,
		IsEnd:   true,
	}, config.MaxFrameBytes); err != nil {
		_ = stream.Reset()
		return connInfo, err
	}
	if err := stream.CloseWrite(); err != nil {
		_ = stream.Reset()
		return connInfo, err
	}

	_ = stream.SetReadDeadline(time.Now().Add(streamIdleTimeout))
	hdrFrame, err := p2p.ReadFrame(stream, config.MaxFrameBytes)
	if err != nil {
		_ = stream.Reset()
		return connInfo, err
	}
	if hdrFrame.ErrorCode != "" {
		_ = stream.Reset()
		return connInfo, &p2p.RPCError{Code: hdrFrame.ErrorCode, Message: hdrFrame.Error}
	}

	var hdr storagepb.GetChunkResponse
	if err := proto.Unmarshal(hdrFrame.Payload, &hdr); err != nil || !hdr.Found {
		_ = stream.Close()
		return connInfo, fmt.Errorf("chunk %s not found on %s", chunkID, targetID)
	}

	f, err := os.OpenFile(dstPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		_ = stream.Reset()
		return connInfo, err
	}
	hasher := sha256.New()
	mw := io.MultiWriter(f, hasher)
	var written int64
	if !hdrFrame.IsEnd {
		for {
			_ = stream.SetReadDeadline(time.Now().Add(streamIdleTimeout))
			frame, err := p2p.ReadFrame(stream, config.MaxFrameBytes)
			if err != nil {
				_ = f.Close()
				_ = os.Remove(dstPath)
				_ = stream.Reset()
				return connInfo, err
			}
			if len(frame.Payload) > 0 {
				n, werr := mw.Write(frame.Payload)
				written += int64(n)
				if werr != nil {
					_ = f.Close()
					_ = os.Remove(dstPath)
					_ = stream.Reset()
					return connInfo, werr
				}
				if bar != nil {
					bar.Add(int64(n))
				}
			}
			if frame.IsEnd {
				break
			}
		}
	}
	_ = stream.Close()
	if err := f.Close(); err != nil {
		_ = os.Remove(dstPath)
		return connInfo, err
	}
	if expectedSHA256 != "" {
		got := hex.EncodeToString(hasher.Sum(nil))
		if got != expectedSHA256 {
			_ = os.Remove(dstPath)
			return connInfo, fmt.Errorf("checksum mismatch for %s: got %s want %s", chunkID, got, expectedSHA256)
		}
	}
	_ = written
	return connInfo, nil
}
