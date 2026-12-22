// Package p2p provides length-prefixed protobuf RPC framing, peer identity
// persistence, KadDHT manifest validation, and the go-libp2p Node scaffold.
package p2p

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"google.golang.org/protobuf/proto"

	"github.com/OpenGPOrg/go-reed-solomon/internal/config"
	"github.com/OpenGPOrg/go-reed-solomon/internal/proto/storagepb"
)

// ErrFrameTooLarge is returned when an inbound or outbound RpcFrame exceeds maxBytes.
var ErrFrameTooLarge = errors.New("rpc frame exceeds maximum allowed size")

// RPCError represents a structured RPC error returned locally or by a remote peer.
type RPCError struct {
	Code    string
	Message string
}

// Error implements the error interface.
func (e *RPCError) Error() string {
	code := e.Code
	if code == "" {
		code = "INTERNAL"
	}
	msg := e.Message
	if msg == "" {
		msg = code
	}
	return fmt.Sprintf("%s: %s", code, msg)
}

// WriteFrame writes a 4-byte big-endian length-prefixed RpcFrame in bounded slices.
func WriteFrame(w io.Writer, frame *storagepb.RpcFrame, maxBytes int) error {
	if frame == nil {
		return errors.New("cannot write nil RpcFrame")
	}
	if maxBytes <= 0 {
		maxBytes = config.MaxFrameBytes
	}

	raw, err := proto.Marshal(frame)
	if err != nil {
		return fmt.Errorf("marshal RpcFrame: %w", err)
	}
	if len(raw) > maxBytes {
		return fmt.Errorf("%w: outbound size %d exceeds limit %d", ErrFrameTooLarge, len(raw), maxBytes)
	}

	var header [4]byte
	binary.BigEndian.PutUint32(header[:], uint32(len(raw)))
	if err := writeAll(w, header[:]); err != nil {
		return fmt.Errorf("write RpcFrame header: %w", err)
	}

	for offset := 0; offset < len(raw); offset += config.WriteChunkSize {
		end := offset + config.WriteChunkSize
		if end > len(raw) {
			end = len(raw)
		}
		if err := writeAll(w, raw[offset:end]); err != nil {
			return fmt.Errorf("write RpcFrame body: %w", err)
		}
	}
	return nil
}

// ReadFrame reads a 4-byte big-endian length-prefixed RpcFrame while enforcing maxBytes.
func ReadFrame(r io.Reader, maxBytes int) (*storagepb.RpcFrame, error) {
	if maxBytes <= 0 {
		maxBytes = config.MaxFrameBytes
	}

	var header [4]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return nil, fmt.Errorf("read RpcFrame header: %w", err)
	}
	length := uint64(binary.BigEndian.Uint32(header[:]))
	if length == 0 {
		return nil, errors.New("received zero-length RpcFrame")
	}
	if length > uint64(maxBytes) {
		return nil, fmt.Errorf("%w: inbound size %d exceeds limit %d", ErrFrameTooLarge, length, maxBytes)
	}

	body := make([]byte, int(length))
	if _, err := io.ReadFull(r, body); err != nil {
		return nil, fmt.Errorf("read RpcFrame body: %w", err)
	}

	frame := &storagepb.RpcFrame{}
	if err := proto.Unmarshal(body, frame); err != nil {
		return nil, fmt.Errorf("unmarshal RpcFrame: %w", err)
	}
	return frame, nil
}

func writeAll(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}
