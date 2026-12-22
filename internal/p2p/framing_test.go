package p2p

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"

	"github.com/OpenGPOrg/go-reed-solomon/internal/config"
	"github.com/OpenGPOrg/go-reed-solomon/internal/proto/storagepb"
)

func TestFrameRoundTrip(t *testing.T) {
	want := &storagepb.RpcFrame{
		Method:  "GetChunk",
		Payload: []byte("hello-frame"),
		IsEnd:   true,
	}

	var buf bytes.Buffer
	if err := WriteFrame(&buf, want, config.MaxFrameBytes); err != nil {
		t.Fatalf("WriteFrame: %v", err)
	}
	got, err := ReadFrame(&buf, config.MaxFrameBytes)
	if err != nil {
		t.Fatalf("ReadFrame: %v", err)
	}
	if got.Method != want.Method || !bytes.Equal(got.Payload, want.Payload) || got.IsEnd != want.IsEnd {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestFrameMultiChunkOverPipe(t *testing.T) {
	payload := bytes.Repeat([]byte("A"), config.WriteChunkSize*2+1337)
	want := &storagepb.RpcFrame{
		Method:  "StoreChunk",
		Payload: payload,
		IsEnd:   true,
	}

	pr, pw := io.Pipe()
	errCh := make(chan error, 1)
	go func() {
		err := WriteFrame(pw, want, config.MaxFrameBytes)
		_ = pw.CloseWithError(err)
		errCh <- err
	}()

	got, err := ReadFrame(pr, config.MaxFrameBytes)
	_ = pr.Close()
	if err != nil {
		t.Fatalf("ReadFrame: %v", err)
	}
	if werr := <-errCh; werr != nil {
		t.Fatalf("WriteFrame: %v", werr)
	}
	if !bytes.Equal(got.Payload, payload) {
		t.Fatalf("payload length got %d, want %d", len(got.Payload), len(payload))
	}
}

func TestFrameErrors(t *testing.T) {
	// Zero-length frame.
	var zero [4]byte
	if _, err := ReadFrame(bytes.NewReader(zero[:]), 1024); err == nil {
		t.Error("expected error for zero-length frame")
	}

	// Oversized outbound frame.
	big := &storagepb.RpcFrame{
		Method:  "StoreChunk",
		Payload: make([]byte, 256),
	}
	var buf bytes.Buffer
	if err := WriteFrame(&buf, big, 64); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("WriteFrame oversized err = %v, want ErrFrameTooLarge", err)
	}

	// Oversized inbound header.
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], 1024)
	if _, err := ReadFrame(bytes.NewReader(hdr[:]), 64); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("ReadFrame oversized err = %v, want ErrFrameTooLarge", err)
	}

	// Truncated body.
	binary.BigEndian.PutUint32(hdr[:], 20)
	truncated := append(hdr[:], []byte("short")...)
	if _, err := ReadFrame(bytes.NewReader(truncated), 64); err == nil {
		t.Error("expected error for truncated body")
	}
}
