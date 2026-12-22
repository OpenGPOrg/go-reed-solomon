// Package serializer implements wire-compatible activation framing formats
// matching the Python rs_p2p serializers ("raw", "tensor", and "json").
package serializer

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
)

var tensorMagic = []byte("TENS")

// Serializer encodes and decodes payload bytes together with JSON metadata.
type Serializer interface {
	Name() string
	Serialize(payload []byte, metadata map[string]any) ([]byte, error)
	Deserialize(data []byte) ([]byte, map[string]any, error)
}

// RawSerializer encodes data as: [4B BE uint32 metaLen][JSON metadata][raw payload].
type RawSerializer struct{}

// Name returns "raw".
func (RawSerializer) Name() string { return "raw" }

// Serialize encodes payload and metadata in raw format.
func (RawSerializer) Serialize(payload []byte, metadata map[string]any) ([]byte, error) {
	if metadata == nil {
		metadata = map[string]any{}
	}
	metaBytes, err := json.Marshal(metadata)
	if err != nil {
		return nil, fmt.Errorf("marshal raw metadata: %w", err)
	}
	if uint64(len(metaBytes)) > uint64(^uint32(0)) {
		return nil, fmt.Errorf("raw metadata exceeds uint32 length: %d", len(metaBytes))
	}

	out := make([]byte, 4+len(metaBytes)+len(payload))
	binary.BigEndian.PutUint32(out[:4], uint32(len(metaBytes)))
	copy(out[4:], metaBytes)
	copy(out[4+len(metaBytes):], payload)
	return out, nil
}

// Deserialize decodes raw-framed bytes into payload and metadata.
func (RawSerializer) Deserialize(data []byte) ([]byte, map[string]any, error) {
	if len(data) < 4 {
		return nil, nil, errors.New("corrupt raw payload: too short for header")
	}
	metaLen := uint64(binary.BigEndian.Uint32(data[:4]))
	if metaLen > uint64(len(data)-4) {
		return nil, nil, fmt.Errorf("corrupt raw payload: metadata length %d exceeds remaining %d bytes", metaLen, len(data)-4)
	}

	meta := map[string]any{}
	if metaLen > 0 {
		if err := json.Unmarshal(data[4:4+metaLen], &meta); err != nil {
			return nil, nil, fmt.Errorf("decode raw metadata: %w", err)
		}
		if meta == nil {
			meta = map[string]any{}
		}
	}

	payload := make([]byte, len(data)-4-int(metaLen))
	copy(payload, data[4+metaLen:])
	return payload, meta, nil
}

// TensorSerializer encodes data as: ["TENS"][4B BE uint32 metaLen][JSON metadata][raw payload].
type TensorSerializer struct{}

// Name returns "tensor".
func (TensorSerializer) Name() string { return "tensor" }

// Serialize encodes tensor payload bytes and metadata without mutating the caller's map.
func (TensorSerializer) Serialize(payload []byte, metadata map[string]any) ([]byte, error) {
	meta := make(map[string]any, len(metadata)+3)
	maps.Copy(meta, metadata)
	if _, ok := meta["layer_index"]; !ok {
		meta["layer_index"] = 0
	}
	if _, ok := meta["shape"]; !ok {
		meta["shape"] = []int{len(payload)}
	}
	if _, ok := meta["dtype"]; !ok {
		meta["dtype"] = "uint8"
	}

	metaBytes, err := json.Marshal(meta)
	if err != nil {
		return nil, fmt.Errorf("marshal tensor metadata: %w", err)
	}
	if uint64(len(metaBytes)) > uint64(^uint32(0)) {
		return nil, fmt.Errorf("tensor metadata exceeds uint32 length: %d", len(metaBytes))
	}

	out := make([]byte, 8+len(metaBytes)+len(payload))
	copy(out[:4], tensorMagic)
	binary.BigEndian.PutUint32(out[4:8], uint32(len(metaBytes)))
	copy(out[8:], metaBytes)
	copy(out[8+len(metaBytes):], payload)
	return out, nil
}

// Deserialize decodes TENS-framed bytes into payload and metadata.
func (TensorSerializer) Deserialize(data []byte) ([]byte, map[string]any, error) {
	if len(data) < 8 || !bytes.Equal(data[:4], tensorMagic) {
		return nil, nil, errors.New("invalid tensor activation payload format (bad magic)")
	}
	metaLen := uint64(binary.BigEndian.Uint32(data[4:8]))
	if metaLen > uint64(len(data)-8) {
		return nil, nil, fmt.Errorf("corrupt tensor payload: metadata length %d exceeds remaining %d bytes", metaLen, len(data)-8)
	}

	meta := map[string]any{}
	if metaLen > 0 {
		if err := json.Unmarshal(data[8:8+metaLen], &meta); err != nil {
			return nil, nil, fmt.Errorf("decode tensor metadata: %w", err)
		}
		if meta == nil {
			meta = map[string]any{}
		}
	}

	payload := make([]byte, len(data)-8-int(metaLen))
	copy(payload, data[8+metaLen:])
	return payload, meta, nil
}

// JSONSerializer encodes a valid JSON payload inside {"metadata": ..., "payload": ...}.
type JSONSerializer struct{}

type jsonContainer struct {
	Metadata map[string]any  `json:"metadata"`
	Payload  json.RawMessage `json:"payload"`
}

// Name returns "json".
func (JSONSerializer) Name() string { return "json" }

// Serialize validates payload as JSON and wraps it with metadata.
func (JSONSerializer) Serialize(payload []byte, metadata map[string]any) ([]byte, error) {
	if !json.Valid(payload) {
		return nil, errors.New("json serializer requires valid JSON payload bytes")
	}
	if metadata == nil {
		metadata = map[string]any{}
	}
	return json.Marshal(jsonContainer{
		Metadata: metadata,
		Payload:  json.RawMessage(payload),
	})
}

// Deserialize unwraps a JSON container into raw JSON payload bytes and metadata.
func (JSONSerializer) Deserialize(data []byte) ([]byte, map[string]any, error) {
	var c jsonContainer
	if err := json.Unmarshal(data, &c); err != nil {
		return nil, nil, fmt.Errorf("decode json container: %w", err)
	}
	if c.Metadata == nil {
		c.Metadata = map[string]any{}
	}
	payload := make([]byte, len(c.Payload))
	copy(payload, c.Payload)
	return payload, c.Metadata, nil
}

var registry = map[string]Serializer{
	"raw":    RawSerializer{},
	"tensor": TensorSerializer{},
	"json":   JSONSerializer{},
}

// Get looks up a serializer by case-insensitive name.
func Get(name string) (Serializer, error) {
	s, ok := registry[strings.ToLower(strings.TrimSpace(name))]
	if !ok {
		return nil, fmt.Errorf("unknown serializer %q (available: %v)", name, Names())
	}
	return s, nil
}

// Names returns the sorted list of registered serializer names.
func Names() []string {
	names := make([]string, 0, len(registry))
	for k := range registry {
		names = append(names, k)
	}
	slices.Sort(names)
	return names
}
