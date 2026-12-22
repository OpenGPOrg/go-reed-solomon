package serializer

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"testing"
)

func TestRawSerializerRoundTrip(t *testing.T) {
	s, err := Get("RAW")
	if err != nil {
		t.Fatalf("Get(RAW): %v", err)
	}
	payload := []byte{0x00, 0x01, 0xfe, 0xff, 'o', 'k'}
	meta := map[string]any{"filename": "test.bin", "size": float64(len(payload))}

	raw, err := s.Serialize(payload, meta)
	if err != nil {
		t.Fatalf("Serialize: %v", err)
	}
	gotPayload, gotMeta, err := s.Deserialize(raw)
	if err != nil {
		t.Fatalf("Deserialize: %v", err)
	}
	if !bytes.Equal(gotPayload, payload) {
		t.Fatalf("payload mismatch: got %x, want %x", gotPayload, payload)
	}
	if gotMeta["filename"] != "test.bin" || gotMeta["size"] != float64(len(payload)) {
		t.Fatalf("metadata mismatch: %#v", gotMeta)
	}
}

func TestTensorSerializerRoundTripAndDefaults(t *testing.T) {
	s, err := Get("tensor")
	if err != nil {
		t.Fatalf("Get(tensor): %v", err)
	}
	callerMeta := map[string]any{"run": "abc"}
	payload := []byte("tensor-bytes-1234")

	encoded, err := s.Serialize(payload, callerMeta)
	if err != nil {
		t.Fatalf("Serialize: %v", err)
	}
	if _, exists := callerMeta["layer_index"]; exists {
		t.Fatalf("Serialize mutated caller metadata map: %#v", callerMeta)
	}
	if !bytes.HasPrefix(encoded, []byte("TENS")) {
		t.Fatalf("missing TENS magic prefix")
	}

	gotPayload, gotMeta, err := s.Deserialize(encoded)
	if err != nil {
		t.Fatalf("Deserialize: %v", err)
	}
	if !bytes.Equal(gotPayload, payload) {
		t.Fatalf("payload mismatch: got %q, want %q", gotPayload, payload)
	}
	if gotMeta["run"] != "abc" || gotMeta["layer_index"] != float64(0) || gotMeta["dtype"] != "uint8" {
		t.Fatalf("unexpected default metadata: %#v", gotMeta)
	}
	shape, ok := gotMeta["shape"].([]any)
	if !ok || len(shape) != 1 || shape[0] != float64(len(payload)) {
		t.Fatalf("unexpected shape metadata: %#v", gotMeta["shape"])
	}
}

func TestJSONSerializerRoundTrip(t *testing.T) {
	s, err := Get("json")
	if err != nil {
		t.Fatalf("Get(json): %v", err)
	}
	payload := []byte(`{"values":[1,2,3]}`)
	meta := map[string]any{"tag": "v1"}

	encoded, err := s.Serialize(payload, meta)
	if err != nil {
		t.Fatalf("Serialize: %v", err)
	}
	gotPayload, gotMeta, err := s.Deserialize(encoded)
	if err != nil {
		t.Fatalf("Deserialize: %v", err)
	}
	if !json.Valid(gotPayload) || !bytes.Equal(gotPayload, payload) {
		t.Fatalf("payload mismatch: got %s, want %s", gotPayload, payload)
	}
	if gotMeta["tag"] != "v1" {
		t.Fatalf("metadata mismatch: %#v", gotMeta)
	}
}

func TestSerializerErrors(t *testing.T) {
	if _, err := Get("unknown"); err == nil {
		t.Error("expected error for unknown serializer")
	}

	raw := RawSerializer{}
	if _, _, err := raw.Deserialize([]byte{0, 1}); err == nil {
		t.Error("expected error for short raw header")
	}
	badLen := make([]byte, 4)
	binary.BigEndian.PutUint32(badLen, 99)
	if _, _, err := raw.Deserialize(badLen); err == nil {
		t.Error("expected error for overflowing raw meta length")
	}
	if _, _, err := raw.Deserialize(append([]byte{0, 0, 0, 2}, []byte("{x")...)); err == nil {
		t.Error("expected error for invalid raw JSON metadata")
	}

	tens := TensorSerializer{}
	if _, _, err := tens.Deserialize([]byte("NOPE\x00\x00\x00\x00")); err == nil {
		t.Error("expected error for bad tensor magic")
	}
	badTens := append([]byte("TENS"), badLen...)
	if _, _, err := tens.Deserialize(badTens); err == nil {
		t.Error("expected error for overflowing tensor meta length")
	}

	js := JSONSerializer{}
	if _, err := js.Serialize([]byte("{not-json"), nil); err == nil {
		t.Error("expected error for invalid JSON input")
	}
	if _, _, err := js.Deserialize([]byte("not-json")); err == nil {
		t.Error("expected error for corrupt JSON container")
	}
}
