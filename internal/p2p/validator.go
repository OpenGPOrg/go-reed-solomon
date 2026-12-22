package p2p

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	record "github.com/libp2p/go-libp2p-record"

	"github.com/OpenGPOrg/go-reed-solomon/internal/config"
)

// ManifestDHTKey returns the KadDHT key for a checkpoint manifest under /storage_index/.
func ManifestDHTKey(checkpointID string) string {
	return "/" + config.NamespaceStorageIndex + "/" + checkpointID
}

// StorageManifestValidator validates JSON checkpoint manifests and selects the freshest valid record.
type StorageManifestValidator struct{}

// Validate implements record.Validator.
func (StorageManifestValidator) Validate(_ string, value []byte) error {
	_, err := parseManifest(value)
	return err
}

// Select implements record.Validator, choosing the valid manifest with the newest timestamp.
func (StorageManifestValidator) Select(_ string, values [][]byte) (int, error) {
	if len(values) == 0 {
		return -1, errors.New("cannot select from empty value list")
	}

	bestIdx := -1
	bestTS := 0.0
	for i, raw := range values {
		obj, err := parseManifest(raw)
		if err != nil {
			continue
		}
		ts := manifestTimestamp(obj)
		if bestIdx == -1 || ts > bestTS {
			bestIdx = i
			bestTS = ts
		}
	}
	if bestIdx == -1 {
		return -1, errors.New("no valid storage manifest found in candidate values")
	}
	return bestIdx, nil
}

// NewDHTValidator builds a strict NamespacedValidator for /pk/ and /storage_index/.
func NewDHTValidator() record.NamespacedValidator {
	return record.NamespacedValidator{
		"pk":                        record.PublicKeyValidator{},
		config.NamespaceStorageIndex: StorageManifestValidator{},
	}
}

func parseManifest(raw []byte) (map[string]any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()

	var obj map[string]any
	if err := dec.Decode(&obj); err != nil {
		return nil, fmt.Errorf("invalid manifest JSON: %w", err)
	}
	if obj == nil {
		return nil, errors.New("manifest JSON must be an object")
	}

	chkID, ok := obj["checkpoint_id"].(string)
	if !ok || strings.TrimSpace(chkID) == "" {
		return nil, errors.New("manifest missing non-empty string 'checkpoint_id'")
	}

	for _, field := range []string{"k", "m"} {
		val, exists := obj[field]
		if !exists {
			return nil, fmt.Errorf("manifest missing integer field %q", field)
		}
		num, ok := val.(json.Number)
		if !ok {
			return nil, fmt.Errorf("manifest field %q must be an integer >= 1", field)
		}
		iv, err := num.Int64()
		if err != nil || iv < 1 {
			return nil, fmt.Errorf("manifest field %q must be an integer >= 1", field)
		}
	}

	chunks, ok := obj["chunks"].([]any)
	if !ok || chunks == nil {
		return nil, errors.New("manifest field 'chunks' must be a list")
	}

	return obj, nil
}

func manifestTimestamp(obj map[string]any) float64 {
	for _, field := range []string{"updated_at", "created_at"} {
		raw, ok := obj[field]
		if !ok || raw == nil {
			continue
		}
		if num, ok := raw.(json.Number); ok {
			if f, err := num.Float64(); err == nil && f != 0 {
				return f
			}
		}
	}
	return 0
}
