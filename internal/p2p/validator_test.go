package p2p

import "testing"

func TestManifestDHTKey(t *testing.T) {
	got := ManifestDHTKey("chk-123")
	want := "/storage_index/chk-123"
	if got != want {
		t.Fatalf("ManifestDHTKey = %q, want %q", got, want)
	}
}

func TestStorageManifestValidator(t *testing.T) {
	v := StorageManifestValidator{}

	valid := []byte(`{"checkpoint_id":"chk1","k":4,"m":2,"chunks":[],"created_at":100}`)
	if err := v.Validate("/storage_index/chk1", valid); err != nil {
		t.Fatalf("Validate valid manifest failed: %v", err)
	}

	invalid := []struct {
		name string
		raw  string
	}{
		{"invalid json", `{not-json`},
		{"null", `null`},
		{"array root", `[]`},
		{"missing checkpoint_id", `{"k":4,"m":2,"chunks":[]}`},
		{"empty checkpoint_id", `{"checkpoint_id":"  ","k":4,"m":2,"chunks":[]}`},
		{"zero k", `{"checkpoint_id":"c","k":0,"m":2,"chunks":[]}`},
		{"float k", `{"checkpoint_id":"c","k":4.5,"m":2,"chunks":[]}`},
		{"bool m", `{"checkpoint_id":"c","k":4,"m":true,"chunks":[]}`},
		{"missing chunks", `{"checkpoint_id":"c","k":4,"m":2}`},
		{"chunks not array", `{"checkpoint_id":"c","k":4,"m":2,"chunks":{}}`},
	}

	for _, tc := range invalid {
		if err := v.Validate("/storage_index/c", []byte(tc.raw)); err == nil {
			t.Errorf("%s: expected error, got nil", tc.name)
		}
	}
}

func TestStorageManifestSelect(t *testing.T) {
	v := StorageManifestValidator{}

	if _, err := v.Select("/storage_index/c", nil); err == nil {
		t.Fatal("expected error for empty values slice")
	}
	if _, err := v.Select("/storage_index/c", [][]byte{[]byte(`bad`), []byte(`{}`)}); err == nil {
		t.Fatal("expected error when no valid manifests exist")
	}

	older := []byte(`{"checkpoint_id":"c","k":4,"m":2,"chunks":[],"created_at":100}`)
	newest := []byte(`{"checkpoint_id":"c","k":4,"m":2,"chunks":[],"created_at":50,"updated_at":200.5}`)
	corrupt := []byte(`{"checkpoint_id":"c","k":"bad","chunks":[]}`)

	idx, err := v.Select("/storage_index/c", [][]byte{corrupt, older, newest})
	if err != nil {
		t.Fatalf("Select failed: %v", err)
	}
	if idx != 2 {
		t.Fatalf("Select = %d, want 2", idx)
	}
}

func TestNewDHTValidatorNamespaced(t *testing.T) {
	nv := NewDHTValidator()
	valid := []byte(`{"checkpoint_id":"c1","k":4,"m":2,"chunks":[]}`)
	if err := nv.Validate("/storage_index/c1", valid); err != nil {
		t.Fatalf("NamespacedValidator valid manifest failed: %v", err)
	}
	if err := nv.Validate("/unknown_ns/c1", valid); err == nil {
		t.Fatal("expected error for unknown namespace")
	}
}
