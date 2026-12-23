package main

import (
	"slices"
	"testing"
)

func TestParseStoreFlags(t *testing.T) {
	seed := "/ip4/127.0.0.1/udp/4001/quic-v1/p2p/12D3KooWJ3hBWMh8zZTrYnPsAQcNWuhJGphNkTFf34UbM442UUhU"

	t.Run("input flag before other flags", func(t *testing.T) {
		opts, err := parseStoreFlags([]string{
			"--input", "./input/test.txt",
			"--checkpoint-id", "demo1",
			"--serializer", "raw",
			"--seeds", seed,
		})
		if err != nil {
			t.Fatalf("parseStoreFlags failed: %v", err)
		}
		if opts.inputPath != "./input/test.txt" || opts.checkpointID != "demo1" || opts.serializer != "raw" {
			t.Fatalf("unexpected opts: %+v", opts)
		}
		if !slices.Equal(opts.seeds, []string{seed}) {
			t.Fatalf("seeds = %v, want [%s]", opts.seeds, seed)
		}
	})

	t.Run("input flag after other flags", func(t *testing.T) {
		opts, err := parseStoreFlags([]string{
			"--checkpoint-id", "demo2",
			"--serializer", "json",
			"--seeds", seed,
			"--input", "./input/data.json",
		})
		if err != nil {
			t.Fatalf("parseStoreFlags failed: %v", err)
		}
		if opts.inputPath != "./input/data.json" || opts.checkpointID != "demo2" || opts.serializer != "json" {
			t.Fatalf("unexpected opts: %+v", opts)
		}
	})

	t.Run("trailing positional fallback", func(t *testing.T) {
		opts, err := parseStoreFlags([]string{
			"--seeds", seed,
			"./input/fallback.bin",
		})
		if err != nil {
			t.Fatalf("parseStoreFlags failed: %v", err)
		}
		if opts.inputPath != "./input/fallback.bin" {
			t.Fatalf("inputPath = %q, want ./input/fallback.bin", opts.inputPath)
		}
	})

	t.Run("validation errors", func(t *testing.T) {
		cases := []struct {
			name string
			args []string
		}{
			{"missing input", []string{"--seeds", seed}},
			{"missing seeds", []string{"--input", "./input/test.txt"}},
			{"conflicting input and positional", []string{"--input", "./a.bin", "--seeds", seed, "./b.bin"}},
			{"extra positional args", []string{"--seeds", seed, "./a.bin", "./b.bin"}},
		}
		for _, tc := range cases {
			if _, err := parseStoreFlags(tc.args); err == nil {
				t.Errorf("%s: expected error, got nil", tc.name)
			}
		}
	})
}

func TestParseRestoreFlags(t *testing.T) {
	seed := "/ip4/127.0.0.1/udp/4001/quic-v1/p2p/12D3KooWJ3hBWMh8zZTrYnPsAQcNWuhJGphNkTFf34UbM442UUhU"

	t.Run("checkpoint-id flag before other flags", func(t *testing.T) {
		opts, err := parseRestoreFlags([]string{
			"--checkpoint-id", "demo1",
			"--serializer", "raw",
			"--seeds", seed,
			"--out", "./restored.bin",
		})
		if err != nil {
			t.Fatalf("parseRestoreFlags failed: %v", err)
		}
		if opts.checkpointID != "demo1" || opts.outPath != "./restored.bin" || opts.serializer != "raw" {
			t.Fatalf("unexpected opts: %+v", opts)
		}
		if !slices.Equal(opts.seeds, []string{seed}) {
			t.Fatalf("seeds = %v, want [%s]", opts.seeds, seed)
		}
	})

	t.Run("checkpoint-id flag after other flags", func(t *testing.T) {
		opts, err := parseRestoreFlags([]string{
			"--out", "./out.bin",
			"--seeds", seed,
			"--checkpoint-id", "demo2",
		})
		if err != nil {
			t.Fatalf("parseRestoreFlags failed: %v", err)
		}
		if opts.checkpointID != "demo2" || opts.outPath != "./out.bin" {
			t.Fatalf("unexpected opts: %+v", opts)
		}
	})

	t.Run("trailing positional fallback", func(t *testing.T) {
		opts, err := parseRestoreFlags([]string{
			"--out", "./out.bin",
			"--seeds", seed,
			"demo3",
		})
		if err != nil {
			t.Fatalf("parseRestoreFlags failed: %v", err)
		}
		if opts.checkpointID != "demo3" {
			t.Fatalf("checkpointID = %q, want demo3", opts.checkpointID)
		}
	})

	t.Run("validation errors", func(t *testing.T) {
		cases := []struct {
			name string
			args []string
		}{
			{"missing checkpoint-id", []string{"--out", "./out.bin", "--seeds", seed}},
			{"missing out", []string{"--checkpoint-id", "demo1", "--seeds", seed}},
			{"missing seeds", []string{"--checkpoint-id", "demo1", "--out", "./out.bin"}},
			{"conflicting checkpoint-id and positional", []string{"--checkpoint-id", "demo1", "--out", "./out.bin", "--seeds", seed, "demo2"}},
			{"extra positional args", []string{"--out", "./out.bin", "--seeds", seed, "demo1", "demo2"}},
		}
		for _, tc := range cases {
			if _, err := parseRestoreFlags(tc.args); err == nil {
				t.Errorf("%s: expected error, got nil", tc.name)
			}
		}
	})
}
