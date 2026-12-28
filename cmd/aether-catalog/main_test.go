package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/divyam234/aether-catalog/internal/format"
)

func TestCompactCatalogFilePreservesVectorsAndDropsDeletes(t *testing.T) {
	dir := t.TempDir()
	catPath := filepath.Join(dir, "aether-catalog.zst")

	idx := &format.Index{
		Version:    format.FormatVersion,
		Epoch:      "2026-Q4",
		Model:      "embeddinggemma-300m",
		Dimensions: 4,
		Asset:      "aether-catalog.zst",
		Bootstrap: &format.BootstrapState{
			MovieCursor: 100000,
			TVCursor:    30000,
			TotalMovies: 100000,
			TotalTV:     30000,
			Complete:    true,
		},
	}

	r1, err := format.NewUpsertRecord(format.CatalogItem{
		ID:          "tmdb:movie:1",
		Kind:        "movie",
		TMDBID:      1,
		Title:       "Keep Me",
		Overview:    "Original overview",
		PosterPath:  "/a.jpg",
		VoteAverage: 7.5,
		VoteCount:   100,
	}, []float32{0.5, -0.5, 0.5, 0.5})
	if err != nil {
		t.Fatal(err)
	}
	r2, err := format.NewUpsertRecord(format.CatalogItem{
		ID:         "tmdb:movie:2",
		Kind:       "movie",
		TMDBID:     2,
		Title:      "Delete Me",
		Overview:   "Will be deleted",
		PosterPath: "/b.jpg",
		VoteCount:  20,
	}, []float32{1, 0, 0, 0})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := format.AppendFrameToFile(catPath, idx, "base", "2026-12-27", []format.Record{r1, r2}); err != nil {
		t.Fatal(err)
	}

	// Delta frame: metadata-only update (vec=nil) for movie:1 + delete for movie:2.
	r1MetaOnly, err := format.NewUpsertRecord(format.CatalogItem{
		ID:          "tmdb:movie:1",
		Kind:        "movie",
		TMDBID:      1,
		Title:       "Keep Me",
		Overview:    "Original overview",
		PosterPath:  "/a.jpg",
		VoteAverage: 8.2,
		VoteCount:   250,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	r2Del, err := format.NewDeleteRecord("tmdb:movie:2")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := format.AppendFrameToFile(catPath, idx, "delta", "2026-12-28", []format.Record{r1MetaOnly, r2Del}); err != nil {
		t.Fatal(err)
	}

	newIdx, count, err := compactCatalogFile(catPath, idx, "2027-Q1", "2026-12-28")
	if err != nil {
		t.Fatalf("compactCatalogFile: %v", err)
	}
	if count != 1 {
		t.Fatalf("expected 1 live item, got %d", count)
	}
	if len(newIdx.Frames) != 1 || newIdx.Frames[0].Kind != "base" {
		t.Fatalf("expected 1 base frame, got %+v", newIdx.Frames)
	}
	if newIdx.Bootstrap == nil || !newIdx.Bootstrap.Complete {
		t.Fatalf("expected BootstrapState preserved, got %+v", newIdx.Bootstrap)
	}
	if err := format.VerifyFile(catPath, newIdx); err != nil {
		t.Fatalf("VerifyFile after compact: %v", err)
	}

	f, err := os.Open(catPath)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var got []format.Record
	if _, err := format.ReadStream(f, func(rec format.Record) error {
		got = append(got, rec)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Fatalf("expected 1 record in compacted file, got %d", len(got))
	}
	it, err := got[0].DecodeItem()
	if err != nil {
		t.Fatal(err)
	}
	if it.ID != "tmdb:movie:1" || it.VoteCount != 250 || it.VoteAverage != 8.2 {
		t.Fatalf("unexpected compacted item: %+v", it)
	}
	if len(got[0].Vector) != 4 || got[0].Vector[0] != 0.5 || got[0].Vector[1] != -0.5 {
		t.Fatalf("expected original vector preserved across metadata-only update, got %v", got[0].Vector)
	}
}
