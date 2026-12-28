package format

import (
	"encoding/json"
	"path/filepath"
	"testing"
)

func TestAppendAndVerifyFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "aether-catalog.zst")
	idx := &Index{
		Version:    FormatVersion,
		Epoch:      "2026-Q4",
		Model:      "embeddinggemma-300m",
		Dimensions: 768,
		Asset:      "aether-catalog.zst",
	}

	vec := make([]float32, 768)
	vec[0], vec[767] = 0.75, -0.25
	r1, err := NewUpsertRecord(CatalogItem{ID: "tmdb:movie:603", Kind: "movie", Raw: json.RawMessage(`{"id":603,"title":"The Matrix","release_date":"1999-03-31"}`)}, vec)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := AppendFrameToFile(path, idx, "base", "2026-12-01", []Record{r1}); err != nil {
		t.Fatalf("append base: %v", err)
	}
	r2, _ := NewUpsertRecord(CatalogItem{ID: "tmdb:movie:603", Kind: "movie", Raw: json.RawMessage(`{"id":603,"title":"The Matrix","vote_average":8.8}`)}, nil)
	r3, _ := NewDeleteRecord("tmdb:movie:999")
	if _, err := AppendFrameToFile(path, idx, "delta", "2026-12-28", []Record{r2, r3}); err != nil {
		t.Fatalf("append delta: %v", err)
	}
	if err := VerifyFile(path, idx); err != nil {
		t.Fatalf("VerifyFile failed: %v", err)
	}
}
