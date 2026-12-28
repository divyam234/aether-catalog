package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/divyam234/aether-catalog/internal/embed"
	"github.com/divyam234/aether-catalog/internal/format"
	"github.com/divyam234/aether-catalog/internal/tmdb"
)

func main() {
	log.SetFlags(log.LstdFlags | log.Lmsgprefix)
	log.SetPrefix("[aether-catalog] ")

	if len(os.Args) < 2 {
		fmt.Fprintf(os.Stderr, "usage: aether-catalog <sync|verify> [flags]\n")
		os.Exit(2)
	}

	switch os.Args[1] {
	case "sync":
		if err := runSync(os.Args[2:]); err != nil {
			log.Fatalf("sync failed: %v", err)
		}
	case "verify":
		if err := runVerify(os.Args[2:]); err != nil {
			log.Fatalf("verify failed: %v", err)
		}
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q (want sync or verify)\n", os.Args[1])
		os.Exit(2)
	}
}

func runVerify(args []string) error {
	fs := flag.NewFlagSet("verify", flag.ExitOnError)
	outDir := fs.String("out", "./out", "directory containing aether-catalog.zst and index.json")
	_ = fs.Parse(args)

	idxPath := filepath.Join(*outDir, "index.json")
	idxBytes, err := os.ReadFile(idxPath)
	if err != nil {
		return fmt.Errorf("read index.json: %w", err)
	}
	var idx format.Index
	if err := json.Unmarshal(idxBytes, &idx); err != nil {
		return fmt.Errorf("decode index.json: %w", err)
	}
	catPath := filepath.Join(*outDir, idx.Asset)
	if err := format.VerifyFile(catPath, &idx); err != nil {
		return err
	}
	log.Printf("verified %s: epoch=%s frames=%d total_bytes=%d", catPath, idx.Epoch, len(idx.Frames), idx.TotalBytes)
	return nil
}

func runSync(args []string) error {
	fs := flag.NewFlagSet("sync", flag.ExitOnError)
	outDir := fs.String("out", "./out", "output directory for aether-catalog.zst, index.json, shelves.json")
	mode := fs.String("mode", "auto", "sync mode: auto | bootstrap | delta | compact")
	maxMovies := fs.Int("max-movies", 100000, "max top-popularity movies for bootstrap (99.9% watchable tier)")
	maxTV := fs.Int("max-tv", 30000, "max top-popularity TV series for bootstrap (99.9% watchable tier)")
	chunkMovies := fs.Int("chunk-movies", 10000, "movies scanned per chunked bootstrap run (0 = all remaining)")
	chunkTV := fs.Int("chunk-tv", 3000, "TV shows scanned per chunked bootstrap run (0 = all remaining)")
	minVotes := fs.Int("min-votes", 5, "minimum TMDB vote_count to include in catalog (trending always included)")
	requireOverviewPoster := fs.Bool("require-overview-poster", true, "require non-empty overview and poster URL (trending always included)")
	changePages := fs.Int("change-pages", 15, "max /changes pages per media kind in delta mode")
	workers := fs.Int("workers", 20, "concurrent TMDB fetch workers")
	embedBatch := fs.Int("embed-batch", 32, "batch size for /v1/embeddings")
	tmdbKey := fs.String("tmdb-key", os.Getenv("TMDB_API_KEY"), "TMDB API key or v4 Bearer token")
	embedURL := fs.String("embed-url", envOr("EMBEDDING_ENDPOINT_URL", embed.DefaultEndpointURL), "OpenAI-compatible /v1/embeddings URL")
	embedModel := fs.String("embed-model", envOr("EMBEDDING_MODEL", embed.DefaultModel), "embedding model name")
	embedKey := fs.String("embed-key", os.Getenv("EMBEDDING_API_KEY"), "optional Bearer token for embedding endpoint")
	_ = fs.Parse(args)

	if err := os.MkdirAll(*outDir, 0o755); err != nil {
		return err
	}

	ctx := context.Background()
	now := time.Now().UTC()
	today := now.Format("2006-01-02")
	quarterEpoch := fmt.Sprintf("%d-Q%d", now.Year(), ((int(now.Month())-1)/3)+1)

	catPath := filepath.Join(*outDir, "aether-catalog.zst")
	idxPath := filepath.Join(*outDir, "index.json")
	shelvesPath := filepath.Join(*outDir, "shelves.json")

	// Load existing index.json if present.
	var idx *format.Index
	if b, err := os.ReadFile(idxPath); err == nil {
		var parsed format.Index
		if err := json.Unmarshal(b, &parsed); err == nil && len(parsed.Frames) > 0 {
			idx = &parsed
		}
	}

	effectiveMode := strings.ToLower(strings.TrimSpace(*mode))
	if effectiveMode == "auto" {
		if idx == nil {
			effectiveMode = "bootstrap"
		} else if idx.Bootstrap != nil && !idx.Bootstrap.Complete {
			effectiveMode = "bootstrap"
		} else {
			effectiveMode = "delta"
		}
	}

	// Zero-re-embed compaction: folds existing frames into a single clean base frame.
	if effectiveMode == "compact" {
		if idx == nil {
			return errors.New("compact requires an existing aether-catalog.zst and index.json")
		}
		newEpoch := quarterEpoch
		if idx.Epoch == newEpoch {
			newEpoch = fmt.Sprintf("%s-%s", quarterEpoch, today)
		}
		newIdx, count, err := compactCatalogFile(catPath, idx, newEpoch, today)
		if err != nil {
			return fmt.Errorf("compact catalog: %w", err)
		}
		if err := writeJSONAtomic(idxPath, newIdx); err != nil {
			return fmt.Errorf("write index.json: %w", err)
		}
		if strings.TrimSpace(*tmdbKey) != "" {
			tmdbClient := tmdb.NewClient(*tmdbKey)
			if shelves, _, _, err := tmdbClient.FetchShelves(ctx); err == nil {
				if err := writeJSONAtomic(shelvesPath, shelves); err != nil {
					return fmt.Errorf("write shelves.json: %w", err)
				}
			}
		}
		log.Printf("compacted %d live items into single base frame (epoch=%s, bytes=%d)", count, newIdx.Epoch, newIdx.TotalBytes)
		return nil
	}

	if strings.TrimSpace(*tmdbKey) == "" {
		return errors.New("TMDB_API_KEY is required")
	}

	resumingBootstrap := effectiveMode == "bootstrap" && idx != nil && idx.Bootstrap != nil && !idx.Bootstrap.Complete

	// Build docHash map from existing aether-catalog.zst in delta or resumed bootstrap mode
	// so we skip already-indexed IDs or emit vec_dims=0 metadata-only updates when text is unchanged.
	existingHashes := make(map[string]string)
	if (effectiveMode == "delta" || resumingBootstrap) && idx != nil {
		if f, err := os.Open(catPath); err == nil {
			_, _ = format.ReadStream(f, func(rec format.Record) error {
				switch rec.Op {
				case format.OpUpsertItem:
					if it, err := rec.DecodeItem(); err == nil {
						doc := embed.BuildMediaDocument(it)
						existingHashes[it.ID] = embed.DocumentHash(doc)
					}
				case format.OpDeleteItem:
					if d, err := rec.DecodeDelete(); err == nil {
						delete(existingHashes, d.ID)
					}
				}
				return nil
			})
			f.Close()
		}
		log.Printf("loaded %d existing catalog hashes", len(existingHashes))
	}

	tmdbClient := tmdb.NewClient(*tmdbKey)
	embedClient := embed.NewClient(*embedURL, *embedModel, *embedKey)

	// Always fetch fresh trending & upcoming shelves.
	shelves, trendMovieIDs, trendTVIDs, err := tmdbClient.FetchShelves(ctx)
	if err != nil {
		return fmt.Errorf("fetch shelves: %w", err)
	}
	alwaysInclude := make(map[string]bool)
	for _, id := range trendMovieIDs {
		alwaysInclude[fmt.Sprintf("tmdb:movie:%d", id)] = true
	}
	for _, id := range trendTVIDs {
		alwaysInclude[fmt.Sprintf("tmdb:series:%d", id)] = true
	}

	type fetchJob struct {
		kind string
		id   int
	}
	var jobs []fetchJob
	seenJob := make(map[fetchJob]bool)
	addJob := func(kind string, id int) {
		j := fetchJob{kind: kind, id: id}
		if id > 0 && !seenJob[j] {
			seenJob[j] = true
			jobs = append(jobs, j)
		}
	}

	// Always include trending/upcoming items so shelves never have dangling IDs.
	for _, id := range trendMovieIDs {
		addJob("movie", id)
	}
	for _, id := range trendTVIDs {
		addJob("series", id)
	}

	switch effectiveMode {
	case "bootstrap":
		if !resumingBootstrap {
			// Fresh bootstrap: reset output file & index for a clean base frame.
			_ = os.Remove(catPath)
			idx = &format.Index{
				Version:    format.FormatVersion,
				Epoch:      quarterEpoch,
				Model:      embedClient.Model,
				Dimensions: 768,
				Asset:      "aether-catalog.zst",
				Bootstrap: &format.BootstrapState{
					MaxMovies: *maxMovies,
					MaxTV:     *maxTV,
				},
			}
		} else {
			if *maxMovies > idx.Bootstrap.MaxMovies {
				idx.Bootstrap.MaxMovies = *maxMovies
			}
			if *maxTV > idx.Bootstrap.MaxTV {
				idx.Bootstrap.MaxTV = *maxTV
			}
		}

		bs := idx.Bootstrap
		log.Printf("mode=bootstrap (resume=%v): downloading TMDB daily ID exports (movies=%d..%d, tv=%d..%d)",
			resumingBootstrap, bs.MovieCursor, bs.MaxMovies, bs.TVCursor, bs.MaxTV)

		mIDs, err := tmdbClient.DownloadDailyIDExport(ctx, "movie", now, bs.MaxMovies)
		if err != nil {
			return fmt.Errorf("movie ID export: %w", err)
		}
		tIDs, err := tmdbClient.DownloadDailyIDExport(ctx, "series", now, bs.MaxTV)
		if err != nil {
			return fmt.Errorf("tv ID export: %w", err)
		}

		mStart := clampInt(bs.MovieCursor, 0, len(mIDs))
		mEnd := len(mIDs)
		if *chunkMovies > 0 && mStart+*chunkMovies < mEnd {
			mEnd = mStart + *chunkMovies
		}
		for _, id := range mIDs[mStart:mEnd] {
			key := fmt.Sprintf("tmdb:movie:%d", id)
			if _, exists := existingHashes[key]; exists && !alwaysInclude[key] {
				continue
			}
			addJob("movie", id)
		}

		tStart := clampInt(bs.TVCursor, 0, len(tIDs))
		tEnd := len(tIDs)
		if *chunkTV > 0 && tStart+*chunkTV < tEnd {
			tEnd = tStart + *chunkTV
		}
		for _, id := range tIDs[tStart:tEnd] {
			key := fmt.Sprintf("tmdb:series:%d", id)
			if _, exists := existingHashes[key]; exists && !alwaysInclude[key] {
				continue
			}
			addJob("series", id)
		}

		bs.MovieCursor = mEnd
		bs.TVCursor = tEnd
		bs.Complete = (mEnd >= len(mIDs) && tEnd >= len(tIDs))
		log.Printf("bootstrap slice: movies [%d:%d]/%d, tv [%d:%d]/%d (complete=%v)",
			mStart, mEnd, len(mIDs), tStart, tEnd, len(tIDs), bs.Complete)

	case "delta":
		startDate := now.AddDate(0, 0, -2).Format("2006-01-02")
		if idx != nil && len(idx.Frames) > 0 && idx.Frames[len(idx.Frames)-1].Date != "" {
			startDate = idx.Frames[len(idx.Frames)-1].Date
		}
		log.Printf("mode=delta: fetching TMDB changes from %s to %s", startDate, today)
		mCh, err := tmdbClient.FetchChangedIDs(ctx, "movie", startDate, today, *changePages)
		if err != nil {
			return fmt.Errorf("movie changes: %w", err)
		}
		tCh, err := tmdbClient.FetchChangedIDs(ctx, "series", startDate, today, *changePages)
		if err != nil {
			return fmt.Errorf("tv changes: %w", err)
		}
		for _, id := range mCh {
			addJob("movie", id)
		}
		for _, id := range tCh {
			addJob("series", id)
		}
	default:
		return fmt.Errorf("unknown mode %q", effectiveMode)
	}

	log.Printf("fetching %d TMDB items with %d workers...", len(jobs), *workers)

	// Worker pool for TMDB metadata fetches.
	jobCh := make(chan fetchJob, len(jobs))
	for _, j := range jobs {
		jobCh <- j
	}
	close(jobCh)

	var (
		mu         sync.Mutex
		fetched    []format.CatalogItem
		deletedIDs []string
		wg         sync.WaitGroup
	)
	for w := 0; w < *workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobCh {
				item, err := tmdbClient.FetchItem(ctx, j.kind, j.id)
				if err != nil {
					if errors.Is(err, tmdb.ErrNotFound) {
						key := fmt.Sprintf("tmdb:%s:%d", j.kind, j.id)
						if _, existed := existingHashes[key]; existed {
							mu.Lock()
							deletedIDs = append(deletedIDs, key)
							mu.Unlock()
						}
					}
					continue
				}
				_, alreadyIndexed := existingHashes[item.ID]
				if !alwaysInclude[item.ID] && !alreadyIndexed {
					if int(item.Votes) < *minVotes {
						continue
					}
					if *requireOverviewPoster && (strings.TrimSpace(item.Overview) == "" || strings.TrimSpace(item.Poster) == "") {
						continue
					}
				}
				mu.Lock()
				fetched = append(fetched, item)
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	log.Printf("fetched %d qualifying items (%d tombstones)", len(fetched), len(deletedIDs))

	// Partition items into: needs embedding vs. metadata-only update (vec_dims=0).
	var toEmbed []format.CatalogItem
	var metaOnly []format.CatalogItem
	for _, it := range fetched {
		doc := embed.BuildMediaDocument(it)
		h := embed.DocumentHash(doc)
		if prevHash, ok := existingHashes[it.ID]; ok && prevHash == h {
			metaOnly = append(metaOnly, it)
		} else {
			toEmbed = append(toEmbed, it)
		}
	}
	log.Printf("embedding %d new/changed items (%d metadata-only updates)", len(toEmbed), len(metaOnly))

	records := make([]format.Record, 0, len(toEmbed)+len(metaOnly)+len(deletedIDs))

	// Embed in batches.
	bs := *embedBatch
	if bs <= 0 {
		bs = 32
	}
	for start := 0; start < len(toEmbed); start += bs {
		end := start + bs
		if end > len(toEmbed) {
			end = len(toEmbed)
		}
		chunk := toEmbed[start:end]
		inputs := make([]string, len(chunk))
		for i, it := range chunk {
			doc := embed.BuildMediaDocument(it)
			inputs[i] = embed.FormatDocumentForModel(embedClient.Model, it.Title, doc)
		}
		vecs, err := embedClient.EmbedBatch(ctx, inputs)
		if err != nil {
			return fmt.Errorf("embed batch [%d:%d]: %w", start, end, err)
		}
		for i, it := range chunk {
			if len(vecs[i]) > 0 {
				idx.Dimensions = len(vecs[i])
			}
			rec, err := format.NewUpsertRecord(it, vecs[i])
			if err != nil {
				return err
			}
			records = append(records, rec)
		}
		if (start/bs)%10 == 0 || end == len(toEmbed) {
			log.Printf("embedded %d/%d items", end, len(toEmbed))
		}
	}

	for _, it := range metaOnly {
		rec, err := format.NewUpsertRecord(it, nil)
		if err != nil {
			return err
		}
		records = append(records, rec)
	}
	for _, id := range deletedIDs {
		rec, err := format.NewDeleteRecord(id)
		if err != nil {
			return err
		}
		records = append(records, rec)
	}

	frameKind := "delta"
	if len(idx.Frames) == 0 {
		frameKind = "base"
	}
	if len(records) > 0 || frameKind == "base" {
		fm, err := format.AppendFrameToFile(catPath, idx, frameKind, today, records)
		if err != nil {
			return fmt.Errorf("append frame: %w", err)
		}
		log.Printf("appended %s frame #%d: offset=%d len=%d records=%d", fm.Kind, fm.ID, fm.Offset, fm.Len, fm.Records)
	}

	if err := writeJSONAtomic(idxPath, idx); err != nil {
		return fmt.Errorf("write index.json: %w", err)
	}
	if err := writeJSONAtomic(shelvesPath, shelves); err != nil {
		return fmt.Errorf("write shelves.json: %w", err)
	}
	log.Printf("wrote %s, %s, and %s", catPath, idxPath, shelvesPath)
	return nil
}

// compactCatalogFile folds all frames in catPath into a single clean base frame
// while reusing existing vectors (zero re-embedding) and dropping tombstoned items.
func compactCatalogFile(catPath string, prevIdx *format.Index, newEpoch, date string) (*format.Index, int, error) {
	f, err := os.Open(catPath)
	if err != nil {
		return nil, 0, fmt.Errorf("open catalog: %w", err)
	}
	type liveEntry struct {
		item format.CatalogItem
		vec  []float32
	}
	live := make(map[string]liveEntry)
	_, readErr := format.ReadStream(f, func(rec format.Record) error {
		switch rec.Op {
		case format.OpUpsertItem:
			it, err := rec.DecodeItem()
			if err != nil {
				return err
			}
			cur := live[it.ID]
			cur.item = it
			if len(rec.Vector) > 0 {
				vecCopy := make([]float32, len(rec.Vector))
				copy(vecCopy, rec.Vector)
				cur.vec = vecCopy
			}
			live[it.ID] = cur
		case format.OpDeleteItem:
			d, err := rec.DecodeDelete()
			if err != nil {
				return err
			}
			delete(live, d.ID)
		}
		return nil
	})
	f.Close()
	if readErr != nil {
		return nil, 0, fmt.Errorf("read stream: %w", readErr)
	}

	keys := make([]string, 0, len(live))
	for k := range live {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	records := make([]format.Record, 0, len(keys))
	for _, k := range keys {
		e := live[k]
		rec, err := format.NewUpsertRecord(e.item, e.vec)
		if err != nil {
			return nil, 0, err
		}
		records = append(records, rec)
	}

	newIdx := &format.Index{
		Version:    format.FormatVersion,
		Epoch:      newEpoch,
		Model:      prevIdx.Model,
		Dimensions: prevIdx.Dimensions,
		Asset:      prevIdx.Asset,
		Bootstrap:  prevIdx.Bootstrap,
	}
	if newIdx.Asset == "" {
		newIdx.Asset = "aether-catalog.zst"
	}

	tmpPath := catPath + ".compact.tmp"
	_ = os.Remove(tmpPath)
	if _, err := format.AppendFrameToFile(tmpPath, newIdx, "base", date, records); err != nil {
		_ = os.Remove(tmpPath)
		return nil, 0, fmt.Errorf("write compacted base frame: %w", err)
	}
	if err := os.Rename(tmpPath, catPath); err != nil {
		_ = os.Remove(tmpPath)
		return nil, 0, fmt.Errorf("replace catalog file: %w", err)
	}
	return newIdx, len(records), nil
}

func clampInt(v, lo, hi int) int {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

func writeJSONAtomic(path string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	b = append(b, '\n')
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}
