package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/divyam234/aether-catalog/internal/embed"
	"github.com/divyam234/aether-catalog/internal/format"
	"github.com/divyam234/aether-catalog/internal/tmdb"
)

const (
	waveMovies      = 1000
	waveTV          = 400
	flushEveryWaves = 5
)

type fetchJob struct {
	kind string
	id   int
}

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
	runStart := time.Now()

	fs := flag.NewFlagSet("sync", flag.ExitOnError)
	outDir := fs.String("out", "./out", "output directory for aether-catalog.zst, index.json, shelves.json")
	mode := fs.String("mode", "auto", "sync mode: auto | bootstrap | delta | compact")
	maxDuration := fs.Duration("max-duration", 165*time.Minute, "graceful time budget before flushing progress and exiting (0 = unlimited)")
	minVotes := fs.Int("min-votes", 5, "minimum TMDB vote_count to include in catalog (trending always included)")
	minMoviePop := fs.Float64("min-movie-popularity", 1.2, "minimum TMDB export popularity for movies (skips ~90% dead tail; 0 = all)")
	minTVPop := fs.Float64("min-tv-popularity", 3.0, "minimum TMDB export popularity for TV shows (skips dead tail; 0 = all)")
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

	// Graceful Ctrl+C / SIGTERM handling so partial bootstrap progress is flushed cleanly.
	sigCtx, stopSig := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSig()
	baseCtx := context.Background()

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
			if shelves, _, _, err := tmdbClient.FetchShelves(baseCtx); err == nil {
				if err := writeJSONMinifiedAtomic(shelvesPath, shelves); err != nil {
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

	// Build docHash map from existing aether-catalog.zst so we skip already-indexed IDs
	// or emit vec_dims=0 metadata-only updates when semantic text is unchanged.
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
	log.Printf("starting sync (mode=%s, workers=%d, embed_batch=%d): fetching live TMDB shelves...", effectiveMode, *workers, *embedBatch)
	shelves, trendMovieIDs, trendTVIDs, err := tmdbClient.FetchShelves(baseCtx)
	if err != nil {
		return fmt.Errorf("fetch shelves: %w", err)
	}
	log.Printf("shelves ready in %s: %d shelves, %d priority movies, %d priority tv, %d calendar slots",
		time.Since(runStart).Round(time.Second), len(shelves.Shelves), len(trendMovieIDs), len(trendTVIDs), len(shelves.Calendar))
	alwaysInclude := make(map[string]bool)
	for _, id := range trendMovieIDs {
		alwaysInclude[fmt.Sprintf("tmdb:movie:%d", id)] = true
	}
	for _, id := range trendTVIDs {
		alwaysInclude[fmt.Sprintf("tmdb:series:%d", id)] = true
	}

	var allRecords []format.Record
	totalFlushedRecords := 0
	flushFrame := func(forceBase bool) error {
		frameKind := "delta"
		if len(idx.Frames) == 0 {
			frameKind = "base"
		}
		if len(allRecords) == 0 && !(forceBase && frameKind == "base") {
			return nil
		}
		fm, err := format.AppendFrameToFile(catPath, idx, frameKind, today, allRecords)
		if err != nil {
			return fmt.Errorf("append frame: %w", err)
		}
		totalFlushedRecords += fm.Records
		allRecords = nil
		if err := writeJSONAtomic(idxPath, idx); err != nil {
			return fmt.Errorf("write index.json: %w", err)
		}
		log.Printf("flushed %s frame #%d: offset=%d len=%d records=%d (run_total=%d)", fm.Kind, fm.ID, fm.Offset, fm.Len, fm.Records, totalFlushedRecords)
		return nil
	}
	processBatch := func(jobs []fetchJob) error {
		if len(jobs) == 0 {
			return nil
		}
		recs, dims, updatedHashes, deletedIDs, err := fetchAndEmbedPipeline(
			baseCtx, tmdbClient, embedClient, jobs,
			*workers, *embedBatch, *minVotes, *requireOverviewPoster,
			alwaysInclude, existingHashes,
		)
		if err != nil {
			return err
		}
		if dims > 0 {
			idx.Dimensions = dims
		}
		for id, h := range updatedHashes {
			existingHashes[id] = h
		}
		for _, id := range deletedIDs {
			delete(existingHashes, id)
		}
		allRecords = append(allRecords, recs...)
		return nil
	}

	switch effectiveMode {
	case "bootstrap":
		if !resumingBootstrap {
			_ = os.Remove(catPath)
			idx = &format.Index{
				Version:    format.FormatVersion,
				Epoch:      quarterEpoch,
				Model:      embedClient.Model,
				Dimensions: 768,
				Asset:      "aether-catalog.zst",
				Bootstrap:  &format.BootstrapState{},
			}
		}

		// Always ensure current trending/upcoming items are included first.
		var trendJobs []fetchJob
		seenTrend := make(map[fetchJob]bool)
		for _, id := range trendMovieIDs {
			j := fetchJob{kind: "movie", id: id}
			if id > 0 && !seenTrend[j] {
				seenTrend[j] = true
				trendJobs = append(trendJobs, j)
			}
		}
		for _, id := range trendTVIDs {
			j := fetchJob{kind: "series", id: id}
			if id > 0 && !seenTrend[j] {
				seenTrend[j] = true
				trendJobs = append(trendJobs, j)
			}
		}
		if err := processBatch(trendJobs); err != nil {
			return fmt.Errorf("process trending batch: %w", err)
		}

		log.Printf("mode=bootstrap (resume=%v, maxDuration=%s, minMoviePop=%.2f, minTVPop=%.2f): downloading TMDB daily ID exports...",
			resumingBootstrap, *maxDuration, *minMoviePop, *minTVPop)
		mIDs, err := tmdbClient.DownloadDailyIDExport(baseCtx, "movie", now, *minMoviePop, 0)
		if err != nil {
			return fmt.Errorf("movie ID export: %w", err)
		}
		tIDs, err := tmdbClient.DownloadDailyIDExport(baseCtx, "series", now, *minTVPop, 0)
		if err != nil {
			return fmt.Errorf("tv ID export: %w", err)
		}

		bs := idx.Bootstrap
		bs.TotalMovies = len(mIDs)
		bs.TotalTV = len(tIDs)
		bs.MovieCursor = clampInt(bs.MovieCursor, 0, len(mIDs))
		bs.TVCursor = clampInt(bs.TVCursor, 0, len(tIDs))
		log.Printf("filtered export loaded: movies=%d (cursor=%d), tv=%d (cursor=%d)",
			len(mIDs), bs.MovieCursor, len(tIDs), bs.TVCursor)

		waveNum := 0
		for bs.MovieCursor < len(mIDs) || bs.TVCursor < len(tIDs) {
			if sigCtx.Err() != nil {
				log.Printf("received stop signal after %s; flushing %d records cleanly...",
					time.Since(runStart).Round(time.Second), len(allRecords))
				break
			}
			if *maxDuration > 0 && time.Since(runStart) >= *maxDuration {
				log.Printf("reached time budget (%s elapsed >= %s); stopping gracefully to flush %d records",
					time.Since(runStart).Round(time.Second), *maxDuration, len(allRecords))
				break
			}

			waveNum++
			var waveJobs []fetchJob
			mEnd := min(len(mIDs), bs.MovieCursor+waveMovies)
			for _, id := range mIDs[bs.MovieCursor:mEnd] {
				key := fmt.Sprintf("tmdb:movie:%d", id)
				if _, exists := existingHashes[key]; exists {
					continue
				}
				waveJobs = append(waveJobs, fetchJob{kind: "movie", id: id})
			}
			tEnd := min(len(tIDs), bs.TVCursor+waveTV)
			for _, id := range tIDs[bs.TVCursor:tEnd] {
				key := fmt.Sprintf("tmdb:series:%d", id)
				if _, exists := existingHashes[key]; exists {
					continue
				}
				waveJobs = append(waveJobs, fetchJob{kind: "series", id: id})
			}

			if err := processBatch(waveJobs); err != nil {
				log.Printf("warning: wave #%d stopped on error (%v); flushing %d records collected so far", waveNum, err, len(allRecords))
				break
			}

			bs.MovieCursor = mEnd
			bs.TVCursor = tEnd
			log.Printf("wave #%d elapsed=%s: movies %d/%d, tv %d/%d, buffered=%d, total=%d",
				waveNum, time.Since(runStart).Round(time.Second),
				bs.MovieCursor, len(mIDs), bs.TVCursor, len(tIDs), len(allRecords), totalFlushedRecords+len(allRecords))
			if waveNum%flushEveryWaves == 0 && len(allRecords) > 0 {
				if err := flushFrame(false); err != nil {
					return err
				}
			}
		}

		bs.Complete = (bs.MovieCursor >= len(mIDs) && bs.TVCursor >= len(tIDs))
		log.Printf("bootstrap progress: movies %d/%d, tv %d/%d (complete=%v, total_records_this_run=%d)",
			bs.MovieCursor, len(mIDs), bs.TVCursor, len(tIDs), bs.Complete, totalFlushedRecords+len(allRecords))

	case "delta":
		earliest := now.AddDate(0, 0, -13).Format("2006-01-02")
		startDate := now.AddDate(0, 0, -2).Format("2006-01-02")
		if idx != nil && len(idx.Frames) > 0 && idx.Frames[len(idx.Frames)-1].Date != "" {
			candidate := idx.Frames[len(idx.Frames)-1].Date
			if candidate > earliest {
				startDate = candidate
			} else {
				startDate = earliest
			}
		}
		log.Printf("mode=delta: fetching TMDB changes from %s to %s", startDate, today)
		mCh, err := tmdbClient.FetchChangedIDs(baseCtx, "movie", startDate, today, *changePages)
		if err != nil {
			return fmt.Errorf("movie changes: %w", err)
		}
		tCh, err := tmdbClient.FetchChangedIDs(baseCtx, "series", startDate, today, *changePages)
		if err != nil {
			return fmt.Errorf("tv changes: %w", err)
		}
		var jobs []fetchJob
		seen := make(map[fetchJob]bool)
		add := func(kind string, id int) {
			j := fetchJob{kind: kind, id: id}
			if id > 0 && !seen[j] {
				seen[j] = true
				jobs = append(jobs, j)
			}
		}
		for _, id := range trendMovieIDs {
			add("movie", id)
		}
		for _, id := range trendTVIDs {
			add("series", id)
		}
		for _, id := range mCh {
			add("movie", id)
		}
		for _, id := range tCh {
			add("series", id)
		}
		if err := processBatch(jobs); err != nil {
			return fmt.Errorf("process delta batch: %w", err)
		}
	default:
		return fmt.Errorf("unknown mode %q", effectiveMode)
	}

	if err := flushFrame(true); err != nil {
		return err
	}

	if err := writeJSONAtomic(idxPath, idx); err != nil {
		return fmt.Errorf("write index.json: %w", err)
	}
	if err := writeJSONMinifiedAtomic(shelvesPath, shelves); err != nil {
		return fmt.Errorf("write shelves.json: %w", err)
	}
	log.Printf("wrote %s, %s, and %s in %s", catPath, idxPath, shelvesPath, time.Since(runStart).Round(time.Second))
	return nil
}

// fetchAndEmbedPipeline overlaps TMDB metadata fetching with batched /v1/embeddings calls
// so CPU/GPU embedding runs concurrently with HTTP requests.
func fetchAndEmbedPipeline(
	ctx context.Context,
	tmdbClient *tmdb.Client,
	embedClient *embed.Client,
	jobs []fetchJob,
	workers int,
	embedBatch int,
	minVotes int,
	requireOverviewPoster bool,
	alwaysInclude map[string]bool,
	existingHashes map[string]string,
) ([]format.Record, int, map[string]string, []string, error) {
	if workers <= 0 {
		workers = 1
	}
	if embedBatch <= 0 {
		embedBatch = 32
	}

	jobCh := make(chan fetchJob, len(jobs))
	for _, j := range jobs {
		jobCh <- j
	}
	close(jobCh)

	itemCh := make(chan format.CatalogItem, embedBatch*4)

	var (
		delMu      sync.Mutex
		deletedIDs []string
		fetchWG    sync.WaitGroup
	)
	for w := 0; w < workers; w++ {
		fetchWG.Add(1)
		go func() {
			defer fetchWG.Done()
			for j := range jobCh {
				item, err := tmdbClient.FetchItem(ctx, j.kind, j.id)
				if err != nil {
					if errors.Is(err, tmdb.ErrNotFound) {
						key := fmt.Sprintf("tmdb:%s:%d", j.kind, j.id)
						if _, existed := existingHashes[key]; existed {
							delMu.Lock()
							deletedIDs = append(deletedIDs, key)
							delMu.Unlock()
						}
					}
					continue
				}
				_, alreadyIndexed := existingHashes[item.ID]
				if !alwaysInclude[item.ID] && !alreadyIndexed {
					if int(item.VoteCount) < minVotes {
						continue
					}
					if requireOverviewPoster && (strings.TrimSpace(item.Overview) == "" || strings.TrimSpace(item.PosterPath) == "") {
						continue
					}
				}
				itemCh <- item
			}
		}()
	}

	go func() {
		fetchWG.Wait()
		close(itemCh)
	}()

	var (
		records       []format.Record
		pendingEmbed  []format.CatalogItem
		pendingDocs   []string
		updatedHashes = make(map[string]string)
		dims          int
		embedErr      error
	)

	flushEmbed := func() {
		if len(pendingEmbed) == 0 || embedErr != nil {
			pendingEmbed = pendingEmbed[:0]
			pendingDocs = pendingDocs[:0]
			return
		}
		vecs, err := embedClient.EmbedBatch(ctx, pendingDocs)
		if err != nil {
			embedErr = fmt.Errorf("embed batch (%d items): %w", len(pendingEmbed), err)
			pendingEmbed = pendingEmbed[:0]
			pendingDocs = pendingDocs[:0]
			return
		}
		for i, it := range pendingEmbed {
			if len(vecs[i]) > 0 {
				dims = len(vecs[i])
			}
			rec, err := format.NewUpsertRecord(it, vecs[i])
			if err != nil {
				embedErr = err
				break
			}
			records = append(records, rec)
		}
		pendingEmbed = pendingEmbed[:0]
		pendingDocs = pendingDocs[:0]
	}

	for it := range itemCh {
		if embedErr != nil {
			continue // drain channel so fetch workers exit cleanly
		}
		doc := embed.BuildMediaDocument(it)
		h := embed.DocumentHash(doc)
		updatedHashes[it.ID] = h
		if prevHash, ok := existingHashes[it.ID]; ok && prevHash == h {
			rec, err := format.NewUpsertRecord(it, nil)
			if err != nil {
				embedErr = err
				continue
			}
			records = append(records, rec)
			continue
		}
		pendingEmbed = append(pendingEmbed, it)
		pendingDocs = append(pendingDocs, embed.FormatDocumentForModel(embedClient.Model, it.Title, doc))
		if len(pendingEmbed) >= embedBatch {
			flushEmbed()
		}
	}
	flushEmbed()

	if embedErr != nil {
		return nil, dims, nil, nil, embedErr
	}

	for _, id := range deletedIDs {
		rec, err := format.NewDeleteRecord(id)
		if err != nil {
			return nil, dims, nil, nil, err
		}
		records = append(records, rec)
	}
	return records, dims, updatedHashes, deletedIDs, nil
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

func writeJSONMinifiedAtomic(path string, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
