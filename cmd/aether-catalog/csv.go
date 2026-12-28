package main

import (
	"archive/zip"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/divyam234/aether-catalog/internal/embed"
	"github.com/divyam234/aether-catalog/internal/format"
)

type csvCandidate struct {
	item format.CatalogItem
	pop  float64
}

func runImportCSV(args []string) error {
	runStart := time.Now()
	fs := flag.NewFlagSet("import-csv", flag.ExitOnError)
	outDir := fs.String("out", "./out", "output directory for aether-catalog.zst and index.json")
	moviesPath := fs.String("movies", "", "path to TMDB movies CSV or ZIP (e.g. /tmp/asaniczka/movies.zip)")
	tvPath := fs.String("tv", "", "path to TMDB TV CSV or ZIP (e.g. /tmp/asaniczka/tv.zip)")
	minVotes := fs.Int("min-votes", 0, "minimum vote_count to include (0 = all with title+poster)")
	requireOverview := fs.Bool("require-overview", false, "require non-empty overview")
	minMoviePop := fs.Float64("min-movie-popularity", 0, "minimum popularity for movies (0 = all)")
	minTVPop := fs.Float64("min-tv-popularity", 0, "minimum popularity for TV shows (0 = all)")
	embedURL := fs.String("embed-url", envOr("EMBEDDING_ENDPOINT_URL", embed.DefaultEndpointURL), "OpenAI-compatible /v1/embeddings URL")
	embedModel := fs.String("embed-model", envOr("EMBEDDING_MODEL", embed.DefaultModel), "embedding model name")
	embedKey := fs.String("embed-key", os.Getenv("EMBEDDING_API_KEY"), "optional Bearer token for embedding endpoint")
	embedBatch := fs.Int("embed-batch", 64, "batch size for /v1/embeddings")
	embedWorkers := fs.Int("embed-workers", 2, "concurrent /v1/embeddings requests")
	flushEvery := fs.Int("flush-every", 5000, "append a Zstd frame and update index.json every N records")
	maxDuration := fs.Duration("max-duration", 0, "graceful time budget before flushing and exiting (0 = unlimited)")
	_ = fs.Parse(args)

	if strings.TrimSpace(*moviesPath) == "" && strings.TrimSpace(*tvPath) == "" {
		return errors.New("at least one of --movies or --tv is required")
	}
	if err := os.MkdirAll(*outDir, 0o755); err != nil {
		return err
	}
	if *embedBatch <= 0 {
		*embedBatch = 64
	}
	if *embedWorkers <= 0 {
		*embedWorkers = 1
	}
	if *flushEvery <= 0 {
		*flushEvery = 5000
	}

	sigCtx, stopSig := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSig()

	now := time.Now().UTC()
	today := now.Format("2006-01-02")
	quarterEpoch := fmt.Sprintf("%d-Q%d", now.Year(), ((int(now.Month())-1)/3)+1)

	catPath := filepath.Join(*outDir, "aether-catalog.zst")
	idxPath := filepath.Join(*outDir, "index.json")

	var idx *format.Index
	if b, err := os.ReadFile(idxPath); err == nil {
		var parsed format.Index
		if err := json.Unmarshal(b, &parsed); err == nil && len(parsed.Frames) > 0 {
			idx = &parsed
		}
	}
	if idx == nil {
		_ = os.Remove(catPath)
		idx = &format.Index{
			Version:    format.FormatVersion,
			Epoch:      quarterEpoch,
			Model:      *embedModel,
			Dimensions: 768,
			Asset:      "aether-catalog.zst",
			Bootstrap:  &format.BootstrapState{},
		}
	}

	existing := make(map[string]bool)
	if len(idx.Frames) > 0 {
		if f, err := os.Open(catPath); err == nil {
			_, _ = format.ReadStream(f, func(rec format.Record) error {
				switch rec.Op {
				case format.OpUpsertItem:
					if it, err := rec.DecodeItem(); err == nil {
						existing[it.ID] = true
					}
				case format.OpDeleteItem:
					if d, err := rec.DecodeDelete(); err == nil {
						delete(existing, d.ID)
					}
				}
				return nil
			})
			f.Close()
		}
		log.Printf("import-csv: loaded %d existing catalog IDs to skip", len(existing))
	}

	var candidates []csvCandidate
	if strings.TrimSpace(*moviesPath) != "" {
		loaded, err := loadCSVFile(*moviesPath, "movie", *minVotes, *requireOverview, *minMoviePop, existing)
		if err != nil {
			return fmt.Errorf("load movies csv: %w", err)
		}
		log.Printf("import-csv: queued %d new movies from %s", len(loaded), *moviesPath)
		candidates = append(candidates, loaded...)
	}
	if strings.TrimSpace(*tvPath) != "" {
		loaded, err := loadCSVFile(*tvPath, "series", *minVotes, *requireOverview, *minTVPop, existing)
		if err != nil {
			return fmt.Errorf("load tv csv: %w", err)
		}
		log.Printf("import-csv: queued %d new TV shows from %s", len(loaded), *tvPath)
		candidates = append(candidates, loaded...)
	}

	if len(candidates) == 0 {
		log.Printf("import-csv: nothing new to embed (0 candidates)")
		return nil
	}

	// Highest popularity first so the most useful titles and anime land in the earliest frames.
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].pop > candidates[j].pop
	})
	log.Printf("import-csv: embedding %d total items (batch=%d, workers=%d, flush=%d)",
		len(candidates), *embedBatch, *embedWorkers, *flushEvery)

	embedClient := embed.NewClient(*embedURL, *embedModel, *embedKey)
	if idx.Model == "" {
		idx.Model = embedClient.Model
	}

	type batchJob struct {
		items []format.CatalogItem
		docs  []string
	}
	type batchResult struct {
		recs []format.Record
		dims int
		err  error
	}

	jobCh := make(chan batchJob, *embedWorkers*2)
	resCh := make(chan batchResult, *embedWorkers*2)

	var wg sync.WaitGroup
	for w := 0; w < *embedWorkers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for bj := range jobCh {
				vecs, err := embedClient.EmbedBatch(context.Background(), bj.docs)
				if err != nil {
					resCh <- batchResult{err: fmt.Errorf("embed batch (%d items): %w", len(bj.items), err)}
					return
				}
				recs := make([]format.Record, 0, len(bj.items))
				dims := 0
				for i, it := range bj.items {
					if len(vecs[i]) > 0 {
						dims = len(vecs[i])
					}
					rec, err := format.NewUpsertRecord(it, vecs[i])
					if err != nil {
						resCh <- batchResult{err: err}
						return
					}
					recs = append(recs, rec)
				}
				resCh <- batchResult{recs: recs, dims: dims}
			}
		}()
	}

	stoppedEarly := false
	go func() {
		defer close(jobCh)
		for i := 0; i < len(candidates); i += *embedBatch {
			if sigCtx.Err() != nil {
				stoppedEarly = true
				return
			}
			if *maxDuration > 0 && time.Since(runStart) >= *maxDuration {
				stoppedEarly = true
				return
			}
			end := min(len(candidates), i+*embedBatch)
			items := make([]format.CatalogItem, 0, end-i)
			docs := make([]string, 0, end-i)
			for _, c := range candidates[i:end] {
				items = append(items, c.item)
				doc := embed.BuildMediaDocument(c.item)
				docs = append(docs, embed.FormatDocumentForModel(embedClient.Model, c.item.Title, doc))
			}
			select {
			case jobCh <- batchJob{items: items, docs: docs}:
			case <-sigCtx.Done():
				stoppedEarly = true
				return
			}
		}
	}()

	go func() {
		wg.Wait()
		close(resCh)
	}()

	var (
		buf        []format.Record
		totalDone  int
		firstErr   error
		frameCount int
	)

	flush := func(final bool) error {
		if len(buf) == 0 {
			return nil
		}
		frameKind := "delta"
		if len(idx.Frames) == 0 {
			frameKind = "base"
		}
		fm, err := format.AppendFrameToFile(catPath, idx, frameKind, today, buf)
		if err != nil {
			return fmt.Errorf("append frame: %w", err)
		}
		if idx.Bootstrap == nil {
			idx.Bootstrap = &format.BootstrapState{}
		}
		if final && !stoppedEarly && firstErr == nil {
			idx.Bootstrap.Complete = true
		}
		if err := writeJSONAtomic(idxPath, idx); err != nil {
			return fmt.Errorf("write index.json: %w", err)
		}
		frameCount++
		log.Printf("import-csv: flushed %s frame #%d (%d recs, total=%d/%d, elapsed=%s, rate=%.1f/s, bytes=%d)",
			fm.Kind, fm.ID, fm.Records, totalDone, len(candidates),
			time.Since(runStart).Round(time.Second),
			float64(totalDone)/max(1, time.Since(runStart).Seconds()),
			idx.TotalBytes)
		buf = buf[:0]
		return nil
	}

	for br := range resCh {
		if br.err != nil {
			if firstErr == nil {
				firstErr = br.err
			}
			log.Printf("import-csv: worker error: %v", br.err)
			break
		}
		if br.dims > 0 {
			idx.Dimensions = br.dims
		}
		buf = append(buf, br.recs...)
		totalDone += len(br.recs)
		if len(buf) >= *flushEvery {
			if err := flush(false); err != nil {
				return err
			}
		}
	}

	if err := flush(true); err != nil {
		return err
	}
	if firstErr != nil {
		return firstErr
	}
	log.Printf("import-csv: done! embedded %d/%d items in %d frames (%s, complete=%v)",
		totalDone, len(candidates), frameCount, time.Since(runStart).Round(time.Second), !stoppedEarly)
	return nil
}

func loadCSVFile(path, kind string, minVotes int, requireOverview bool, minPop float64, skip map[string]bool) ([]csvCandidate, error) {
	var rc io.ReadCloser
	if strings.HasSuffix(strings.ToLower(path), ".zip") {
		zr, err := zip.OpenReader(path)
		if err != nil {
			return nil, err
		}
		defer zr.Close()
		var target *zip.File
		for _, f := range zr.File {
			if strings.HasSuffix(strings.ToLower(f.Name), ".csv") {
				target = f
				break
			}
		}
		if target == nil {
			return nil, fmt.Errorf("no .csv file found inside %s", path)
		}
		rc, err = target.Open()
		if err != nil {
			return nil, err
		}
		defer rc.Close()
	} else {
		f, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		defer f.Close()
		rc = f
	}

	r := csv.NewReader(rc)
	r.LazyQuotes = true
	r.FieldsPerRecord = -1

	header, err := r.Read()
	if err != nil {
		return nil, err
	}
	col := make(map[string]int, len(header))
	for i, h := range header {
		col[strings.TrimSpace(h)] = i
	}
	get := func(row []string, name string) string {
		if idx, ok := col[name]; ok && idx < len(row) {
			return strings.TrimSpace(row[idx])
		}
		return ""
	}

	titleCol := "title"
	origCol := "original_title"
	dateCol := "release_date"
	if kind == "series" {
		titleCol = "name"
		origCol = "original_name"
		dateCol = "first_air_date"
	}

	var out []csvCandidate
	for {
		row, err := r.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			continue
		}
		if strings.EqualFold(get(row, "adult"), "true") {
			continue
		}
		idStr := get(row, "id")
		tmdbID, err := strconv.Atoi(idStr)
		if err != nil || tmdbID <= 0 {
			continue
		}
		key := fmt.Sprintf("tmdb:%s:%d", kind, tmdbID)
		if skip[key] {
			continue
		}
		title := get(row, titleCol)
		posterPath := get(row, "poster_path")
		if title == "" || posterPath == "" {
			continue
		}
		overview := get(row, "overview")
		if requireOverview && overview == "" {
			continue
		}
		var votes int
		if v, err := strconv.ParseFloat(get(row, "vote_count"), 64); err == nil {
			votes = int(v)
		}
		if votes < minVotes {
			continue
		}
		var pop float64
		if p, err := strconv.ParseFloat(get(row, "popularity"), 64); err == nil {
			pop = p
		}
		if minPop > 0 && pop < minPop {
			continue
		}
		var rating float64
		if rt, err := strconv.ParseFloat(get(row, "vote_average"), 64); err == nil {
			rating = rt
		}
		var year int32
		if d := get(row, dateCol); len(d) >= 4 {
			if y, err := strconv.Atoi(d[:4]); err == nil && y > 1800 && y < 2100 {
				year = int32(y)
			}
		}
		poster := posterPath
		if !strings.HasPrefix(poster, "http") {
			poster = "https://image.tmdb.org/t/p/w500" + poster
		}
		backdrop := get(row, "backdrop_path")
		if backdrop != "" && !strings.HasPrefix(backdrop, "http") {
			backdrop = "https://image.tmdb.org/t/p/w1280" + backdrop
		}
		ext := map[string]string{"tmdb": strconv.Itoa(tmdbID)}
		if imdb := get(row, "imdb_id"); imdb != "" {
			ext["imdb"] = imdb
		}
		var directors []string
		if kind == "series" {
			directors = splitCSVList(get(row, "created_by"))
		}

		item := format.CatalogItem{
			ID:            key,
			Kind:          kind,
			Title:         title,
			OriginalTitle: get(row, origCol),
			Overview:      overview,
			Tagline:       get(row, "tagline"),
			Year:          year,
			Genres:        splitCSVList(get(row, "genres")),
			Studios:       splitCSVList(get(row, "production_companies")),
			Directors:     directors,
			Poster:        poster,
			Backdrop:      backdrop,
			ExternalIDs:   ext,
			Rating:        rating,
			Votes:         int32(votes),
		}
		out = append(out, csvCandidate{item: item, pop: pop})
	}
	return out, nil
}

func splitCSVList(s string) []string {
	if s == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	var out []string
	for _, p := range parts {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, t)
		}
	}
	if len(out) > 8 {
		out = out[:8]
	}
	return out
}
