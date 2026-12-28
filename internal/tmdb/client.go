package tmdb

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/divyam234/aether-catalog/internal/format"
)

type Client struct {
	APIKey      string
	BaseURL     string
	ExportBase  string
	HTTPClient  *http.Client
	minInterval time.Duration
	rateMu      sync.Mutex
	nextAllowed time.Time
}

func NewClient(apiKey string) *Client {
	return &Client{
		APIKey:      strings.TrimSpace(apiKey),
		BaseURL:     "https://api.themoviedb.org/3",
		ExportBase:  "https://files.tmdb.org/p/exports",
		HTTPClient:  &http.Client{Timeout: 30 * time.Second},
		minInterval: time.Second / 35, // ~35 req/s, safely below TMDB's ~40 req/s ceiling
	}
}

func (c *Client) waitRateLimit(ctx context.Context) error {
	if c.minInterval <= 0 {
		return nil
	}
	c.rateMu.Lock()
	now := time.Now()
	if c.nextAllowed.Before(now) {
		c.nextAllowed = now
	}
	wait := c.nextAllowed.Sub(now)
	c.nextAllowed = c.nextAllowed.Add(c.minInterval)
	c.rateMu.Unlock()

	if wait <= 0 {
		return nil
	}
	t := time.NewTimer(wait)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func (c *Client) backoffAll(d time.Duration) {
	c.rateMu.Lock()
	until := time.Now().Add(d)
	if until.After(c.nextAllowed) {
		c.nextAllowed = until
	}
	c.rateMu.Unlock()
}

func (c *Client) applyAuth(req *http.Request) {
	if len(c.APIKey) > 60 || strings.HasPrefix(c.APIKey, "eyJ") {
		req.Header.Set("Authorization", "Bearer "+c.APIKey)
		return
	}
	q := req.URL.Query()
	q.Set("api_key", c.APIKey)
	req.URL.RawQuery = q.Encode()
}

func (c *Client) doRawJSON(ctx context.Context, path string, query url.Values) ([]byte, error) {
	if c.APIKey == "" {
		return nil, fmt.Errorf("TMDB_API_KEY is required")
	}
	u := c.BaseURL + path
	if len(query) > 0 {
		u += "?" + query.Encode()
	}

	var lastErr error
	for attempt := 0; attempt < 4; attempt++ {
		if err := c.waitRateLimit(ctx); err != nil {
			return nil, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		if err != nil {
			return nil, err
		}
		c.applyAuth(req)
		req.Header.Set("Accept", "application/json")

		resp, err := c.HTTPClient.Do(req)
		if err != nil {
			lastErr = err
			time.Sleep(time.Duration(attempt+1) * 500 * time.Millisecond)
			continue
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		if resp.StatusCode == http.StatusTooManyRequests {
			wait := 2 * time.Second
			if ra := resp.Header.Get("Retry-After"); ra != "" {
				if secs, err := strconv.Atoi(ra); err == nil && secs > 0 {
					wait = time.Duration(secs) * time.Second
				}
			}
			c.backoffAll(wait)
			time.Sleep(wait)
			lastErr = fmt.Errorf("tmdb 429 rate limited on %s", path)
			continue
		}
		if resp.StatusCode >= 500 {
			lastErr = fmt.Errorf("tmdb %d on %s", resp.StatusCode, path)
			time.Sleep(time.Duration(attempt+1) * time.Second)
			continue
		}
		if resp.StatusCode == http.StatusNotFound {
			return nil, ErrNotFound
		}
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("tmdb status %d on %s: %s", resp.StatusCode, path, string(body))
		}
		return body, nil
	}
	return nil, lastErr
}

func (c *Client) doJSON(ctx context.Context, path string, query url.Values, out any) error {
	body, err := c.doRawJSON(ctx, path, query)
	if err != nil {
		return err
	}
	return json.Unmarshal(body, out)
}

func compactRawJSON(body []byte) json.RawMessage {
	if len(body) == 0 {
		return nil
	}
	var buf bytes.Buffer
	if err := json.Compact(&buf, body); err != nil {
		return append(json.RawMessage(nil), body...)
	}
	return json.RawMessage(buf.Bytes())
}

var ErrNotFound = fmt.Errorf("tmdb item not found")

type exportEntry struct {
	ID         int     `json:"id"`
	Adult      bool    `json:"adult"`
	Popularity float64 `json:"popularity"`
}

// DownloadDailyIDExport downloads TMDB's official daily ID export for "movie" or "series",
// filters out adult entries and entries below minPopularity, sorts by popularity DESC,
// and returns up to limit IDs (0 = all matching).
func (c *Client) DownloadDailyIDExport(ctx context.Context, kind string, refDate time.Time, minPopularity float64, limit int) ([]int, error) {
	prefix := "movie_ids"
	if kind == "series" {
		prefix = "tv_series_ids"
	}

	var resp *http.Response
	var lastErr error
	for back := 0; back < 4; back++ {
		d := refDate.UTC().AddDate(0, 0, -back)
		fileName := fmt.Sprintf("%s_%02d_%02d_%04d.json.gz", prefix, d.Month(), d.Day(), d.Year())
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.ExportBase+"/"+fileName, nil)
		if err != nil {
			return nil, err
		}
		r, err := c.HTTPClient.Do(req)
		if err != nil {
			lastErr = err
			continue
		}
		if r.StatusCode == http.StatusOK {
			resp = r
			break
		}
		r.Body.Close()
		lastErr = fmt.Errorf("export %s returned %d", fileName, r.StatusCode)
	}
	if resp == nil {
		return nil, lastErr
	}
	defer resp.Body.Close()

	gz, err := gzip.NewReader(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("gzip reader: %w", err)
	}
	defer gz.Close()

	var entries []exportEntry
	sc := bufio.NewScanner(gz)
	sc.Buffer(make([]byte, 64*1024), 2*1024*1024)
	for sc.Scan() {
		var e exportEntry
		if err := json.Unmarshal(sc.Bytes(), &e); err != nil {
			continue
		}
		if e.Adult || e.ID <= 0 || (minPopularity > 0 && e.Popularity < minPopularity) {
			continue
		}
		entries = append(entries, e)
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}

	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Popularity > entries[j].Popularity
	})
	if limit > 0 && len(entries) > limit {
		entries = entries[:limit]
	}
	ids := make([]int, len(entries))
	for i, e := range entries {
		ids[i] = e.ID
	}
	return ids, nil
}

// FetchChangedIDs returns TMDB IDs changed between startDate and endDate (YYYY-MM-DD).
func (c *Client) FetchChangedIDs(ctx context.Context, kind, startDate, endDate string, maxPages int) ([]int, error) {
	path := "/movie/changes"
	if kind == "series" {
		path = "/tv/changes"
	}
	if maxPages <= 0 {
		maxPages = 10
	}
	seen := make(map[int]bool)
	var out []int
	for page := 1; page <= maxPages; page++ {
		q := url.Values{
			"start_date": {startDate},
			"end_date":   {endDate},
			"page":       {strconv.Itoa(page)},
		}
		var res struct {
			Results []struct {
				ID    int   `json:"id"`
				Adult *bool `json:"adult"`
			} `json:"results"`
			TotalPages int `json:"total_pages"`
		}
		if err := c.doJSON(ctx, path, q, &res); err != nil {
			return out, err
		}
		for _, item := range res.Results {
			if item.ID <= 0 || (item.Adult != nil && *item.Adult) {
				continue
			}
			if !seen[item.ID] {
				seen[item.ID] = true
				out = append(out, item.ID)
			}
		}
		if page >= res.TotalPages || len(res.Results) == 0 {
			break
		}
	}
	return out, nil
}

// FetchItem fetches enriched movie/TV metadata + credits + external IDs.
func (c *Client) FetchItem(ctx context.Context, kind string, tmdbID int) (format.CatalogItem, error) {
	if kind == "series" {
		return c.fetchTV(ctx, tmdbID)
	}
	return c.fetchMovie(ctx, tmdbID)
}

func (c *Client) fetchMovie(ctx context.Context, id int) (format.CatalogItem, error) {
	var d struct {
		ID            int     `json:"id"`
		Title         string  `json:"title"`
		OriginalTitle string  `json:"original_title"`
		Overview      string  `json:"overview"`
		Tagline       string  `json:"tagline"`
		ReleaseDate   string  `json:"release_date"`
		PosterPath    string  `json:"poster_path"`
		BackdropPath  string  `json:"backdrop_path"`
		VoteAverage   float64 `json:"vote_average"`
		VoteCount     int32   `json:"vote_count"`
		Adult         bool    `json:"adult"`
		Genres        []struct {
			Name string `json:"name"`
		} `json:"genres"`
		ProductionCompanies []struct {
			Name string `json:"name"`
		} `json:"production_companies"`
		ExternalIDs struct {
			IMDBID string `json:"imdb_id"`
		} `json:"external_ids"`
		Credits struct {
			Cast []struct {
				Name string `json:"name"`
			} `json:"cast"`
			Crew []struct {
				Name string `json:"name"`
				Job  string `json:"job"`
			} `json:"crew"`
		} `json:"credits"`
		ReleaseDates struct {
			Results []struct {
				ISO31661     string `json:"iso_3166_1"`
				ReleaseDates []struct {
					Certification string `json:"certification"`
				} `json:"release_dates"`
			} `json:"results"`
		} `json:"release_dates"`
	}
	q := url.Values{"append_to_response": {"credits,external_ids,keywords,videos,release_dates,images"}}
	rawBody, err := c.doRawJSON(ctx, fmt.Sprintf("/movie/%d", id), q)
	if err != nil {
		return format.CatalogItem{}, err
	}
	if err := json.Unmarshal(rawBody, &d); err != nil {
		return format.CatalogItem{}, err
	}
	if d.Adult || strings.TrimSpace(d.Title) == "" {
		return format.CatalogItem{}, ErrNotFound
	}
	var directors []string
	for _, cr := range d.Credits.Crew {
		if cr.Job == "Director" && cr.Name != "" {
			directors = append(directors, cr.Name)
			if len(directors) >= 3 {
				break
			}
		}
	}
	var cast []string
	for _, ca := range d.Credits.Cast {
		if ca.Name != "" {
			cast = append(cast, ca.Name)
			if len(cast) >= 6 {
				break
			}
		}
	}
	genres := make([]string, 0, len(d.Genres))
	for _, g := range d.Genres {
		if g.Name != "" {
			genres = append(genres, g.Name)
		}
	}
	studios := make([]string, 0, 3)
	for _, s := range d.ProductionCompanies {
		if s.Name != "" {
			studios = append(studios, s.Name)
			if len(studios) >= 3 {
				break
			}
		}
	}
	ext := map[string]string{"tmdb": strconv.Itoa(d.ID)}
	if d.ExternalIDs.IMDBID != "" {
		ext["imdb"] = d.ExternalIDs.IMDBID
	}
	return format.CatalogItem{
		ID:            fmt.Sprintf("tmdb:movie:%d", d.ID),
		Kind:          "movie",
		Title:         d.Title,
		OriginalTitle: d.OriginalTitle,
		Overview:      d.Overview,
		Tagline:       d.Tagline,
		Year:          parseYear(d.ReleaseDate),
		Genres:        genres,
		Studios:       studios,
		Directors:     directors,
		Cast:          cast,
		Poster:        d.PosterPath,
		Backdrop:      d.BackdropPath,
		ExternalIDs:   ext,
		Rating:        d.VoteAverage,
		Votes:         d.VoteCount,
		ContentRating: extractMovieCertification(d.ReleaseDates.Results),
		Raw:           compactRawJSON(rawBody),
	}, nil
}

func (c *Client) fetchTV(ctx context.Context, id int) (format.CatalogItem, error) {
	var d struct {
		ID           int     `json:"id"`
		Name         string  `json:"name"`
		OriginalName string  `json:"original_name"`
		Overview     string  `json:"overview"`
		Tagline      string  `json:"tagline"`
		FirstAirDate string  `json:"first_air_date"`
		PosterPath   string  `json:"poster_path"`
		BackdropPath string  `json:"backdrop_path"`
		VoteAverage  float64 `json:"vote_average"`
		VoteCount    int32   `json:"vote_count"`
		Adult        bool    `json:"adult"`
		Genres       []struct {
			Name string `json:"name"`
		} `json:"genres"`
		Networks []struct {
			Name string `json:"name"`
		} `json:"networks"`
		CreatedBy []struct {
			Name string `json:"name"`
		} `json:"created_by"`
		ExternalIDs struct {
			IMDBID string `json:"imdb_id"`
			TVDBID int    `json:"tvdb_id"`
		} `json:"external_ids"`
		Credits struct {
			Cast []struct {
				Name string `json:"name"`
			} `json:"cast"`
		} `json:"credits"`
		ContentRatings struct {
			Results []struct {
				ISO31661 string `json:"iso_3166_1"`
				Rating   string `json:"rating"`
			} `json:"results"`
		} `json:"content_ratings"`
	}
	q := url.Values{"append_to_response": {"credits,external_ids,keywords,videos,content_ratings,images"}}
	rawBody, err := c.doRawJSON(ctx, fmt.Sprintf("/tv/%d", id), q)
	if err != nil {
		return format.CatalogItem{}, err
	}
	if err := json.Unmarshal(rawBody, &d); err != nil {
		return format.CatalogItem{}, err
	}
	if d.Adult || strings.TrimSpace(d.Name) == "" {
		return format.CatalogItem{}, ErrNotFound
	}
	var directors []string
	for _, cb := range d.CreatedBy {
		if cb.Name != "" {
			directors = append(directors, cb.Name)
			if len(directors) >= 3 {
				break
			}
		}
	}
	var cast []string
	for _, ca := range d.Credits.Cast {
		if ca.Name != "" {
			cast = append(cast, ca.Name)
			if len(cast) >= 6 {
				break
			}
		}
	}
	genres := make([]string, 0, len(d.Genres))
	for _, g := range d.Genres {
		if g.Name != "" {
			genres = append(genres, g.Name)
		}
	}
	studios := make([]string, 0, 3)
	for _, n := range d.Networks {
		if n.Name != "" {
			studios = append(studios, n.Name)
			if len(studios) >= 3 {
				break
			}
		}
	}
	ext := map[string]string{"tmdb": strconv.Itoa(d.ID)}
	if d.ExternalIDs.IMDBID != "" {
		ext["imdb"] = d.ExternalIDs.IMDBID
	}
	if d.ExternalIDs.TVDBID > 0 {
		ext["tvdb"] = strconv.Itoa(d.ExternalIDs.TVDBID)
	}
	return format.CatalogItem{
		ID:            fmt.Sprintf("tmdb:series:%d", d.ID),
		Kind:          "series",
		Title:         d.Name,
		OriginalTitle: d.OriginalName,
		Overview:      d.Overview,
		Tagline:       d.Tagline,
		Year:          parseYear(d.FirstAirDate),
		Genres:        genres,
		Studios:       studios,
		Directors:     directors,
		Cast:          cast,
		Poster:        d.PosterPath,
		Backdrop:      d.BackdropPath,
		ExternalIDs:   ext,
		Rating:        d.VoteAverage,
		Votes:         d.VoteCount,
		ContentRating: extractTVCertification(d.ContentRatings.Results),
		Raw:           compactRawJSON(rawBody),
	}, nil
}

// FetchShelves retrieves live TMDB shelves and upcoming releases for shelves.json.
// For large lists (trending/popular), it fetches up to maxListPages (20 items/page,
// capped at TMDB's 500-page limit) and returns only the top slice as priority IDs
// so delta syncs don't re-fetch thousands of already-indexed items every run.
func (c *Client) FetchShelves(ctx context.Context) (*format.Shelves, []int, []int, error) {
	out := &format.Shelves{
		Version:   format.FormatVersion,
		UpdatedAt: time.Now().UTC(),
		Shelves:   make(map[string][]string),
	}

	type shelfItem struct {
		ID           int    `json:"id"`
		Title        string `json:"title"`
		Name         string `json:"name"`
		ReleaseDate  string `json:"release_date"`
		FirstAirDate string `json:"first_air_date"`
		PosterPath   string `json:"poster_path"`
	}
	type listResp struct {
		Results    []shelfItem `json:"results"`
		TotalPages int         `json:"total_pages"`
	}

	fetchList := func(path string, maxPages int) ([]shelfItem, error) {
		var items []shelfItem
		seen := make(map[int]bool)
		for page := 1; page <= maxPages; page++ {
			var res listResp
			q := url.Values{"page": {strconv.Itoa(page)}}
			if err := c.doJSON(ctx, path, q, &res); err != nil {
				if page == 1 {
					return nil, err
				}
				break
			}
			for _, r := range res.Results {
				if r.ID <= 0 || seen[r.ID] {
					continue
				}
				seen[r.ID] = true
				items = append(items, r)
			}
			if page >= res.TotalPages || len(res.Results) == 0 {
				break
			}
		}
		return items, nil
	}

	const (
		ensureTopN   = 60
		maxListPages = 500 // TMDB API hard cap (10,000 items/shelf)
	)

	type shelfSpec struct {
		key      string
		path     string
		kind     string
		maxPages int
		required bool
		calendar bool
	}

	specs := []shelfSpec{
		{key: "trending:movie", path: "/trending/movie/week", kind: "movie", maxPages: maxListPages, required: true},
		{key: "trending:movie:day", path: "/trending/movie/day", kind: "movie", maxPages: maxListPages},
		{key: "trending:series", path: "/trending/tv/week", kind: "series", maxPages: maxListPages, required: true},
		{key: "trending:series:day", path: "/trending/tv/day", kind: "series", maxPages: maxListPages},
		{key: "popular:movie", path: "/movie/popular", kind: "movie", maxPages: maxListPages},
		{key: "popular:series", path: "/tv/popular", kind: "series", maxPages: maxListPages},
		{key: "now_playing:movie", path: "/movie/now_playing", kind: "movie", maxPages: maxListPages},
		{key: "upcoming:movie", path: "/movie/upcoming", kind: "movie", maxPages: maxListPages, calendar: true},
		{key: "on_the_air:series", path: "/tv/on_the_air", kind: "series", maxPages: maxListPages},
		{key: "airing_today:series", path: "/tv/airing_today", kind: "series", maxPages: maxListPages},
	}

	var (
		movieIDs []int
		tvIDs    []int
		seenMov  = make(map[int]bool)
		seenTV   = make(map[int]bool)
	)
	addPriority := func(kind string, id int) {
		if id <= 0 {
			return
		}
		if kind == "series" {
			if !seenTV[id] {
				seenTV[id] = true
				tvIDs = append(tvIDs, id)
			}
			return
		}
		if !seenMov[id] {
			seenMov[id] = true
			movieIDs = append(movieIDs, id)
		}
	}

	for _, sp := range specs {
		items, err := fetchList(sp.path, sp.maxPages)
		if err != nil {
			if sp.required {
				return nil, nil, nil, fmt.Errorf("fetch shelf %s: %w", sp.key, err)
			}
			continue
		}
		ids := make([]string, 0, len(items))
		for i, r := range items {
			fullID := fmt.Sprintf("tmdb:%s:%d", sp.kind, r.ID)
			ids = append(ids, fullID)
			if i < ensureTopN {
				addPriority(sp.kind, r.ID)
			}
			if sp.calendar && r.ReleaseDate != "" {
				out.Calendar = append(out.Calendar, format.CalendarSlot{
					ID:          fullID,
					Kind:        sp.kind,
					Title:       r.Title,
					ReleaseDate: r.ReleaseDate,
					Poster:      r.PosterPath,
				})
			}
		}
		out.Shelves[sp.key] = ids
	}

	return out, movieIDs, tvIDs, nil
}

func parseYear(dateStr string) int32 {
	if len(dateStr) < 4 {
		return 0
	}
	y, err := strconv.Atoi(dateStr[:4])
	if err != nil {
		return 0
	}
	return int32(y)
}

func extractMovieCertification(results []struct {
	ISO31661     string `json:"iso_3166_1"`
	ReleaseDates []struct {
		Certification string `json:"certification"`
	} `json:"release_dates"`
}) string {
	var fallback string
	for _, r := range results {
		for _, rd := range r.ReleaseDates {
			cert := strings.TrimSpace(rd.Certification)
			if cert == "" {
				continue
			}
			if r.ISO31661 == "US" {
				return cert
			}
			if fallback == "" {
				fallback = cert
			}
		}
	}
	return fallback
}

func extractTVCertification(results []struct {
	ISO31661 string `json:"iso_3166_1"`
	Rating   string `json:"rating"`
}) string {
	var fallback string
	for _, r := range results {
		cert := strings.TrimSpace(r.Rating)
		if cert == "" {
			continue
		}
		if r.ISO31661 == "US" {
			return cert
		}
		if fallback == "" {
			fallback = cert
		}
	}
	return fallback
}
