package embed

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/divyam234/aether-catalog/internal/format"
)

const (
	DefaultEndpointURL = "http://127.0.0.1:8080/v1/embeddings"
	DefaultModel       = "embeddinggemma-300m"
)

// BuildMediaDocument builds the structured semantic embedding document from a
// CatalogItem (omitting ratings/votes/images so metadata-only churn doesn't re-embed).
func BuildMediaDocument(item format.CatalogItem) string {
	var b strings.Builder
	kindLabel := "Movie"
	dateStr := item.ReleaseDate
	if item.Kind == "series" {
		kindLabel = "Series"
		dateStr = item.FirstAirDate
	}

	b.WriteString("# Overview\n")
	b.WriteString("Title: ")
	b.WriteString(strings.TrimSpace(item.Title))
	if orig := strings.TrimSpace(item.OriginalTitle); orig != "" && !strings.EqualFold(orig, item.Title) {
		b.WriteString("\nOriginal Title: ")
		b.WriteString(orig)
	}
	if tag := strings.TrimSpace(item.Tagline); tag != "" {
		b.WriteString("\nTagline: ")
		b.WriteString(tag)
	}

	b.WriteString("\n\n# Attributes\nType: ")
	b.WriteString(kindLabel)
	if len(dateStr) >= 4 {
		if year, err := strconv.Atoi(strings.TrimSpace(dateStr[:4])); err == nil && year > 0 {
			decade := (year / 10) * 10
			b.WriteString(fmt.Sprintf("\nEra: %d (%ds)", year, decade))
		}
	}

	var genres []string
	for _, g := range item.Genres {
		if g.Name != "" {
			genres = append(genres, g.Name)
		}
	}
	if len(genres) > 0 {
		b.WriteString("\nGenres: ")
		b.WriteString(strings.Join(genres, ", "))
	}

	var studios []string
	if item.Kind == "series" {
		for _, n := range item.Networks {
			if n.Name != "" {
				studios = append(studios, n.Name)
				if len(studios) >= 3 {
					break
				}
			}
		}
	} else {
		for _, pc := range item.ProductionCompanies {
			if pc.Name != "" {
				studios = append(studios, pc.Name)
				if len(studios) >= 3 {
					break
				}
			}
		}
	}
	if len(studios) > 0 {
		b.WriteString("\nStudios: ")
		b.WriteString(strings.Join(studios, ", "))
	}

	var directors []string
	if item.Kind == "series" {
		for _, cb := range item.CreatedBy {
			if cb.Name != "" {
				directors = append(directors, cb.Name)
				if len(directors) >= 3 {
					break
				}
			}
		}
	} else if item.Credits != nil {
		for _, cr := range item.Credits.Crew {
			if cr.Job == "Director" && cr.Name != "" {
				directors = append(directors, cr.Name)
				if len(directors) >= 3 {
					break
				}
			}
		}
	}
	if len(directors) > 0 {
		b.WriteString("\nDirectors: ")
		b.WriteString(strings.Join(directors, ", "))
	}

	var cast []string
	if item.Credits != nil {
		for _, ca := range item.Credits.Cast {
			if ca.Name != "" {
				cast = append(cast, ca.Name)
				if len(cast) >= 6 {
					break
				}
			}
		}
	}
	if len(cast) > 0 {
		b.WriteString("\nCast: ")
		b.WriteString(strings.Join(cast, ", "))
	}

	if item.BelongsToCollection != nil && strings.TrimSpace(item.BelongsToCollection.Name) != "" {
		b.WriteString("\nCollection: ")
		b.WriteString(strings.TrimSpace(item.BelongsToCollection.Name))
	}

	var languages []string
	for _, l := range item.SpokenLanguages {
		name := strings.TrimSpace(l.EnglishName)
		if name == "" {
			name = strings.TrimSpace(l.Name)
		}
		if name != "" {
			languages = append(languages, name)
		}
	}
	if len(languages) > 0 {
		b.WriteString("\nLanguages: ")
		b.WriteString(strings.Join(languages, ", "))
	} else if lang := strings.TrimSpace(item.OriginalLanguage); lang != "" {
		b.WriteString("\nLanguages: ")
		b.WriteString(lang)
	}

	var countries []string
	for _, c := range item.ProductionCountries {
		if name := strings.TrimSpace(c.Name); name != "" {
			countries = append(countries, name)
		}
	}
	if len(countries) > 0 {
		b.WriteString("\nCountries: ")
		b.WriteString(strings.Join(countries, ", "))
	} else if len(item.OriginCountry) > 0 {
		b.WriteString("\nCountries: ")
		b.WriteString(strings.Join(item.OriginCountry, ", "))
	}

	var keywords []string
	for _, kw := range item.Keywords {
		if name := strings.TrimSpace(kw.Name); name != "" {
			keywords = append(keywords, name)
			if len(keywords) >= 20 {
				break
			}
		}
	}
	if len(keywords) > 0 {
		b.WriteString("\nKeywords: ")
		b.WriteString(strings.Join(keywords, ", "))
	}

	if ov := strings.TrimSpace(item.Overview); ov != "" {
		b.WriteString("\n\n# Description\n")
		b.WriteString(ov)
	}
	return b.String()
}

func FormatDocumentForModel(model, title, doc string) string {
	if strings.Contains(strings.ToLower(model), "gemma") {
		return "title: " + strings.TrimSpace(title) + " | text: " + doc
	}
	return doc
}

func DocumentHash(doc string) string {
	sum := sha256.Sum256([]byte(doc))
	return hex.EncodeToString(sum[:])
}

func Normalize(vec []float32) []float32 {
	out := make([]float32, len(vec))
	var sum float64
	for _, v := range vec {
		sum += float64(v) * float64(v)
	}
	if sum == 0 {
		return out
	}
	inv := float32(1.0 / math.Sqrt(sum))
	for i, v := range vec {
		out[i] = v * inv
	}
	return out
}

type Client struct {
	EndpointURL string
	Model       string
	APIKey      string
	HTTPClient  *http.Client
}

func NewClient(endpointURL, model, apiKey string) *Client {
	if strings.TrimSpace(endpointURL) == "" {
		endpointURL = DefaultEndpointURL
	}
	if strings.TrimSpace(model) == "" {
		model = DefaultModel
	}
	return &Client{
		EndpointURL: strings.TrimSpace(endpointURL),
		Model:       strings.TrimSpace(model),
		APIKey:      strings.TrimSpace(apiKey),
		HTTPClient:  &http.Client{Timeout: 3 * time.Minute},
	}
}

// EmbedBatch embeds a batch of texts via an OpenAI-compatible /v1/embeddings endpoint
// and returns L2-normalized vectors in input order.
func (c *Client) EmbedBatch(ctx context.Context, inputs []string) ([][]float32, error) {
	if len(inputs) == 0 {
		return nil, nil
	}
	payload, err := json.Marshal(map[string]any{
		"model": c.Model,
		"input": inputs,
	})
	if err != nil {
		return nil, err
	}

	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.EndpointURL, bytes.NewReader(payload))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		if c.APIKey != "" {
			req.Header.Set("Authorization", "Bearer "+c.APIKey)
		}

		resp, err := c.HTTPClient.Do(req)
		if err != nil {
			lastErr = err
			time.Sleep(time.Duration(attempt+1) * time.Second)
			continue
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		if resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests {
			lastErr = fmt.Errorf("embeddings status %d: %s", resp.StatusCode, string(body))
			time.Sleep(time.Duration(attempt+1) * 2 * time.Second)
			continue
		}
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("embeddings status %d: %s", resp.StatusCode, string(body))
		}

		var parsed struct {
			Data []struct {
				Index     int       `json:"index"`
				Embedding []float32 `json:"embedding"`
			} `json:"data"`
		}
		if err := json.Unmarshal(body, &parsed); err != nil {
			return nil, fmt.Errorf("decode embeddings response: %w", err)
		}
		if len(parsed.Data) != len(inputs) {
			return nil, fmt.Errorf("embeddings count mismatch: got %d want %d", len(parsed.Data), len(inputs))
		}
		out := make([][]float32, len(inputs))
		for _, d := range parsed.Data {
			if d.Index < 0 || d.Index >= len(inputs) {
				return nil, fmt.Errorf("invalid embedding index %d", d.Index)
			}
			out[d.Index] = Normalize(d.Embedding)
		}
		return out, nil
	}
	return nil, lastErr
}
