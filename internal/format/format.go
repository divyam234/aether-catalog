package format

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/klauspost/compress/zstd"
)

const (
	FormatVersion = 1

	OpUpsertItem uint8 = 1
	OpDeleteItem uint8 = 2
	OpSetShelf   uint8 = 3

	maxMetaBytes = 4 << 20 // 4 MiB safety cap per record
	maxVecDims   = 4096
)

// Index is published as index.json alongside aether-catalog.zst.
type Index struct {
	Version    int             `json:"v"`
	Epoch      string          `json:"epoch"`
	Model      string          `json:"model"`
	Dimensions int             `json:"dims"`
	Asset      string          `json:"asset"`
	TotalBytes int64           `json:"total_bytes"`
	UpdatedAt  time.Time       `json:"updated_at"`
	Frames     []FrameMeta     `json:"frames"`
	Bootstrap  *BootstrapState `json:"bootstrap,omitempty"`
}

// BootstrapState tracks time-bounded resumable bootstrap progress across CI runs.
type BootstrapState struct {
	MovieCursor int  `json:"movie_cursor"`
	TVCursor    int  `json:"tv_cursor"`
	TotalMovies int  `json:"total_movies,omitempty"`
	TotalTV     int  `json:"total_tv,omitempty"`
	Complete    bool `json:"complete"`
}

// FrameMeta describes one independent Zstd frame inside aether-catalog.zst.
type FrameMeta struct {
	ID      int    `json:"id"`
	Kind    string `json:"kind"` // "base" | "delta"
	Date    string `json:"date"` // YYYY-MM-DD
	Offset  int64  `json:"offset"`
	Len     int64  `json:"len"`
	Records int    `json:"records"`
	SHA256  string `json:"sha256"`
}

// Shelves is published as shelves.json (overwritten daily) so trending/calendar
// churn never bloats the append-only aether-catalog.zst log.
type Shelves struct {
	Version   int                 `json:"v"`
	UpdatedAt time.Time           `json:"updated_at"`
	Shelves   map[string][]string `json:"shelves"`
	Calendar  []CalendarSlot      `json:"calendar,omitempty"`
}

type CalendarSlot struct {
	ID          string `json:"id"`
	Kind        string `json:"kind"`
	Title       string `json:"title"`
	ReleaseDate string `json:"release_date"`
	Poster      string `json:"poster,omitempty"`
}

// CatalogItem is the JSON metadata payload for OpUpsertItem.
// It stores the canonical ID, media kind, and the full compacted TMDB API payload.
type CatalogItem struct {
	ID   string          `json:"id"`
	Kind string          `json:"kind"` // "movie" | "series"
	Raw  json.RawMessage `json:"raw"`
}

// ParsedSummary holds in-memory fields extracted from CatalogItem.Raw for
// filtering and semantic embedding document construction.
type ParsedSummary struct {
	Title         string
	OriginalTitle string
	Overview      string
	Tagline       string
	Year          int32
	Genres        []string
	Studios       []string
	Directors     []string
	Cast          []string
	Poster        string
	Votes         int32
}

// ParseSummary extracts normalized fields from the raw TMDB JSON payload.
func (c CatalogItem) ParseSummary() ParsedSummary {
	if len(c.Raw) == 0 {
		return ParsedSummary{}
	}
	var d struct {
		Title         string `json:"title"`
		OriginalTitle string `json:"original_title"`
		Name          string `json:"name"`
		OriginalName  string `json:"original_name"`
		Overview      string `json:"overview"`
		Tagline       string `json:"tagline"`
		ReleaseDate   string `json:"release_date"`
		FirstAirDate  string `json:"first_air_date"`
		PosterPath    string `json:"poster_path"`
		VoteCount     int32  `json:"vote_count"`
		Genres        []struct {
			Name string `json:"name"`
		} `json:"genres"`
		ProductionCompanies []struct {
			Name string `json:"name"`
		} `json:"production_companies"`
		Networks []struct {
			Name string `json:"name"`
		} `json:"networks"`
		CreatedBy []struct {
			Name string `json:"name"`
		} `json:"created_by"`
		Credits struct {
			Cast []struct {
				Name string `json:"name"`
			} `json:"cast"`
			Crew []struct {
				Name string `json:"name"`
				Job  string `json:"job"`
			} `json:"crew"`
		} `json:"credits"`
	}
	if err := json.Unmarshal(c.Raw, &d); err != nil {
		return ParsedSummary{}
	}

	s := ParsedSummary{
		Title:         d.Title,
		OriginalTitle: d.OriginalTitle,
		Overview:      d.Overview,
		Tagline:       d.Tagline,
		Poster:        d.PosterPath,
		Votes:         d.VoteCount,
	}
	dateStr := d.ReleaseDate
	if c.Kind == "series" {
		s.Title = d.Name
		s.OriginalTitle = d.OriginalName
		dateStr = d.FirstAirDate
		for _, cb := range d.CreatedBy {
			if cb.Name != "" {
				s.Directors = append(s.Directors, cb.Name)
				if len(s.Directors) >= 3 {
					break
				}
			}
		}
		for _, n := range d.Networks {
			if n.Name != "" {
				s.Studios = append(s.Studios, n.Name)
				if len(s.Studios) >= 3 {
					break
				}
			}
		}
	} else {
		for _, cr := range d.Credits.Crew {
			if cr.Job == "Director" && cr.Name != "" {
				s.Directors = append(s.Directors, cr.Name)
				if len(s.Directors) >= 3 {
					break
				}
			}
		}
		for _, pc := range d.ProductionCompanies {
			if pc.Name != "" {
				s.Studios = append(s.Studios, pc.Name)
				if len(s.Studios) >= 3 {
					break
				}
			}
		}
	}
	if len(dateStr) >= 4 {
		if y, err := strconv.Atoi(strings.TrimSpace(dateStr[:4])); err == nil {
			s.Year = int32(y)
		}
	}
	for _, g := range d.Genres {
		if g.Name != "" {
			s.Genres = append(s.Genres, g.Name)
		}
	}
	for _, ca := range d.Credits.Cast {
		if ca.Name != "" {
			s.Cast = append(s.Cast, ca.Name)
			if len(s.Cast) >= 6 {
				break
			}
		}
	}
	return s
}

// DeleteItem is the JSON metadata payload for OpDeleteItem.
type DeleteItem struct {
	ID string `json:"id"`
}

// ShelfRecord is the JSON metadata payload for OpSetShelf.
type ShelfRecord struct {
	Shelf string   `json:"shelf"`
	IDs   []string `json:"ids"`
}

// Record is one binary record inside a decompressed Zstd frame:
//
//	[op:1B][meta_len:4B LE][meta_bytes][vec_dims:2B LE][float16_le_bytes]
type Record struct {
	Op     uint8
	Meta   []byte
	Vector []float32 // nil or empty when vec_dims == 0 (metadata-only / delete / shelf)
}

func NewUpsertRecord(item CatalogItem, vec []float32) (Record, error) {
	b, err := json.Marshal(item)
	if err != nil {
		return Record{}, fmt.Errorf("marshal catalog item %s: %w", item.ID, err)
	}
	return Record{Op: OpUpsertItem, Meta: b, Vector: vec}, nil
}

func NewDeleteRecord(id string) (Record, error) {
	b, err := json.Marshal(DeleteItem{ID: id})
	if err != nil {
		return Record{}, err
	}
	return Record{Op: OpDeleteItem, Meta: b}, nil
}

func NewShelfRecord(shelf string, ids []string) (Record, error) {
	b, err := json.Marshal(ShelfRecord{Shelf: shelf, IDs: ids})
	if err != nil {
		return Record{}, err
	}
	return Record{Op: OpSetShelf, Meta: b}, nil
}

func (r Record) DecodeItem() (CatalogItem, error) {
	var item CatalogItem
	if err := json.Unmarshal(r.Meta, &item); err != nil {
		return CatalogItem{}, err
	}
	return item, nil
}

func (r Record) DecodeDelete() (DeleteItem, error) {
	var del DeleteItem
	if err := json.Unmarshal(r.Meta, &del); err != nil {
		return DeleteItem{}, err
	}
	return del, nil
}

func (r Record) DecodeShelf() (ShelfRecord, error) {
	var s ShelfRecord
	if err := json.Unmarshal(r.Meta, &s); err != nil {
		return ShelfRecord{}, err
	}
	return s, nil
}

// WriteFrame encodes records into a single independent Zstd frame written to w,
// returning the compressed byte length and SHA-256 hex digest of the frame.
func WriteFrame(w io.Writer, records []Record) (int64, string, error) {
	var raw bytes.Buffer
	var hdr5 [5]byte
	var dims2 [2]byte

	for i, rec := range records {
		if len(rec.Meta) > maxMetaBytes {
			return 0, "", fmt.Errorf("record %d metadata exceeds %d bytes", i, maxMetaBytes)
		}
		if len(rec.Vector) > maxVecDims {
			return 0, "", fmt.Errorf("record %d vector dims %d exceeds %d", i, len(rec.Vector), maxVecDims)
		}
		hdr5[0] = rec.Op
		binary.LittleEndian.PutUint32(hdr5[1:5], uint32(len(rec.Meta)))
		raw.Write(hdr5[:])
		raw.Write(rec.Meta)

		binary.LittleEndian.PutUint16(dims2[:], uint16(len(rec.Vector)))
		raw.Write(dims2[:])
		if len(rec.Vector) > 0 {
			vecBuf := make([]byte, len(rec.Vector)*2)
			for j, f := range rec.Vector {
				binary.LittleEndian.PutUint16(vecBuf[j*2:], Float32ToFloat16(f))
			}
			raw.Write(vecBuf)
		}
	}

	var compressed bytes.Buffer
	enc, err := zstd.NewWriter(&compressed, zstd.WithEncoderLevel(zstd.SpeedDefault))
	if err != nil {
		return 0, "", fmt.Errorf("init zstd encoder: %w", err)
	}
	if _, err := enc.Write(raw.Bytes()); err != nil {
		_ = enc.Close()
		return 0, "", fmt.Errorf("compress zstd frame: %w", err)
	}
	if err := enc.Close(); err != nil {
		return 0, "", fmt.Errorf("close zstd frame: %w", err)
	}

	frameBytes := compressed.Bytes()
	sum := sha256.Sum256(frameBytes)
	n, err := w.Write(frameBytes)
	if err != nil {
		return int64(n), "", fmt.Errorf("write zstd frame: %w", err)
	}
	return int64(n), hex.EncodeToString(sum[:]), nil
}

// AppendFrameToFile appends a new independent Zstd frame to aether-catalog.zst
// and updates idx in place with the new FrameMeta and TotalBytes.
func AppendFrameToFile(path string, idx *Index, kind, date string, records []Record) (FrameMeta, error) {
	if idx == nil {
		return FrameMeta{}, errors.New("index is nil")
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return FrameMeta{}, fmt.Errorf("open catalog file: %w", err)
	}
	defer f.Close()

	offset, err := f.Seek(0, io.SeekEnd)
	if err != nil {
		return FrameMeta{}, fmt.Errorf("seek end: %w", err)
	}
	if idx.TotalBytes > 0 && offset != idx.TotalBytes {
		return FrameMeta{}, fmt.Errorf("catalog file size mismatch: disk=%d index=%d", offset, idx.TotalBytes)
	}

	written, sumHex, err := WriteFrame(f, records)
	if err != nil {
		return FrameMeta{}, err
	}

	fm := FrameMeta{
		ID:      len(idx.Frames),
		Kind:    kind,
		Date:    date,
		Offset:  offset,
		Len:     written,
		Records: len(records),
		SHA256:  sumHex,
	}
	if idx.Version == 0 {
		idx.Version = FormatVersion
	}
	idx.Frames = append(idx.Frames, fm)
	idx.TotalBytes = offset + written
	idx.UpdatedAt = time.Now().UTC()
	return fm, nil
}

// ReadStream decodes one or more concatenated Zstd frames from r and invokes fn
// for each binary record in streaming fashion.
func ReadStream(r io.Reader, fn func(Record) error) (int, error) {
	dec, err := zstd.NewReader(r)
	if err != nil {
		return 0, fmt.Errorf("init zstd decoder: %w", err)
	}
	defer dec.Close()

	var hdr5 [5]byte
	var dims2 [2]byte
	count := 0

	for {
		_, err := io.ReadFull(dec, hdr5[:])
		if errors.Is(err, io.EOF) {
			return count, nil
		}
		if err != nil {
			return count, fmt.Errorf("read record header %d: %w", count, err)
		}

		op := hdr5[0]
		metaLen := binary.LittleEndian.Uint32(hdr5[1:5])
		if metaLen > maxMetaBytes {
			return count, fmt.Errorf("record %d metadata length %d exceeds cap", count, metaLen)
		}
		meta := make([]byte, metaLen)
		if _, err := io.ReadFull(dec, meta); err != nil {
			return count, fmt.Errorf("read record %d metadata: %w", count, err)
		}

		if _, err := io.ReadFull(dec, dims2[:]); err != nil {
			return count, fmt.Errorf("read record %d dims: %w", count, err)
		}
		dims := int(binary.LittleEndian.Uint16(dims2[:]))
		if dims > maxVecDims {
			return count, fmt.Errorf("record %d vector dims %d exceeds cap", count, dims)
		}

		var vec []float32
		if dims > 0 {
			vecBuf := make([]byte, dims*2)
			if _, err := io.ReadFull(dec, vecBuf); err != nil {
				return count, fmt.Errorf("read record %d vector: %w", count, err)
			}
			vec = make([]float32, dims)
			for i := 0; i < dims; i++ {
				vec[i] = Float16ToFloat32(binary.LittleEndian.Uint16(vecBuf[i*2:]))
			}
		}

		if err := fn(Record{Op: op, Meta: meta, Vector: vec}); err != nil {
			return count, err
		}
		count++
	}
}

// Float32ToFloat16 converts an IEEE-754 float32 into IEEE-754 binary16 bits
// (round-to-nearest-even), matching pgvector halfvec precision.
func Float32ToFloat16(f float32) uint16 {
	bits := math.Float32bits(f)
	sign := uint16((bits >> 16) & 0x8000)
	exp := int((bits >> 23) & 0xff)
	mant := bits & 0x7fffff

	if exp == 0xff { // Inf or NaN
		if mant != 0 {
			return sign | 0x7e00 // quiet NaN
		}
		return sign | 0x7c00 // Inf
	}

	exp = exp - 127 + 15
	if exp >= 31 { // overflow -> Inf
		return sign | 0x7c00
	}
	if exp <= 0 { // subnormal or zero
		if exp < -10 {
			return sign
		}
		mant |= 0x800000
		shift := uint(14 - exp)
		half := uint16(mant >> shift)
		// round to nearest even
		roundBit := uint32(1) << (shift - 1)
		rem := mant & ((uint32(1) << shift) - 1)
		if rem > roundBit || (rem == roundBit && (half&1) != 0) {
			half++
		}
		return sign | half
	}

	// Normal number, round to nearest even
	half := sign | uint16(exp<<10) | uint16(mant>>13)
	rem := mant & 0x1fff
	if rem > 0x1000 || (rem == 0x1000 && (half&1) != 0) {
		half++
	}
	return half
}

// Float16ToFloat32 converts IEEE-754 binary16 bits back into float32.
func Float16ToFloat32(h uint16) float32 {
	sign := uint32(h&0x8000) << 16
	exp := uint32((h >> 10) & 0x1f)
	mant := uint32(h & 0x03ff)

	switch exp {
	case 0:
		if mant == 0 {
			return math.Float32frombits(sign)
		}
		// Subnormal
		exp = 127 - 14
		for (mant & 0x0400) == 0 {
			mant <<= 1
			exp--
		}
		mant &= 0x03ff
		return math.Float32frombits(sign | (exp << 23) | (mant << 13))
	case 31:
		if mant == 0 {
			return math.Float32frombits(sign | 0x7f800000)
		}
		return math.Float32frombits(sign | 0x7fc00000 | (mant << 13))
	default:
		exp = exp + (127 - 15)
		return math.Float32frombits(sign | (exp << 23) | (mant << 13))
	}
}

// VerifyFile validates every FrameMeta offset, length, SHA-256 digest, and
// decodable record count in path against idx.
func VerifyFile(path string, idx *Index) error {
	if idx == nil {
		return errors.New("index is nil")
	}
	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open catalog file: %w", err)
	}
	defer f.Close()

	st, err := f.Stat()
	if err != nil {
		return fmt.Errorf("stat catalog file: %w", err)
	}
	if st.Size() != idx.TotalBytes {
		return fmt.Errorf("file size %d != index.total_bytes %d", st.Size(), idx.TotalBytes)
	}

	var expectedOffset int64
	for _, fm := range idx.Frames {
		if fm.Offset != expectedOffset {
			return fmt.Errorf("frame %d offset %d != expected %d", fm.ID, fm.Offset, expectedOffset)
		}
		buf := make([]byte, fm.Len)
		if _, err := f.ReadAt(buf, fm.Offset); err != nil {
			return fmt.Errorf("read frame %d: %w", fm.ID, err)
		}
		sum := sha256.Sum256(buf)
		gotHex := hex.EncodeToString(sum[:])
		if fm.SHA256 != "" && gotHex != fm.SHA256 {
			return fmt.Errorf("frame %d sha256 mismatch: got %s want %s", fm.ID, gotHex, fm.SHA256)
		}
		count, err := ReadStream(bytes.NewReader(buf), func(Record) error { return nil })
		if err != nil {
			return fmt.Errorf("decode frame %d: %w", fm.ID, err)
		}
		if count != fm.Records {
			return fmt.Errorf("frame %d record count %d != index %d", fm.ID, count, fm.Records)
		}
		expectedOffset += fm.Len
	}
	if expectedOffset != idx.TotalBytes {
		return fmt.Errorf("sum of frame lengths %d != total_bytes %d", expectedOffset, idx.TotalBytes)
	}
	return nil
}
