# aether-catalog

Daily multi-frame Zstandard catalog and pre-computed 768-D (`embeddinggemma-300m`, `float16`) embeddings for [AETHER](https://github.com/divyam234/aether).

## Rolling Release Assets (`catalog-live`)

| Asset | Purpose |
| :--- | :--- |
| `aether-catalog.zst` | Append-only multi-frame Zstd stream of binary records (`UPSERT_ITEM`, `DELETE_ITEM`) with raw IEEE-754 `float16` vectors for VectorChord `halfvec(768)`. |
| `index.json` | Frame manifest (`epoch`, `total_bytes`, `frames[]` with byte `offset`, `len`, `sha256`) for `If-None-Match` (`304`) and HTTP `Range` delta sync. |
| `shelves.json` | Daily trending movies/series and upcoming calendar IDs (overwritten daily without bloating `aether-catalog.zst`). |

## Setup

1. Add a repository secret named `TMDB_API_KEY` (TMDB v3 API key or v4 Read Access Token).
2. Trigger **Daily AETHER Catalog Sync** manually via `workflow_dispatch` (or wait for the `08:30 UTC` daily schedule).

> This product uses the TMDB API but is not endorsed or certified by TMDB.
