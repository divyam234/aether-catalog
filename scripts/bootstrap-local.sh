#!/usr/bin/env bash
set -euo pipefail

# Local one-time bootstrap for aether-catalog.
# Can either start a local llama-server (CPU or GPU=vulkan) OR point at a remote
# llama-server running on another Tailscale node via EMBED_URL.
#
# Usage (local):
#   TMDB_API_KEY=... GPU=vulkan ./scripts/bootstrap-local.sh
# Usage (remote GPU laptop over Tailscale):
#   TMDB_API_KEY=... EMBED_URL=http://<tailscale-ip>:8080/v1/embeddings ./scripts/bootstrap-local.sh
#
# Optional env vars:
#   OUT_DIR=./out
#   MIN_VOTES=5
#   MIN_MOVIE_POP=1.2
#   MIN_TV_POP=3.0
#   MAX_DURATION=0          # 0 = run until complete; or e.g. 60m for checkpointed runs
#   WORKERS=24
#   GPU=cpu                 # cpu | vulkan (ignored if EMBED_URL is set)
#   NGL=99                  # GPU layers when GPU=vulkan
#   PUBLISH=1               # set to 0 to skip uploading to GitHub catalog-live release

OUT_DIR="${OUT_DIR:-./out}"
MIN_VOTES="${MIN_VOTES:-5}"
MIN_MOVIE_POP="${MIN_MOVIE_POP:-1.2}"
MIN_TV_POP="${MIN_TV_POP:-3.0}"
MAX_DURATION="${MAX_DURATION:-0}"
WORKERS="${WORKERS:-24}"
GPU="${GPU:-cpu}"
NGL="${NGL:-99}"
PUBLISH="${PUBLISH:-1}"
EMBED_URL="${EMBED_URL:-}"

if [[ -z "${TMDB_API_KEY:-}" ]]; then
  echo "ERROR: set TMDB_API_KEY before running" >&2
  exit 1
fi

mkdir -p "$OUT_DIR"

LLAMA_PID=""
cleanup() {
  if [[ -n "$LLAMA_PID" ]]; then
    kill "$LLAMA_PID" 2>/dev/null || true
  fi
}
trap cleanup EXIT

if [[ -z "$EMBED_URL" ]]; then
  EMBED_URL="http://127.0.0.1:8080/v1/embeddings"
  if ! curl -fsS http://127.0.0.1:8080/health >/dev/null 2>&1; then
    echo "[bootstrap] Starting local llama-server (GPU=${GPU})..."
    HOST=127.0.0.1 PORT=8080 GPU="$GPU" NGL="$NGL" ./scripts/serve-embed-gpu.sh > /tmp/aether-llama-server.log 2>&1 &
    LLAMA_PID=$!
    for _ in $(seq 1 60); do
      if curl -fsS http://127.0.0.1:8080/health >/dev/null 2>&1; then
        break
      fi
      sleep 1
    done
    curl -fsS http://127.0.0.1:8080/health >/dev/null
  fi
else
  echo "[bootstrap] Using remote embedding endpoint: ${EMBED_URL}"
fi

if [[ ! -f "${OUT_DIR}/index.json" ]] && gh release view catalog-live >/dev/null 2>&1; then
  echo "[bootstrap] Pulling existing catalog-live assets for resume..."
  gh release download catalog-live -p "aether-catalog.zst" -p "index.json" -D "$OUT_DIR" --clobber || true
fi

echo "[bootstrap] Running aether-catalog sync (min_votes=${MIN_VOTES}, movie_pop>=${MIN_MOVIE_POP}, tv_pop>=${MIN_TV_POP}, max_duration=${MAX_DURATION}, workers=${WORKERS})..."
go run ./cmd/aether-catalog sync \
  --out "$OUT_DIR" \
  --mode auto \
  --embed-url "$EMBED_URL" \
  --min-votes "$MIN_VOTES" \
  --min-movie-popularity "$MIN_MOVIE_POP" \
  --min-tv-popularity "$MIN_TV_POP" \
  --max-duration "$MAX_DURATION" \
  --require-overview-poster=true \
  --workers "$WORKERS"

go run ./cmd/aether-catalog verify --out "$OUT_DIR"
ls -lh "$OUT_DIR"

if [[ "$PUBLISH" == "1" ]]; then
  if ! gh release view catalog-live >/dev/null 2>&1; then
    gh release create catalog-live \
      --title "AETHER Live Catalog" \
      --notes "Rolling multi-frame Zstd catalog and 768-D embeddinggemma-300m halfvec embeddings for AETHER. Updated daily."
  fi
  echo "[bootstrap] Uploading aether-catalog.zst first, then index.json & shelves.json..."
  gh release upload catalog-live "${OUT_DIR}/aether-catalog.zst" --clobber
  gh release upload catalog-live "${OUT_DIR}/index.json" "${OUT_DIR}/shelves.json" --clobber
  echo "[bootstrap] Published catalog-live successfully!"
fi
