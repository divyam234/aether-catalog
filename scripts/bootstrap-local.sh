#!/usr/bin/env bash
set -euo pipefail

# Local one-time bootstrap for aether-catalog (runs much faster than CI and
# avoids heavy CPU runs on GitHub-hosted runners).
#
# Usage:
#   TMDB_API_KEY=... ./scripts/bootstrap-local.sh
# Optional env vars:
#   OUT_DIR=./out
#   MIN_VOTES=5
#   MAX_DURATION=0          # 0 = run until complete; or e.g. 60m for checkpointed runs
#   WORKERS=24
#   EMBED_URL=http://127.0.0.1:8080/v1/embeddings
#   PUBLISH=1               # set to 0 to skip uploading to GitHub catalog-live release

OUT_DIR="${OUT_DIR:-./out}"
MIN_VOTES="${MIN_VOTES:-5}"
MAX_DURATION="${MAX_DURATION:-0}"
WORKERS="${WORKERS:-24}"
PUBLISH="${PUBLISH:-1}"
CACHE_DIR="${HOME}/.cache/aether-llama"
MODEL_PATH="${CACHE_DIR}/models/embeddinggemma-300M-Q8_0.gguf"

if [[ -z "${TMDB_API_KEY:-}" ]]; then
  echo "ERROR: set TMDB_API_KEY before running" >&2
  exit 1
fi

ARCH="$(uname -m)"
case "$ARCH" in
  x86_64|amd64)  LLAMA_PATTERN='^llama-.*-bin-ubuntu-x64\.tar\.gz$' ;;
  aarch64|arm64) LLAMA_PATTERN='^llama-.*-bin-ubuntu-arm64\.tar\.gz$' ;;
  *) echo "Unsupported arch: $ARCH" >&2; exit 1 ;;
esac

mkdir -p "${CACHE_DIR}/bin" "${CACHE_DIR}/models" "$OUT_DIR"

SERVER_BIN="$(find "${CACHE_DIR}/bin" -name llama-server -type f 2>/dev/null | head -n1 || true)"
if [[ -z "$SERVER_BIN" ]]; then
  echo "[bootstrap] Downloading llama.cpp (${ARCH})..."
  LLAMA_URL=$(gh api 'repos/ggml-org/llama.cpp/releases?per_page=10' \
    --jq "[.[].assets[] | select(.name | test(\"${LLAMA_PATTERN}\")) | .browser_download_url][0]")
  if [[ -z "$LLAMA_URL" || "$LLAMA_URL" == "null" ]]; then
    echo "ERROR: could not locate llama.cpp release asset for ${ARCH}" >&2
    exit 1
  fi
  curl -fsSL "$LLAMA_URL" | tar -xz -C "${CACHE_DIR}/bin" --strip-components=1
  SERVER_BIN="$(find "${CACHE_DIR}/bin" -name llama-server -type f | head -n1)"
fi

if [[ ! -f "$MODEL_PATH" ]]; then
  echo "[bootstrap] Downloading embeddinggemma-300M-Q8_0.gguf..."
  curl -fsSL \
    "https://huggingface.co/ggml-org/embeddinggemma-300M-GGUF/resolve/main/embeddinggemma-300M-Q8_0.gguf" \
    -o "$MODEL_PATH"
fi

LLAMA_PID=""
cleanup() {
  if [[ -n "$LLAMA_PID" ]]; then
    kill "$LLAMA_PID" 2>/dev/null || true
  fi
}
trap cleanup EXIT

if ! curl -fsS http://127.0.0.1:8080/health >/dev/null 2>&1; then
  echo "[bootstrap] Starting local llama-server on 127.0.0.1:8080..."
  LIB_DIR="$(dirname "$SERVER_BIN")"
  LD_LIBRARY_PATH="${LIB_DIR}:${LD_LIBRARY_PATH:-}" "$SERVER_BIN" \
    --model "$MODEL_PATH" \
    --embeddings \
    --pooling mean \
    --host 127.0.0.1 \
    --port 8080 \
    --ctx-size 2048 \
    --batch-size 2048 \
    --ubatch-size 2048 \
    --threads "$(nproc)" \
    > /tmp/aether-llama-server.log 2>&1 &
  LLAMA_PID=$!
  for _ in $(seq 1 60); do
    if curl -fsS http://127.0.0.1:8080/health >/dev/null 2>&1; then
      break
    fi
    sleep 1
  done
  curl -fsS http://127.0.0.1:8080/health >/dev/null
fi

if [[ ! -f "${OUT_DIR}/index.json" ]] && gh release view catalog-live >/dev/null 2>&1; then
  echo "[bootstrap] Pulling existing catalog-live assets for resume..."
  gh release download catalog-live -p "aether-catalog.zst" -p "index.json" -D "$OUT_DIR" --clobber || true
fi

echo "[bootstrap] Running aether-catalog sync (min_votes=${MIN_VOTES}, max_duration=${MAX_DURATION}, workers=${WORKERS})..."
go run ./cmd/aether-catalog sync \
  --out "$OUT_DIR" \
  --mode auto \
  --min-votes "$MIN_VOTES" \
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
