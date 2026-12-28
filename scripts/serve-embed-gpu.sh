#!/usr/bin/env bash
set -euo pipefail

# Starts llama-server with embeddinggemma-300M-Q8_0.gguf using GPU offload (Vulkan by default,
# ideal for Pascal / GTX 1050 and other GPUs) so another Tailscale node can send embedding batches.
#
# Usage (on the GPU laptop):
#   ./scripts/serve-embed-gpu.sh
# Optional env vars:
#   HOST=0.0.0.0        # bind address (0.0.0.0 or your Tailscale IP)
#   PORT=8080
#   GPU=vulkan          # vulkan | cpu
#   NGL=99              # GPU layers to offload

HOST="${HOST:-0.0.0.0}"
PORT="${PORT:-8080}"
GPU="${GPU:-vulkan}"
NGL="${NGL:-99}"
CACHE_DIR="${HOME}/.cache/aether-llama"
BIN_DIR="${CACHE_DIR}/bin-${GPU}"
MODEL_PATH="${CACHE_DIR}/models/embeddinggemma-300M-Q8_0.gguf"

ARCH="$(uname -m)"
case "${ARCH}:${GPU}" in
  x86_64:vulkan|amd64:vulkan)   LLAMA_PATTERN='^llama-.*-bin-ubuntu-vulkan-x64\.tar\.gz$' ;;
  aarch64:vulkan|arm64:vulkan)  LLAMA_PATTERN='^llama-.*-bin-ubuntu-vulkan-arm64\.tar\.gz$' ;;
  x86_64:cpu|amd64:cpu)         LLAMA_PATTERN='^llama-.*-bin-ubuntu-x64\.tar\.gz$' ;;
  aarch64:cpu|arm64:cpu)        LLAMA_PATTERN='^llama-.*-bin-ubuntu-arm64\.tar\.gz$' ;;
  *) echo "Unsupported arch/gpu combo: ${ARCH}/${GPU}" >&2; exit 1 ;;
esac

mkdir -p "$BIN_DIR" "${CACHE_DIR}/models"

SERVER_BIN="$(find "$BIN_DIR" -name llama-server -type f 2>/dev/null | head -n1 || true)"
if [[ -z "$SERVER_BIN" ]]; then
  echo "[embed-gpu] Downloading llama.cpp (${ARCH}, ${GPU})..."
  LLAMA_URL=$(curl -fsSL 'https://api.github.com/repos/ggml-org/llama.cpp/releases?per_page=10' \
    | jq -r "[.[].assets[] | select(.name | test(\"${LLAMA_PATTERN}\")) | .browser_download_url][0]")
  if [[ -z "$LLAMA_URL" || "$LLAMA_URL" == "null" ]]; then
    echo "ERROR: could not find llama.cpp asset matching ${LLAMA_PATTERN}" >&2
    exit 1
  fi
  curl -fsSL "$LLAMA_URL" | tar -xz -C "$BIN_DIR" --strip-components=1
  SERVER_BIN="$(find "$BIN_DIR" -name llama-server -type f | head -n1)"
fi

if [[ ! -f "$MODEL_PATH" ]]; then
  echo "[embed-gpu] Downloading embeddinggemma-300M-Q8_0.gguf..."
  curl -fsSL \
    "https://huggingface.co/ggml-org/embeddinggemma-300M-GGUF/resolve/main/embeddinggemma-300M-Q8_0.gguf" \
    -o "$MODEL_PATH"
fi

EXTRA_ARGS=()
if [[ "$GPU" != "cpu" ]]; then
  EXTRA_ARGS+=(--n-gpu-layers "$NGL")
fi

LIB_DIR="$(dirname "$SERVER_BIN")"
echo "[embed-gpu] Starting llama-server on http://${HOST}:${PORT} (gpu=${GPU}, ngl=${NGL})..."
exec env LD_LIBRARY_PATH="${LIB_DIR}:${LD_LIBRARY_PATH:-}" "$SERVER_BIN" \
  --model "$MODEL_PATH" \
  --embeddings \
  --pooling mean \
  --host "$HOST" \
  --port "$PORT" \
  --ctx-size 2048 \
  --batch-size 2048 \
  --ubatch-size 2048 \
  --threads "$(nproc)" \
  "${EXTRA_ARGS[@]}"
