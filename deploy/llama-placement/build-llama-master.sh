#!/bin/bash
# The fleet's llama.cpp build, identical on every node: one pinned upstream commit,
# kernels for every card generation in the fleet (Turing 75, Ampere 86, Ada 89,
# Blackwell 120), the newest CUDA toolkit on the node. Same backend options as the
# CMP build of 2026-11-19 (build-llama-master-sm120.sh); no web UI (--no-webui).
# Routers use it through a 50-llama-master.conf drop-in (see install-llama-master.sh).
set -u
COMMIT=${LLAMA_COMMIT:-e4b620af1}
D=${LLAMA_DIR:-/root/llama.cpp-master}
NVCC=$(ls -d /usr/local/cuda-*/bin/nvcc 2>/dev/null | sort -V | tail -1)
{
  echo "commit $COMMIT, nvcc $NVCC"
  [ -n "$NVCC" ] || { echo "no CUDA toolkit under /usr/local/cuda-*"; echo "EXIT=1"; exit 1; }
  rm -rf "$D.new" && git clone -q https://github.com/ggml-org/llama.cpp.git "$D.new" && cd "$D.new" && git checkout -q "$COMMIT" &&
  git log -1 --format='commit %h %cd' --date=short &&
  export PATH=$(dirname "$NVCC"):$PATH &&
  cmake -B build -DCMAKE_CUDA_COMPILER="$NVCC" -DCMAKE_BUILD_TYPE=Release -DGGML_CUDA=ON -DGGML_CUDA_FA=ON -DGGML_CUDA_GRAPHS=ON \
    -DGGML_VULKAN=ON -DGGML_NATIVE=ON -DBUILD_SHARED_LIBS=ON -DLLAMA_BUILD_HTML=OFF -DLLAMA_BUILD_TESTS=OFF \
    -DCMAKE_BUILD_RPATH_USE_ORIGIN=ON \
    "-DCMAKE_CUDA_ARCHITECTURES=75;86;89;120" &&
  cmake --build build -j"$(nproc)" --target llama-server llama-bench llama-batched-bench llama-fit-params &&
  # Swap in only a finished build: running routers keep the old files until restart.
  # $ORIGIN runpaths (above) keep the binaries working after the move; the CMake
  # cache does not survive it, so rebuild with this script, not incrementally.
  rm -rf "$D.old" && { [ ! -d "$D" ] || mv "$D" "$D.old"; } && mv "$D.new" "$D"
  echo "EXIT=$?"
} > /root/llama.cpp-master.build.log 2>&1
