#!/bin/bash
# The fleet's llama.cpp build, identical on every node: one pinned upstream commit,
# kernels for every card generation in the fleet (Turing 75, Ampere 86, Ada 89,
# Blackwell 120), the newest CUDA toolkit on the node. Same backend options as the
# CMP build of 2026-11-19 (build-llama-master-sm120.sh); no web UI (--no-webui).
# Routers use it through a 50-llama-master.conf drop-in (see install-llama-master.sh).
set -u
COMMIT=${LLAMA_COMMIT:-e4b620af1}
D=${LLAMA_DIR:-/root/llama.cpp-master}
# llguidance: fast structured-output (JSON schema) token masks. The built-in
# grammar engine checks the vocabulary on the server's single CPU thread: with
# gemma's 262k vocab, ~40 JSON-schema streams took ~450 ms per token and the
# main thread sat at 100% of one core (2026-11-22). Needs cargo on the host.
LLG=${LLAMA_LLGUIDANCE:-OFF}
JOBS=${LLAMA_BUILD_JOBS:-$(nproc)}
NVCC=$(ls -d /usr/local/cuda-*/bin/nvcc 2>/dev/null | sort -V | tail -1)
{
  echo "commit $COMMIT, nvcc $NVCC, llguidance $LLG"
  [ -n "$NVCC" ] || { echo "no CUDA toolkit under /usr/local/cuda-*"; echo "EXIT=1"; exit 1; }
  rm -rf "$D.new" && git clone -q https://github.com/ggml-org/llama.cpp.git "$D.new" && cd "$D.new" && git checkout -q "$COMMIT" &&
  git log -1 --format='commit %h %cd' --date=short &&
  export PATH=$(dirname "$NVCC"):$PATH &&
  cmake -B build -DCMAKE_CUDA_COMPILER="$NVCC" -DCMAKE_BUILD_TYPE=Release -DGGML_CUDA=ON -DGGML_CUDA_FA=ON -DGGML_CUDA_GRAPHS=ON \
    -DGGML_VULKAN=ON -DGGML_NATIVE=ON -DBUILD_SHARED_LIBS=ON -DLLAMA_BUILD_HTML=OFF -DLLAMA_BUILD_TESTS=OFF \
    -DCMAKE_BUILD_RPATH_USE_ORIGIN=ON "-DLLAMA_LLGUIDANCE=$LLG" \
    "-DCMAKE_CUDA_ARCHITECTURES=75;86;89;120" &&
  # cargo >= 1.100 leaves llguidance.h out of target/release, where llama.cpp's
  # CMake looks for it: build the Rust part first and put the header there.
  { [ "$LLG" != ON ] || { cmake --build build -j"$JOBS" --target llguidance_ext &&
      cp build/llguidance/source/parser/llguidance.h build/llguidance/source/target/release/llguidance.h; }; } &&
  cmake --build build -j"$JOBS" --target llama-server llama-bench llama-batched-bench llama-fit-params &&
  # Swap in only a finished build: running routers keep the old files until restart.
  # $ORIGIN runpaths (above) keep the binaries working after the move; the CMake
  # cache does not survive it, so rebuild with this script, not incrementally.
  rm -rf "$D.old" && { [ ! -d "$D" ] || mv "$D" "$D.old"; } && mv "$D.new" "$D"
  echo "EXIT=$?"
} > "$D.build.log" 2>&1
