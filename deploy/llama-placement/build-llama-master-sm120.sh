#!/bin/bash
# Current upstream llama.cpp with Blackwell (sm_120) + Ada (sm_89) kernels for the CMP's 5090/4090.
# Same backend options as /root/llama.cpp-mixed; the web UI is not built (servers run --no-webui).
set -u
D=/root/llama.cpp-master
{
  rm -rf "$D" && git clone -q https://github.com/ggml-org/llama.cpp.git "$D" && cd "$D" && git log -1 --format='commit %h %cd' --date=short &&
  export PATH=/usr/local/cuda-13.0/bin:$PATH &&
  cmake -B build -DCMAKE_CUDA_COMPILER=/usr/local/cuda-13.0/bin/nvcc -DCMAKE_BUILD_TYPE=Release -DGGML_CUDA=ON -DGGML_CUDA_FA=ON -DGGML_CUDA_GRAPHS=ON \
    -DGGML_VULKAN=ON -DGGML_NATIVE=ON -DBUILD_SHARED_LIBS=ON -DLLAMA_BUILD_HTML=OFF -DLLAMA_BUILD_TESTS=OFF \
    "-DCMAKE_CUDA_ARCHITECTURES=75;86;89;120" &&
  cmake --build build -j6 --target llama-server llama-bench
  echo "EXIT=$?"
} > /root/llama.cpp-master.build.log 2>&1
