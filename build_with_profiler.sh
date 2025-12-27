#!/bin/bash
#
# 构建启用 CPU Profiler 的 echo_server
# 根据 https://github.com/apache/brpc/blob/master/docs/cn/cpu_profiler.md
#

set -e

BRPC_ROOT="$(cd "$(dirname "$0")" && pwd)"
EXAMPLE_DIR="${BRPC_ROOT}/example/parallel_echo_c++"
BUILD_IOURING="${BRPC_ROOT}/build-iouring"
BUILD_EPOLL="${BRPC_ROOT}/build-no-uring"

echo "=============================================="
echo "  构建启用 CPU Profiler 的 echo_server"
echo "=============================================="
echo ""

# 检查 tcmalloc
if [ ! -f /usr/lib/x86_64-linux-gnu/libtcmalloc_and_profiler.a ]; then
    echo "错误: libtcmalloc_and_profiler.a 未找到"
    echo "请安装: sudo apt-get install libgoogle-perftools-dev"
    exit 1
fi

echo "✓ libtcmalloc_and_profiler.a 已找到"
echo ""

#######################################
# 构建 io_uring 版本 (带 CPU Profiler)
#######################################
echo "[1/2] 构建 io_uring 版本 (带 CPU Profiler)..."

# 确保 brpc 库已构建
if [ ! -d "${BUILD_IOURING}" ]; then
    echo "  配置 cmake..."
    cmake -B "${BUILD_IOURING}" \
        -DCMAKE_BUILD_TYPE=Release \
        -DWITH_LIBURING=ON \
        "${BRPC_ROOT}" > /dev/null 2>&1
fi

echo "  编译 brpc..."
cmake --build "${BUILD_IOURING}" --target brpc-static -j$(nproc) > /dev/null 2>&1

cd "${EXAMPLE_DIR}"

# 生成 protobuf 文件
protoc --cpp_out=. echo.proto 2>/dev/null || true

# 编译 echo.pb.cc (带 BRPC_ENABLE_CPU_PROFILER)
echo "  编译 echo.pb.cc..."
g++ -std=c++0x -O2 -DNDEBUG \
    -DBRPC_ENABLE_CPU_PROFILER \
    -fno-omit-frame-pointer \
    -I"${BUILD_IOURING}/output/include" \
    -c echo.pb.cc -o echo_iouring_profiler.pb.o

# 编译 server.cpp (带 BRPC_ENABLE_CPU_PROFILER)
echo "  编译 server.cpp..."
g++ -std=c++0x -O2 -DNDEBUG \
    -DBRPC_ENABLE_CPU_PROFILER \
    -fno-omit-frame-pointer \
    -I"${BUILD_IOURING}/output/include" \
    -c server.cpp -o server_iouring_profiler.o

# 链接 (包含 tcmalloc_and_profiler)
echo "  链接..."
g++ -fno-omit-frame-pointer \
    -L"${BUILD_IOURING}/output/lib" \
    echo_iouring_profiler.pb.o server_iouring_profiler.o \
    -Wl,--whole-archive -Wl,-Bstatic -lbrpc \
    -Wl,--no-whole-archive -lgflags -lprotobuf -lleveldb -lsnappy \
    -Wl,-Bdynamic -lpthread -lssl -lcrypto -ldl -lz -luring \
    -ltcmalloc_and_profiler \
    -o echo_server_iouring_profiler

echo "✓ io_uring 版本 (带 CPU Profiler) 构建完成"
echo ""

#######################################
# 构建 epoll 版本 (带 CPU Profiler)
#######################################
echo "[2/2] 构建 epoll 版本 (带 CPU Profiler)..."

# 确保 brpc 库已构建
if [ ! -d "${BUILD_EPOLL}" ]; then
    echo "  配置 cmake..."
    cmake -B "${BUILD_EPOLL}" \
        -DCMAKE_BUILD_TYPE=Release \
        -DWITH_LIBURING=OFF \
        "${BRPC_ROOT}" > /dev/null 2>&1
fi

echo "  编译 brpc..."
cmake --build "${BUILD_EPOLL}" --target brpc-static -j$(nproc) > /dev/null 2>&1

cd "${EXAMPLE_DIR}"

# 编译 echo.pb.cc (带 BRPC_ENABLE_CPU_PROFILER)
echo "  编译 echo.pb.cc..."
g++ -std=c++0x -O2 -DNDEBUG \
    -DBRPC_ENABLE_CPU_PROFILER \
    -fno-omit-frame-pointer \
    -I"${BUILD_EPOLL}/output/include" \
    -c echo.pb.cc -o echo_epoll_profiler.pb.o

# 编译 server.cpp (带 BRPC_ENABLE_CPU_PROFILER)
echo "  编译 server.cpp..."
g++ -std=c++0x -O2 -DNDEBUG \
    -DBRPC_ENABLE_CPU_PROFILER \
    -fno-omit-frame-pointer \
    -I"${BUILD_EPOLL}/output/include" \
    -c server.cpp -o server_epoll_profiler.o

# 链接 (包含 tcmalloc_and_profiler)
echo "  链接..."
g++ -fno-omit-frame-pointer \
    -L"${BUILD_EPOLL}/output/lib" \
    echo_epoll_profiler.pb.o server_epoll_profiler.o \
    -Wl,-Bstatic -lbrpc -lgflags -lprotobuf -lleveldb -lsnappy \
    -Wl,-Bdynamic -lpthread -lssl -lcrypto -ldl -lz \
    -ltcmalloc_and_profiler \
    -o echo_server_epoll_profiler

echo "✓ epoll 版本 (带 CPU Profiler) 构建完成"
echo ""

echo "=============================================="
echo "  构建完成!"
echo "=============================================="
echo ""
echo "生成的可执行文件:"
echo "  - ${EXAMPLE_DIR}/echo_server_iouring_profiler"
echo "  - ${EXAMPLE_DIR}/echo_server_epoll_profiler"
echo ""
echo "使用方法:"
echo "  1. 启动服务器:"
echo "     cd ${EXAMPLE_DIR}"
echo "     ./echo_server_iouring_profiler --port=18005"
echo ""
echo "  2. 访问 CPU Profiler:"
echo "     浏览器打开: http://localhost:18005/hotspots/cpu"
echo "     或使用 pprof: tools/pprof --text localhost:18005 --seconds=10"
echo ""
echo "  3. 运行压测时采集 CPU profile:"
echo "     curl 'http://localhost:18005/hotspots/cpu?seconds=10'"
echo ""

