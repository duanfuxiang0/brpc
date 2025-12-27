#!/bin/bash
#
# brpc epoll vs io_uring 压测对比脚本
# 用法: ./bench_compare.sh [QPS] [DURATION] [THREADS]
#
# 示例:
#   ./bench_compare.sh              # 默认: 5000 QPS, 10秒, 4线程
#   ./bench_compare.sh 10000        # 10000 QPS
#   ./bench_compare.sh 5000 30 8    # 5000 QPS, 30秒, 8线程
#

set -e

# 参数配置
QPS=${1:-50000}
DURATION=${2:-10}
THREADS=${3:-4}
PORT=18005
TIMEOUT_MS=1000

# 颜色输出
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

BRPC_ROOT="$(cd "$(dirname "$0")" && pwd)"
EXAMPLE_DIR="${BRPC_ROOT}/example/parallel_echo_c++"
BUILD_EPOLL="${BRPC_ROOT}/build-no-uring"
BUILD_IOURING="${BRPC_ROOT}/build-iouring"
RESULTS_DIR="${BRPC_ROOT}/bench_results"

echo -e "${BLUE}======================================${NC}"
echo -e "${BLUE}  brpc epoll vs io_uring 压测对比${NC}"
echo -e "${BLUE}======================================${NC}"
echo ""
NCPU=4
# 使用相同配置: task_group_ntags=NCPU, bthread_concurrency=NCPU, event_dispatcher_num=1
# 这样 io_uring 会自动启用 direct ring access 模式
SERVER_FLAGS="--task_group_ntags=${NCPU} --bthread_concurrency=${NCPU} --event_dispatcher_num=1"

echo -e "配置: QPS=${GREEN}${QPS}${NC}, 时长=${GREEN}${DURATION}s${NC}, 线程=${GREEN}${THREADS}${NC}"
echo -e "服务器: ${GREEN}${SERVER_FLAGS}${NC}"
echo ""

# 创建结果目录
mkdir -p "${RESULTS_DIR}"

# 清理函数
cleanup() {
    echo -e "\n${YELLOW}清理进程...${NC}"
    pkill -9 -f "echo_server_epoll" 2>/dev/null || true
    pkill -9 -f "echo_server_iouring" 2>/dev/null || true
    sleep 1
}
trap cleanup EXIT

#######################################
# 步骤1: 构建 epoll 版本
#######################################
build_epoll() {
    echo -e "${BLUE}[1/4] 构建 epoll 版本...${NC}"
    
    # 构建 brpc 库
    if [ ! -d "${BUILD_EPOLL}" ]; then
        echo "  配置 cmake..."
        cmake -B "${BUILD_EPOLL}" \
            -DCMAKE_BUILD_TYPE=Release \
            -DWITH_LIBURING=OFF \
            "${BRPC_ROOT}" > /dev/null 2>&1
    fi
    
    echo "  编译 brpc..."
    cmake --build "${BUILD_EPOLL}" --target brpc-static -j$(nproc) > /dev/null 2>&1
    cmake --build "${BUILD_EPOLL}" --target rpc_press -j$(nproc) > /dev/null 2>&1
    
    # 编译 echo_server (epoll)
    echo "  编译 echo_server_epoll..."
    cd "${EXAMPLE_DIR}"
    protoc --cpp_out=. echo.proto 2>/dev/null || true
    
    g++ -std=c++0x -O2 -DNDEBUG \
        -I"${BUILD_EPOLL}/output/include" \
        -c echo.pb.cc -o echo_epoll.pb.o
    
    g++ -std=c++0x -O2 -DNDEBUG \
        -I"${BUILD_EPOLL}/output/include" \
        -c server.cpp -o server_epoll.o
    
    g++ -L"${BUILD_EPOLL}/output/lib" \
        echo_epoll.pb.o server_epoll.o \
        -Wl,-Bstatic -lbrpc -lgflags -lprotobuf -lleveldb -lsnappy \
        -Wl,-Bdynamic -lpthread -lssl -lcrypto -ldl -lz \
        -o echo_server_epoll
    
    echo -e "  ${GREEN}✓${NC} epoll 版本构建完成"
}

#######################################
# 步骤2: 构建 io_uring 版本
#######################################
build_iouring() {
    echo -e "${BLUE}[2/4] 构建 io_uring 版本...${NC}"
    
    # 构建 brpc 库
    if [ ! -d "${BUILD_IOURING}" ]; then
        echo "  配置 cmake..."
        cmake -B "${BUILD_IOURING}" \
            -DCMAKE_BUILD_TYPE=Release \
            -DWITH_LIBURING=ON \
            "${BRPC_ROOT}" > /dev/null 2>&1
    fi
    
    echo "  编译 brpc..."
    cmake --build "${BUILD_IOURING}" --target brpc-static -j$(nproc) > /dev/null 2>&1
    
    # 编译 echo_server (io_uring)
    echo "  编译 echo_server_iouring..."
    cd "${EXAMPLE_DIR}"
    
    g++ -std=c++0x -O2 -DNDEBUG \
        -I"${BUILD_IOURING}/output/include" \
        -c echo.pb.cc -o echo_iouring.pb.o
    
    g++ -std=c++0x -O2 -DNDEBUG \
        -I"${BUILD_IOURING}/output/include" \
        -c server.cpp -o server_iouring.o
    
    g++ -L"${BUILD_IOURING}/output/lib" \
        echo_iouring.pb.o server_iouring.o \
        -Wl,--whole-archive -Wl,-Bstatic -lbrpc \
        -Wl,--no-whole-archive -lgflags -lprotobuf -lleveldb -lsnappy \
        -Wl,-Bdynamic -lpthread -lssl -lcrypto -ldl -lz -luring \
        -o echo_server_iouring
    
    echo -e "  ${GREEN}✓${NC} io_uring 版本构建完成"
}

#######################################
# 运行压测
#######################################
run_benchmark() {
    local server_bin=$1
    local name=$2
    local extra_flags=$3
    local log_file="${RESULTS_DIR}/${name}_$(date +%Y%m%d_%H%M%S).log"
    local server_log="${RESULTS_DIR}/${name}_server_$(date +%Y%m%d_%H%M%S).log"
    
    echo -e "  启动 ${name} 服务器..."
    
    # 停止旧服务器
    pkill -9 -f "echo_server" 2>/dev/null || true
    sleep 1
    
    # 启动服务器 (日志保存到 server_log)
    "${server_bin}" --port=${PORT} --idle_timeout_s=-1 ${extra_flags} > "${server_log}" 2>&1 &
    echo -e "  服务器日志: ${server_log}"
    local server_pid=$!
    sleep 2
    
    if ! kill -0 $server_pid 2>/dev/null; then
        echo -e "  ${RED}✗${NC} 服务器启动失败"
        return 1
    fi
    
    echo -e "  运行压测 (QPS=${QPS}, ${DURATION}s)..."
    
    # 运行压测
    "${BUILD_EPOLL}/output/bin/rpc_press" \
        -proto="${EXAMPLE_DIR}/echo.proto" \
        -method=example.EchoService.Echo \
        -server=127.0.0.1:${PORT} \
        -input='{"value":123}' \
        -protocol=baidu_std \
        -connection_type=pooled \
        -timeout_ms=${TIMEOUT_MS} \
        -thread_num=${THREADS} \
        -qps=${QPS} \
        -duration=${DURATION} > "${log_file}" 2>&1
    
    # 停止服务器
    kill $server_pid 2>/dev/null || true
    wait $server_pid 2>/dev/null || true
    
    echo -e "  ${GREEN}✓${NC} 完成"
    
    # 返回日志文件路径
    LAST_LOG_FILE="${log_file}"
}

#######################################
# 解析结果
#######################################
parse_results() {
    local log_file=$1
    
    # 提取最后一个 Latency 块的数据
    local avg=$(grep -E "^\s+avg\s+" "${log_file}" | tail -1 | awk '{print $2}')
    local p50=$(grep -E "^\s+50%\s+" "${log_file}" | tail -1 | awk '{print $2}')
    local p99=$(grep -E "^\s+99%\s+" "${log_file}" | tail -1 | awk '{print $2}')
    local p9999=$(grep -E "^\s+99\.99%\s+" "${log_file}" | tail -1 | awk '{print $2}')
    local max=$(grep -E "^\s+max\s+" "${log_file}" | tail -1 | awk '{print $2}')
    local total=$(grep "total_sent:" "${log_file}" | tail -1 | grep -oP 'total_sent:\K\d+' || echo "0")
    local errors=$(grep "total_error:" "${log_file}" | tail -1 | grep -oP 'total_error:\K\d+' || echo "0")
    
    echo "${avg:-0} ${p50:-0} ${p99:-0} ${p9999:-0} ${max:-0} ${total:-0} ${errors:-0}"
}

#######################################
# 打印对比表格
#######################################
print_comparison() {
    local epoll_results=($1)
    local iouring_results=($2)
    
    local epoll_avg=${epoll_results[0]}
    local epoll_p50=${epoll_results[1]}
    local epoll_p99=${epoll_results[2]}
    local epoll_p9999=${epoll_results[3]}
    local epoll_max=${epoll_results[4]}
    local epoll_total=${epoll_results[5]}
    local epoll_errors=${epoll_results[6]}
    
    local iouring_avg=${iouring_results[0]}
    local iouring_p50=${iouring_results[1]}
    local iouring_p99=${iouring_results[2]}
    local iouring_p9999=${iouring_results[3]}
    local iouring_max=${iouring_results[4]}
    local iouring_total=${iouring_results[5]}
    local iouring_errors=${iouring_results[6]}
    
    # 计算差异百分比
    calc_diff() {
        local a=$1
        local b=$2
        if [ "$b" = "0" ] || [ "$a" = "0" ]; then
            echo "-"
        else
            local diff=$(awk "BEGIN {printf \"%.1f\", ($b - $a) * 100 / $a}")
            if (( $(echo "$diff > 0" | bc -l 2>/dev/null || echo 0) )); then
                echo "+${diff}%"
            else
                echo "${diff}%"
            fi
        fi
    }
    
    echo ""
    echo -e "${BLUE}============================================================${NC}"
    echo -e "${BLUE}                    压测结果对比${NC}"
    echo -e "${BLUE}============================================================${NC}"
    echo ""
    echo -e "测试参数: QPS=${GREEN}${QPS}${NC}, 时长=${GREEN}${DURATION}s${NC}, 线程=${GREEN}${THREADS}${NC}"
    echo ""
    printf "%-15s %12s %12s %12s\n" "指标" "epoll" "io_uring" "差异"
    printf "%-15s %12s %12s %12s\n" "---------------" "------------" "------------" "------------"
    printf "%-15s %12s %12s %12s\n" "请求数" "${epoll_total}" "${iouring_total}" "-"
    printf "%-15s %12s %12s %12s\n" "错误数" "${epoll_errors}" "${iouring_errors}" "-"
    printf "%-15s %10sus %10sus %12s\n" "平均延迟" "${epoll_avg}" "${iouring_avg}" "$(calc_diff $epoll_avg $iouring_avg)"
    printf "%-15s %10sus %10sus %12s\n" "P50 延迟" "${epoll_p50}" "${iouring_p50}" "$(calc_diff $epoll_p50 $iouring_p50)"
    printf "%-15s %10sus %10sus %12s\n" "P99 延迟" "${epoll_p99}" "${iouring_p99}" "$(calc_diff $epoll_p99 $iouring_p99)"
    printf "%-15s %10sus %10sus %12s\n" "P99.99 延迟" "${epoll_p9999}" "${iouring_p9999}" "$(calc_diff $epoll_p9999 $iouring_p9999)"
    printf "%-15s %10sus %10sus %12s\n" "最大延迟" "${epoll_max}" "${iouring_max}" "$(calc_diff $epoll_max $iouring_max)"
    echo ""
    
    # 保存结果到文件
    local result_file="${RESULTS_DIR}/comparison_$(date +%Y%m%d_%H%M%S).txt"
    {
        echo "brpc epoll vs io_uring 压测对比"
        echo "================================"
        echo "时间: $(date)"
        echo "参数: QPS=${QPS}, 时长=${DURATION}s, 线程=${THREADS}"
        echo "服务器: ${SERVER_FLAGS}"
        echo ""
        printf "%-15s %12s %12s\n" "指标" "epoll" "io_uring"
        printf "%-15s %12s %12s\n" "---------------" "------------" "------------"
        printf "%-15s %12s %12s\n" "请求数" "${epoll_total}" "${iouring_total}"
        printf "%-15s %12s %12s\n" "错误数" "${epoll_errors}" "${iouring_errors}"
        printf "%-15s %10sus %10sus\n" "平均延迟" "${epoll_avg}" "${iouring_avg}"
        printf "%-15s %10sus %10sus\n" "P50 延迟" "${epoll_p50}" "${iouring_p50}"
        printf "%-15s %10sus %10sus\n" "P99 延迟" "${epoll_p99}" "${iouring_p99}"
        printf "%-15s %10sus %10sus\n" "P99.99 延迟" "${epoll_p9999}" "${iouring_p9999}"
        printf "%-15s %10sus %10sus\n" "最大延迟" "${epoll_max}" "${iouring_max}"
    } > "${result_file}"
    
    echo -e "结果已保存到: ${GREEN}${result_file}${NC}"
}

#######################################
# 主流程
#######################################
main() {
    cd "${BRPC_ROOT}"
    
    # 构建
    build_epoll
    build_iouring
    
    # 压测 epoll
    echo -e "\n${BLUE}[3/4] 压测 epoll 版本...${NC}"
    run_benchmark "${EXAMPLE_DIR}/echo_server_epoll" "epoll" "${SERVER_FLAGS}"
    local epoll_log="${LAST_LOG_FILE}"
    local epoll_results=$(parse_results "${epoll_log}")
    
    # 压测 io_uring (相同配置，自动启用 direct ring access)
    echo -e "\n${BLUE}[4/4] 压测 io_uring 版本...${NC}"
    run_benchmark "${EXAMPLE_DIR}/echo_server_iouring" "iouring" "${SERVER_FLAGS}"
    local iouring_log="${LAST_LOG_FILE}"
    local iouring_results=$(parse_results "${iouring_log}")
    
    # 打印对比结果
    print_comparison "${epoll_results}" "${iouring_results}"
    
    echo ""
    echo -e "详细日志:"
    echo -e "  epoll:    ${GREEN}${epoll_log}${NC}"
    echo -e "  io_uring: ${GREEN}${iouring_log}${NC}"
}

main "$@"
