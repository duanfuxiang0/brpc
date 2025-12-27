# brpc io_uring 支持

本文档描述 brpc 中 io_uring 事件分发器的实现细节。

## 概述

brpc 支持使用 io_uring 作为事件分发后端，替代传统的 epoll。通过编译选项 `WITH_LIBURING=ON` 启用。

**核心特性**：
- **Proactor 模式**：单线程 Ring Owner 架构，所有 io_uring 操作由一个线程串行执行
- **Direct Ring Access**：在特定配置下（每个 tag 仅一个 pthread worker），可直接操作 ring，避免队列开销
- **Multishot Poll**：内核 5.13+ 支持，减少 poll 重复提交
- **运行时检测**：自动检测内核版本和 io_uring 可用性
- **优雅降级**：高级特性不可用时自动回退到基础模式

---

## 架构设计

### Ring Owner 单线程模型

```
┌─────────────────────────────────────────────────────────────────┐
│                    EventDispatcher (Ring Owner)                  │
├─────────────────────────────────────────────────────────────────┤
│                                                                  │
│  ┌──────────────┐    ┌─────────────────┐    ┌───────────────┐  │
│  │  工作线程 1   │───▶│                 │    │               │  │
│  └──────────────┘    │   MPSCQueue     │───▶│  io_uring     │  │
│  ┌──────────────┐    │   (UringOp)     │    │    Ring       │  │
│  │  工作线程 2   │───▶│                 │    │               │  │
│  └──────────────┘    └─────────────────┘    └───────┬───────┘  │
│  ┌──────────────┐              ▲                    │           │
│  │  工作线程 N   │──────────────┘                    │           │
│  └──────────────┘                                   ▼           │
│                              ┌──────────────────────────────┐   │
│                              │       Run() 事件循环          │   │
│                              │   1. DrainOpQueue()          │   │
│                              │   2. io_uring_submit()       │   │
│                              │   3. io_uring_wait_cqe()     │   │
│                              │   4. 处理 CQE，调用回调        │   │
│                              └──────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────┘
```

**设计理由**：
- `liburing` API 非线程安全，多线程并发访问需要外部同步
- 单线程模型避免锁竞争，简化实现，提高性能
- 外部线程通过 MPSC 队列提交操作请求，Ring Owner 线程串行执行

### Direct Ring Access 模式

当满足以下条件时，系统会自动启用 Direct Ring Access 模式：
- `task_group_ntags > 1`（多 tag 模式）
- `event_dispatcher_num == 1`（每个 tag 只有一个 dispatcher）

在此模式下，每个 EventDispatcher 只被一个 tag 的 bthread 访问，且这些 bthread 不能跨 pthread 迁移。因此可以直接操作 ring，无需通过队列和唤醒机制，显著降低延迟。

**两种模式对比**：

| 模式 | 操作方式 | 适用场景 | 性能特点 |
|------|---------|---------|---------|
| Queue 模式 | 通过 MPSC 队列提交操作，等待完成 | 通用场景 | 安全但有一定开销 |
| Direct 模式 | 直接操作 ring，无需队列 | 单 pthread worker  per tag | 低延迟，零队列开销 |

### user_data 编码方案

io_uring 的 CQE (Completion Queue Entry) 使用 64-bit `user_data` 标识操作来源。为了 O(1) 查找，我们直接将 `PollContext*` 指针存储在 `user_data` 中：

```
┌───────────────────────────────────────────────────────────────┐
│                    64-bit user_data                            │
├───────────────────────────────────────────────────────────────┤
│ Bit 0  │                 Bits 1-63                            │
│ (类型)  │            PollContext* (至少 8 字节对齐)            │
├─────────┼─────────────────────────────────────────────────────┤
│   0    │           Input Poll (POLLIN)                        │
│   1    │           Output Poll (POLLOUT)                      │
├─────────┴─────────────────────────────────────────────────────┤
│ 特殊值（高位全为 1，普通指针不会达到）：                        │
│   0xFFFFFFFFFFFFFFFF = WAKEUP (唤醒管道事件)                    │
│   0xFFFFFFFFFFFFFFFE = IGNORE (内部控制操作，如 poll_remove)     │
└───────────────────────────────────────────────────────────────┘
```

**优势**：
- O(1) 查找：直接从 `user_data` 提取 `PollContext*`，无需 map 查找
- 内存对齐：`PollContext` 在堆上分配，保证至少 8 字节对齐，bit 0 可用作类型标记

### Poll 模型

| 类型 | 模式 | 说明 |
|------|------|------|
| Input (POLLIN) | Multishot (5.13+) 或 Oneshot | 读事件，自动重新触发 |
| Output (POLLOUT) | Oneshot | 写事件，触发后需重新注册 |

---

## 文件结构

| 文件 | 说明 |
|------|------|
| `src/brpc/event_dispatcher.h` | 头文件，包含前向声明和成员变量 |
| `src/brpc/event_dispatcher.cpp` | 条件编译入口 |
| `src/brpc/event_dispatcher_iouring.cpp` | **核心实现**，所有 io_uring 相关代码 |
| `test/brpc_iouring_unittest.cpp` | 单元测试 |
| `CMakeLists.txt` | 编译配置，WITH_LIBURING 选项 |
| `config.h.in` | BRPC_WITH_LIBURING 宏定义 |

---

## 核心实现

### 数据结构

```cpp
// 操作类型
enum class UringOpType : uint8_t {
    ADD_POLL,       // AddConsumer: 添加 fd 的 POLLIN 监听
    ADD_OUTPUT,     // RegisterEvent: 添加 POLLOUT 监听
    REMOVE_OUTPUT,  // UnregisterEvent: 移除 POLLOUT 监听
    REMOVE_POLL,    // RemoveConsumer: 移除 fd 的所有监听
    STOP,           // 停止 dispatcher
};

// 操作完成通知（用于同步等待）
struct UringOpCompletion {
    butil::atomic<int> result{0};
    butil::atomic<bool> done{false};
};

// 操作请求
struct UringOp {
    UringOpType type;
    int fd;
    VRefId event_data_id;
    bool pollin;
    UringOpCompletion* completion;  // 可选，用于同步等待
};

// 每个 fd 的 Poll 状态（堆分配，指针存储在 user_data 中）
struct PollContext {
    int fd;                     // 文件描述符（用于重新注册 poll）
    IOEventDataId event_data_id;
    butil::atomic<int> refcount; // 未完成的 poll 计数（input + output）
    bool input_poll_active;      // POLLIN multishot 是否活跃
    bool output_poll_active;     // POLLOUT oneshot 是否活跃
    bool removed;                // 是否已被 RemoveConsumer 标记删除
};
```

**生命周期管理**：
- `PollContext` 在堆上分配，指针直接存储在 `user_data` 中
- 使用引用计数（`refcount`）跟踪未完成的 poll 操作
- 当 `RemoveConsumer` 被调用时，标记 `removed = true`，但不会立即删除
- 只有当 `refcount` 降为 0 时（所有未完成的 poll 都完成），才真正释放 `PollContext`
- 这确保了异步 CQE 到达时，`PollContext` 仍然有效
```

### 公开 API

```cpp
// 添加 fd 到事件循环，监听 POLLIN
int AddConsumer(IOEventDataId event_data_id, int fd);

// 注册 POLLOUT 事件（写就绪通知）
int RegisterEvent(IOEventDataId event_data_id, int fd, bool pollin);

// 取消 POLLOUT 事件
int UnregisterEvent(IOEventDataId event_data_id, int fd, bool pollin);

// 从事件循环移除 fd
int RemoveConsumer(int fd);
```

**API 行为**：
- **Queue 模式**：通过 MPSC 队列提交操作，等待 Ring Owner 线程处理完成后返回（同步）
- **Direct 模式**：直接操作 ring，立即返回（异步提交，低延迟）

### 事件循环 (Run)

```cpp
void EventDispatcher::Run() {
    // 注册 wakeup pipe 的 poll（multishot）
    io_uring_prep_poll_add(wakeup_sqe, _wakeup_fds[0], POLLIN);
    if (_use_multishot_poll) {
        wakeup_sqe->len = IORING_POLL_ADD_MULTI;
    }
    io_uring_submit(&_ring);
    
    while (!_stop) {
        // Queue 模式：处理待执行的操作
        if (!_direct_ring_access) {
            DrainOpQueue();
        }
        
        // 优化：先 peek 检查是否有 CQE，避免不必要的系统调用
        struct io_uring_cqe* cqe = nullptr;
        int peek_ret = io_uring_peek_cqe(&_ring, &cqe);
        
        if (peek_ret == -EAGAIN) {
            // 无 CQE，提交并等待至少一个 CQE
            io_uring_submit_and_wait(&_ring, 1);
        } else if (peek_ret == 0) {
            // 有 CQE，如果 eager_submit 或批量达到阈值，先提交 SQ
            if (FLAGS_iouring_eager_submit || 
                io_uring_sq_ready(&_ring) >= FLAGS_iouring_submit_batch) {
                io_uring_submit(&_ring);
            }
        }
        
        // 处理所有就绪的 CQE
        unsigned count = 0;
        io_uring_for_each_cqe(&_ring, head, cqe) {
            uint64_t user_data = io_uring_cqe_get_data64(cqe);
            int32_t res = cqe->res;
            uint32_t flags = cqe->flags;
            
            if (user_data == WAKEUP) {
                // 唤醒事件：清空 pipe，重新注册（如果不是 multishot 或 MORE 未设置）
                drain_wakeup_pipe();
                if (!_use_multishot_poll || !(flags & IORING_CQE_F_MORE)) {
                    resubmit_wakeup_poll();
                }
            } else if (user_data == IGNORE) {
                // 内部操作（poll_remove 的完成），忽略
            } else {
                // 用户事件：O(1) 提取 PollContext
                PollContext* ctx = ExtractPollContext(user_data);
                bool is_output = IsOutputPoll(user_data);
                
                // 判断 poll 是否真正完成（multishot 需要检查 MORE 标志）
                bool poll_done = is_output || res < 0 || !(flags & IORING_CQE_F_MORE);
                
                // 仅在 poll 完成时递减 refcount
                if (poll_done) {
                    ctx->refcount.fetch_sub(1);
                    // 如果已移除且 refcount 为 0，释放 ctx
                    if (ctx->removed && ctx->refcount.load() == 0) {
                        delete ctx;
                        continue;
                    }
                }
                
                // 处理事件并调用回调
                if (is_output) {
                    ctx->output_poll_active = false;  // Oneshot
                    CallOutputEventCallback(ctx->event_data_id, res, _thread_attr);
                } else {
                    CallInputEventCallback(ctx->event_data_id, res, _thread_attr);
                    // 非 multishot 或 poll 完成时重新提交
                    if (poll_done && ctx->input_poll_active) {
                        SubmitInputPoll(ctx);
                    }
                }
            }
            ++count;
        }
        io_uring_cq_advance(&_ring, count);
        
        // Queue 模式：处理可能新增的操作
        if (!_direct_ring_access) {
            DrainOpQueue();
        }
    }
}
```

---

## 配置选项

### 编译选项

```bash
# 启用 io_uring（默认开启）
cmake -DWITH_LIBURING=ON ..

# 禁用 io_uring（使用 epoll）
cmake -DWITH_LIBURING=OFF ..
```

### 运行时 GFlags

| Flag | 默认值 | 说明 |
|------|--------|------|
| `iouring_eager_submit` | true | 立即提交 SQE，适合低延迟场景 |
| `iouring_submit_batch` | 8 | 非 eager 模式下的批量提交阈值 |
| `iouring_queue_depth` | 4096 | 提交/完成队列深度 |
| `iouring_sqpoll` | false | 启用 SQPOLL 模式（内核线程轮询） |
| `iouring_sqpoll_idle_ms` | 1000 | SQPOLL 空闲超时时间 |
| `iouring_setup_coop_taskrun` | true | 启用 COOP_TASKRUN (5.19+) |
| `iouring_setup_defer_taskrun` | true | 启用 DEFER_TASKRUN（延迟任务运行） |
| `iouring_try_raise_memlock` | false | 尝试提升 RLIMIT_MEMLOCK |

---

## 内核版本要求

| 特性 | 最低内核版本 | 说明 |
|------|-------------|------|
| io_uring 基础 | 5.1 | 基本 poll_add 支持 |
| SQPOLL | 5.10 | 内核线程轮询 SQ |
| Multishot Poll | 5.13 | 单次注册多次触发 |
| COOP_TASKRUN | 5.19 | 协作式任务运行 |
| DEFER_TASKRUN | 5.11+ | 延迟任务运行（内核支持情况不同，会自动回退） |

### 运行时检测

```cpp
// 检测内核版本
static int GetKernelVersion() {
    struct utsname un;
    uname(&un);
    int major, minor;
    sscanf(un.release, "%d.%d", &major, &minor);
    return major * 100 + minor;  // e.g., 5.15 -> 515
}

// 检测 io_uring 可用性
static bool CheckIoUringAvailability() {
    if (GetKernelVersion() < 501) return false;
    
    struct io_uring test_ring;
    int ret = io_uring_queue_init(256, &test_ring, 0);
    if (ret < 0) return false;
    io_uring_queue_exit(&test_ring);
    return true;
}
```

---

## 初始化流程

```cpp
bool SetupUring(struct io_uring* ring) {
    // 1. 检测可用性
    if (!CheckIoUringAvailability()) {
        LOG(FATAL) << "io_uring not available";
        return false;
    }
    
    // 2. 构建参数
    struct io_uring_params params = {};
    
    // SQPOLL 模式（可选）
    if (FLAGS_iouring_sqpoll && kernel_ver >= 510) {
        params.flags |= IORING_SETUP_SQPOLL;
        params.sq_thread_idle = FLAGS_iouring_sqpoll_idle_ms;
    }
    
    // COOP_TASKRUN（可选，与 SQPOLL 互斥）
    if (FLAGS_iouring_setup_coop_taskrun && kernel_ver >= 519) {
        if (!(params.flags & IORING_SETUP_SQPOLL)) {
            params.flags |= IORING_SETUP_COOP_TASKRUN;
        }
    }
    
    // DEFER_TASKRUN（可选，内核支持情况不同，会自动回退）
    if (FLAGS_iouring_setup_defer_taskrun) {
        params.flags |= IORING_SETUP_DEFER_TASKRUN;
    }
    
    // 3. 初始化（带优雅降级）
retry:
    int ret = io_uring_queue_init_params(queue_size, ring, &params);
    
    if (ret == -ENOMEM && kernel_ver < 511) {
        // 旧内核可能需要提升 RLIMIT_MEMLOCK
        if (TryRaiseMemlock()) goto retry;
    }
    
    if (ret == -EINVAL) {
        // 逐个移除高级特性重试（按优先级从低到高）
        if (params.flags & IORING_SETUP_DEFER_TASKRUN) {
            params.flags &= ~IORING_SETUP_DEFER_TASKRUN;
            goto retry;
        }
        if (params.flags & IORING_SETUP_COOP_TASKRUN) {
            params.flags &= ~IORING_SETUP_COOP_TASKRUN;
            goto retry;
        }
        if (params.flags & IORING_SETUP_SQPOLL) {
            params.flags &= ~IORING_SETUP_SQPOLL;
            goto retry;
        }
        // 最终回退到基础初始化
        ret = io_uring_queue_init(queue_size, ring, 0);
    }
    
    return ret >= 0;
}
```

---

## 使用示例

### 编译

```bash
# Ubuntu/Debian
sudo apt-get install liburing-dev

# 编译 brpc
mkdir build && cd build
cmake -DWITH_LIBURING=ON -DBUILD_UNIT_TESTS=ON ..
make -j$(nproc)
```

### 运行

```bash
# 使用默认配置
./your_brpc_server

# 启用 SQPOLL 模式（需要 CAP_SYS_NICE）
./your_brpc_server --iouring_sqpoll=true

# 调整队列深度
./your_brpc_server --iouring_queue_depth=8192
```

### 验证

```bash
# 运行单元测试
./test/brpc_iouring_unittest

# 查看日志确认 io_uring 初始化
# 应看到类似：
# io_uring initialized successfully (fd=..., queue_size=4096, ...)
```

---

## 与 epoll 对比

| 特性 | epoll | io_uring |
|------|-------|----------|
| 系统调用 | 每次事件需要 epoll_wait | 批量提交，减少系统调用 |
| 事件通知 | 边缘/水平触发 | Multishot 减少重复注册 |
| 线程模型 | 可多线程 | 单线程 Ring Owner（Direct 模式可零队列开销） |
| 写就绪 | EPOLLOUT | POLLOUT oneshot |
| 内核要求 | 2.6+ | 5.1+ |
| 性能优化 | 标准模式 | Direct Ring Access、Multishot、COOP_TASKRUN 等 |

---

## 已知限制

1. **内核版本**：需要 5.1+ 内核，老系统不支持
2. **SQPOLL 权限**：需要 CAP_SYS_NICE 或 root 权限
3. **Direct Ring Access 模式**：仅在特定配置下启用（`task_group_ntags > 1` 且 `event_dispatcher_num == 1`）

---

## 参考

- [liburing 官方仓库](https://github.com/axboe/liburing)
- [io_uring 内核文档](https://kernel.org/doc/html/latest/io_uring/index.html)
- [PhotonLibOS io_uring 最佳实践](https://github.com/alibaba/PhotonLibOS)
