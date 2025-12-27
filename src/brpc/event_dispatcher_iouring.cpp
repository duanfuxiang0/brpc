// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#if BRPC_WITH_LIBURING
#include <sys/utsname.h>
#include <sys/resource.h>
#include <unistd.h>
#include <poll.h>
#include <errno.h>
#include <cstdint>
#include <unordered_map>
#include <liburing.h>
#include "butil/fd_utility.h"
#include "butil/logging.h"
#include "butil/time.h"
#include "butil/atomicops.h"
#include "butil/containers/mpsc_queue.h"
#include "bvar/latency_recorder.h"
#include "bthread/types.h"
#include "bthread/bthread.h"
#include "bthread/unstable.h"
#include "brpc/versioned_ref_with_id.h"
#include "brpc/event_dispatcher.h"

// External flags for detecting direct ring access mode
DECLARE_int32(task_group_ntags);
DECLARE_int32(event_dispatcher_num);

// ============================================================================
// io_uring configuration flags
// ============================================================================

DEFINE_bool(iouring_eager_submit, true,
            "Submit io_uring requests immediately instead of batching. "
            "Set to true for low-latency scenarios, false for high-throughput.");

DEFINE_int32(iouring_submit_batch, 8,
             "When iouring_eager_submit is false, submit SQEs in batches. "
             "If SQEs ready to submit reaches this threshold, submit without waiting.");

DEFINE_int32(iouring_queue_depth, 4096,
             "Queue depth for io_uring submission/completion rings. "
             "Higher values allow more concurrent operations but use more memory.");

DEFINE_bool(iouring_sqpoll, false,
            "Enable SQPOLL mode where a kernel thread polls the submission queue. "
            "Reduces syscall overhead but uses more CPU. Requires CAP_SYS_NICE.");

DEFINE_int32(iouring_sqpoll_idle_ms, 1000,
             "SQPOLL thread idle timeout in milliseconds before sleeping. "
             "Only effective when iouring_sqpoll is true.");

DEFINE_bool(iouring_setup_coop_taskrun, true,
            "Enable COOP_TASKRUN for cooperative task running (kernel 5.19+). "
            "Reduces interrupt overhead when processing completions.");

DEFINE_bool(iouring_setup_defer_taskrun, true,
            "Enable DEFER_TASKRUN to defer running task work until getevents "
            "(kernel support varies; will auto-fallback if unsupported).");

DEFINE_bool(iouring_try_raise_memlock, false,
            "Try to raise RLIMIT_MEMLOCK if io_uring init fails with ENOMEM. "
            "Only effective on kernels < 5.11. May require CAP_SYS_RESOURCE.");

extern bvar::LatencyRecorder* g_edisp_read_lantency;
extern bvar::LatencyRecorder* g_edisp_write_lantency;

namespace brpc {

// ============================================================================
// io_uring types and data structures (implementation details)
// ============================================================================

// Operation types for io_uring dispatcher
// All ring operations are serialized through the owner thread
enum class UringOpType : uint8_t {
    ADD_POLL,       // AddConsumer: add poll(POLLIN) for fd
    ADD_OUTPUT,     // RegisterEvent: add poll(POLLOUT), optionally with POLLIN
    REMOVE_OUTPUT,  // UnregisterEvent: remove poll(POLLOUT), optionally keep POLLIN
    REMOVE_POLL,    // RemoveConsumer: remove all poll for fd
    STOP,           // Stop the dispatcher
};

// Completion notification for synchronous waiting
struct UringOpCompletion {
    butil::atomic<int> result{0};     // Operation result (0 on success, errno on failure)
    butil::atomic<bool> done{false};  // Whether operation is completed
};

// io_uring operation request
// External threads create UringOp and enqueue to the dispatcher
struct UringOp {
    UringOpType type;
    int fd;
    VRefId event_data_id;
    bool pollin;                      // For ADD_OUTPUT/REMOVE_OUTPUT: whether to include POLLIN
    UringOpCompletion* completion;    // Optional: for synchronous waiting
};

// user_data encoding for io_uring CQE
// We use special sentinel values to distinguish different types of completions
enum class UringUserDataType : uint64_t {
    // Sentinel value for wakeup events
    WAKEUP = 0xFFFFFFFFFFFFFFFFULL,
    // Sentinel value for internal control operations (e.g., poll_remove)
    // CQE with this user_data should be ignored
    IGNORE = 0xFFFFFFFFFFFFFFFEULL,
};

// Poll context for tracking active polls per fd
// Allocated on heap and pointer stored directly in io_uring user_data.
// Reference counted to handle async CQE arrivals after RemoveConsumer.
struct PollContext {
    int fd;                     // File descriptor (needed for re-registering poll)
    IOEventDataId event_data_id;
    butil::atomic<int> refcount{0};  // Outstanding poll count (input + output)
    bool input_poll_active;     // Whether POLLIN multishot is active
    bool output_poll_active;    // Whether POLLOUT oneshot is active
    bool removed;               // Set by RemoveConsumer, ctx freed when refcount hits 0
};

// Wrapper class for MPSC queue (hides implementation from header)
class UringOpQueue {
public:
    void Enqueue(const UringOp& op) { _queue.Enqueue(op); }
    void Enqueue(UringOp&& op) { _queue.Enqueue(std::move(op)); }
    bool Dequeue(UringOp& op) { return _queue.Dequeue(op); }
private:
    butil::MPSCQueue<UringOp> _queue;
};

// Wrapper class for poll context map (hides implementation from header)
// Now stores PollContext* pointers for direct embedding in user_data.
class UringPollContextMap {
public:
    ~UringPollContextMap() {
        for (auto& pair : _map) {
            delete pair.second;
        }
    }
    
    PollContext* Find(int fd) {
        auto it = _map.find(fd);
        return it != _map.end() ? it->second : nullptr;
    }
    
    // Create new context for fd
    PollContext* Create(int fd, IOEventDataId event_data_id) {
        PollContext* ctx = new PollContext();
        ctx->fd = fd;
        ctx->event_data_id = event_data_id;
        ctx->refcount.store(0, butil::memory_order_relaxed);
        ctx->input_poll_active = false;
        ctx->output_poll_active = false;
        ctx->removed = false;
        _map[fd] = ctx;
        return ctx;
    }
    
    // Remove fd from map but don't delete ctx yet (caller handles lifecycle)
    PollContext* Remove(int fd) {
        auto it = _map.find(fd);
        if (it == _map.end()) {
            return nullptr;
        }
        PollContext* ctx = it->second;
        _map.erase(it);
        return ctx;
    }
    
private:
    std::unordered_map<int, PollContext*> _map;
};

// ============================================================================
// user_data encoding scheme for io_uring
// ============================================================================
//
// We use 64-bit user_data to identify the source of CQE:
//
// Special values (top bits set):
//   - WAKEUP (0xFFFFFFFFFFFFFFFF): wakeup pipe events
//   - IGNORE (0xFFFFFFFFFFFFFFFE): internal control ops (poll_remove itself)
//
// Poll events:
//   - Store PollContext* pointer directly (heap-allocated, at least 8-byte aligned)
//   - Use bit 0 as tag: 0 = input poll, 1 = output poll
//   - Bits 1-2 are also available but unused
//
// This allows O(1) lookup of PollContext from CQE, eliminating map scans.

static constexpr uint64_t kOutputPollTag = 1ULL;

static inline uint64_t MakeInputUserData(PollContext* ctx) {
    return reinterpret_cast<uint64_t>(ctx);  // bit 0 = 0
}

static inline uint64_t MakeOutputUserData(PollContext* ctx) {
    return reinterpret_cast<uint64_t>(ctx) | kOutputPollTag;  // bit 0 = 1
}

static inline bool IsOutputPoll(uint64_t user_data) {
    return (user_data & kOutputPollTag) != 0;
}

static inline PollContext* ExtractPollContext(uint64_t user_data) {
    return reinterpret_cast<PollContext*>(user_data & ~kOutputPollTag);
}

static inline bool IsSpecialUserData(uint64_t user_data) {
    // Both WAKEUP and IGNORE have high bits set, regular pointers don't
    return user_data >= static_cast<uint64_t>(UringUserDataType::IGNORE);
}

// ============================================================================
// Kernel version detection
// ============================================================================

// Get kernel version as major * 100 + minor
// e.g., kernel 5.10 returns 510, kernel 6.2 returns 602
static int GetKernelVersion() {
    struct utsname un;
    if (uname(&un) != 0) {
        PLOG(WARNING) << "Failed to get kernel version";
        return 0;
    }
    
    int major, minor;
    if (sscanf(un.release, "%d.%d", &major, &minor) != 2) {
        LOG(WARNING) << "Failed to parse kernel version: " << un.release;
        return 0;
    }
    
    return major * 100 + minor;
}

// Check if io_uring is available on this system
static bool CheckIoUringAvailability() {
    // Check kernel version (io_uring requires 5.1+)
    int kernel_ver = GetKernelVersion();
    if (kernel_ver < 501) {
        LOG(WARNING) << "Kernel version too old for io_uring (requires 5.1+, current: "
                     << kernel_ver / 100 << "." << kernel_ver % 100;
        return false;
    }
    
    // Try to initialize io_uring
    struct io_uring test_ring;
    int ret = io_uring_queue_init(256, &test_ring, 0);
    if (ret < 0) {
        PLOG(WARNING) << "io_uring initialization failed";
        return false;
    }
    io_uring_queue_exit(&test_ring);
    
    LOG(INFO) << "io_uring is available (kernel " 
              << kernel_ver / 100 << "." << kernel_ver % 100 << ")";
    return true;
}

// Check if multishot poll is supported (kernel 5.13+)
static bool CheckMultishotPollSupport() {
    int kernel_ver = GetKernelVersion();
    if (kernel_ver < 513) {
        LOG(INFO) << "Kernel doesn't support multishot poll (requires 5.13+, current: "
                  << kernel_ver / 100 << "." << kernel_ver % 100 << ")";
        return false;
    }
    return true;
}

// Try to raise RLIMIT_MEMLOCK for older kernels (< 5.11)
static bool TryRaiseMemlock() {
    struct rlimit rlim;
    if (getrlimit(RLIMIT_MEMLOCK, &rlim) != 0) {
        PLOG(WARNING) << "Failed to get RLIMIT_MEMLOCK";
        return false;
    }
    
    if (rlim.rlim_cur == RLIM_INFINITY) {
        return true;  // Already unlimited
    }
    
    LOG(INFO) << "Current RLIMIT_MEMLOCK: cur=" << rlim.rlim_cur 
              << ", max=" << rlim.rlim_max;
    
    // Try to raise to max first
    if (rlim.rlim_cur < rlim.rlim_max) {
        rlim.rlim_cur = rlim.rlim_max;
        if (setrlimit(RLIMIT_MEMLOCK, &rlim) == 0) {
            LOG(INFO) << "Raised RLIMIT_MEMLOCK to " << rlim.rlim_cur;
            return true;
        }
    }
    
    // Try to set to unlimited (requires CAP_SYS_RESOURCE)
    rlim.rlim_cur = RLIM_INFINITY;
    rlim.rlim_max = RLIM_INFINITY;
    if (setrlimit(RLIMIT_MEMLOCK, &rlim) == 0) {
        LOG(INFO) << "Raised RLIMIT_MEMLOCK to unlimited";
        return true;
    }
    
    LOG(WARNING) << "Failed to raise RLIMIT_MEMLOCK. "
                 << "Try running 'ulimit -l unlimited' or as root.";
    return false;
}

// Setup io_uring instance with proper parameters
static bool SetupUring(struct io_uring* ring) {
    // Check availability at runtime
    if (!CheckIoUringAvailability()) {
        LOG(FATAL) << "io_uring is not available on this system. "
                   << "Please ensure kernel version >= 5.1 or compile with WITH_LIBURING=OFF";
        return false;
    }
    
    const int kernel_ver = GetKernelVersion();
    const int queue_size = FLAGS_iouring_queue_depth;
    
    // Build params based on configuration
    struct io_uring_params params;
    memset(&params, 0, sizeof(params));
    
    // Note: SINGLE_ISSUER cannot be used because io_uring is created in the
    // constructor (main thread) but Run() submits from a bthread.
    // The SINGLE_ISSUER flag requires the same thread to create and submit.
    // If we want to use SINGLE_ISSUER, we need to create the ring in Run().

    // SQPOLL mode (kernel thread polls SQ)
    if (FLAGS_iouring_sqpoll) {
        if (kernel_ver >= 510) {
            params.flags |= IORING_SETUP_SQPOLL;
            params.sq_thread_idle = FLAGS_iouring_sqpoll_idle_ms;
            LOG(INFO) << "Enabling SQPOLL mode (idle_ms=" << FLAGS_iouring_sqpoll_idle_ms << ")";
        } else {
            LOG(WARNING) << "SQPOLL not available on kernel " 
                         << kernel_ver / 100 << "." << kernel_ver % 100
                         << " (requires 5.10+)";
        }
    }
    
    // COOP_TASKRUN for cooperative task running (reduces interrupt overhead)
    if (FLAGS_iouring_setup_coop_taskrun && kernel_ver >= 519) {
        // Note: COOP_TASKRUN may conflict with SQPOLL on some kernel versions
        if (!(params.flags & IORING_SETUP_SQPOLL)) {
            params.flags |= IORING_SETUP_COOP_TASKRUN;
        } else {
            LOG(INFO) << "Skipping COOP_TASKRUN due to potential conflict with SQPOLL";
        }
    }

    // DEFER_TASKRUN can reduce task_work overhead when reaping completions.
    // Kernel support varies; we use retry-on-EINVAL to auto-fallback.
    if (FLAGS_iouring_setup_defer_taskrun) {
        // io_uring requires 5.1+. DEFER_TASKRUN is newer, but we don't hardcode
        // the exact version here, and rely on -EINVAL fallback.
        params.flags |= IORING_SETUP_DEFER_TASKRUN;
    }

retry:
    int ret = io_uring_queue_init_params(queue_size, ring, &params);
    
    if (ret == -ENOMEM) {
        // Memory allocation failed, possibly due to RLIMIT_MEMLOCK
        if (kernel_ver < 511) {
            LOG(WARNING) << "io_uring init failed with ENOMEM. "
                         << "Kernel < 5.11 requires sufficient RLIMIT_MEMLOCK.";
            if (FLAGS_iouring_try_raise_memlock && TryRaiseMemlock()) {
                goto retry;
            }
            LOG(FATAL) << "Failed to initialize io_uring due to memory limits. "
                       << "Try: ulimit -l unlimited, or set iouring_try_raise_memlock=true";
        }
        PLOG(FATAL) << "io_uring init failed with ENOMEM";
        return false;
    }
    
    if (ret == -EINVAL) {
        // Invalid parameters, try removing features one by one
        if (params.flags & IORING_SETUP_DEFER_TASKRUN) {
            LOG(INFO) << "Retrying without DEFER_TASKRUN";
            params.flags &= ~IORING_SETUP_DEFER_TASKRUN;
            goto retry;
        }
        if (params.flags & IORING_SETUP_COOP_TASKRUN) {
            LOG(INFO) << "Retrying without COOP_TASKRUN";
            params.flags &= ~IORING_SETUP_COOP_TASKRUN;
            goto retry;
        }
        if (params.flags & IORING_SETUP_SQPOLL) {
            LOG(INFO) << "Retrying without SQPOLL";
            params.flags &= ~IORING_SETUP_SQPOLL;
            goto retry;
        }
        // Final fallback: basic init
        ret = io_uring_queue_init(queue_size, ring, 0);
    }
    
    if (ret < 0) {
        PLOG(FATAL) << "Failed to initialize io_uring (size=" << queue_size 
                    << ", flags=0x" << std::hex << params.flags << std::dec << ")";
        return false;
    }
    
    // Note: io_uring_register_ring_fd is skipped for now as it can cause
    // compatibility issues with some operations. May be re-enabled later.
    
    CHECK_EQ(0, butil::make_close_on_exec(ring->ring_fd));
    
    LOG(INFO) << "io_uring initialized successfully ("
              << "fd=" << ring->ring_fd 
              << ", queue_size=" << queue_size 
              << ", flags=0x" << std::hex << params.flags << std::dec
              << ", kernel=" << kernel_ver / 100 << "." << kernel_ver % 100
              << ", sqpoll=" << (params.flags & IORING_SETUP_SQPOLL ? "yes" : "no")
              << ", coop_taskrun=" << (params.flags & IORING_SETUP_COOP_TASKRUN ? "yes" : "no")
              << ", defer_taskrun=" << (params.flags & IORING_SETUP_DEFER_TASKRUN ? "yes" : "no")
              << ")";
    return true;
}

// ============================================================================
// EventDispatcher implementation
// ============================================================================

EventDispatcher::EventDispatcher()
    : _event_dispatcher_fd(-1)
    , _stop(false)
    , _tid(0)
    , _thread_attr(BTHREAD_ATTR_NORMAL)
    , _use_multishot_poll(false)
    , _wakeup_pending(0)
    , _op_queue(new UringOpQueue())
    , _poll_contexts(new UringPollContextMap())
    , _direct_ring_access(false)
{
    _wakeup_fds[0] = -1;
    _wakeup_fds[1] = -1;
    
    // Setup io_uring
    if (!SetupUring(&_ring)) {
        LOG(FATAL) << "Failed to setup io_uring";
        return;
    }
    
    _event_dispatcher_fd = _ring.ring_fd;
    
    // Check multishot poll support
    _use_multishot_poll = CheckMultishotPollSupport();
    
    // Create wakeup pipe
    if (pipe(_wakeup_fds) != 0) {
        PLOG(FATAL) << "Fail to create wakeup pipe";
        return;
    }
    CHECK_EQ(0, butil::make_close_on_exec(_wakeup_fds[0]));
    CHECK_EQ(0, butil::make_close_on_exec(_wakeup_fds[1]));
    // Make read-end non-blocking so "drain" won't block forever.
    CHECK_EQ(0, butil::make_non_blocking(_wakeup_fds[0]));
    
    // Detect direct ring access mode:
    // When task_group_ntags equals the number of workers per tag (concurrency/ntags),
    // each tag has only 1 pthread worker, so bthreads cannot migrate across pthreads.
    // In this case, we can directly operate the ring with mutex protection,
    // avoiding the queue+wakeup+spinwait overhead.
    //
    // Note: We check this at construction time. The actual concurrency may be
    // set later, so we also re-check in Start() for more accurate detection.
}

EventDispatcher::~EventDispatcher() {
    Stop();
    Join();
    
    // Cleanup io_uring
    if (_event_dispatcher_fd >= 0) {
        io_uring_queue_exit(&_ring);
        _event_dispatcher_fd = -1;
    }
    
    // Close wakeup pipe
    if (_wakeup_fds[0] > 0) {
        close(_wakeup_fds[0]);
        close(_wakeup_fds[1]);
    }
    
    // Cleanup io_uring specific resources
    delete _op_queue;
    delete _poll_contexts;
}

int EventDispatcher::Start(const bthread_attr_t* thread_attr) {
    if (_event_dispatcher_fd < 0) {
        LOG(FATAL) << "io_uring was not created";
        return -1;
    }
    
    if (_tid != 0) {
        LOG(FATAL) << "Already started this dispatcher(" << this 
                   << ") in bthread=" << _tid;
        return -1;
    }

    // Set _thread_attr before creating io_uring thread
    if (thread_attr) {
        _thread_attr = *thread_attr;
    }

    // Detect direct ring access mode:
    // When ntags == ndisp (and ntags > 1), each EventDispatcher owns exactly one tag,
    // meaning bthreads in that tag cannot migrate to other pthreads.
    // In this case, we can directly operate the ring without queue overhead.
    int ntags = FLAGS_task_group_ntags;
    int ndisp = FLAGS_event_dispatcher_num;
    
    // Direct mode is enabled when:
    // 1. ntags > 1 (multi-tag mode)
    // 2. ndisp == 1 (single dispatcher per tag)
    // This guarantees each dispatcher is accessed by bthreads from only one tag,
    // which cannot migrate across pthreads.
    if (ntags > 1 && ndisp == 1) {
        _direct_ring_access = true;
        LOG(INFO) << "io_uring direct ring access enabled: ntags=" << ntags
                  << ", event_dispatcher_num=" << ndisp;
    }

    // Create io_uring thread with NEVER_QUIT and GLOBAL_PRIORITY flags
    bthread_attr_t uring_thread_attr =
        _thread_attr | BTHREAD_NEVER_QUIT | BTHREAD_GLOBAL_PRIORITY;
    bthread_attr_set_name(&uring_thread_attr, "EventDispatcher::RunThis");

    int rc = bthread_start_background(&_tid, &uring_thread_attr, RunThis, this);
    if (rc) {
        LOG(FATAL) << "Fail to create io_uring thread: " << berror(rc);
        return -1;
    }
    
    return 0;
}

bool EventDispatcher::Running() const {
    return !_stop && _event_dispatcher_fd >= 0 && _tid != 0;
}

void EventDispatcher::Stop() {
    _stop = true;
    
    // Enqueue a STOP operation
    UringOp op;
    op.type = UringOpType::STOP;
    op.fd = -1;
    op.event_data_id = INVALID_IO_EVENT_DATA_ID;
    op.pollin = false;
    op.completion = nullptr;
    _op_queue->Enqueue(op);
    
    Wakeup();
}

void EventDispatcher::Join() {
    if (_tid) {
        bthread_join(_tid, NULL);
        _tid = 0;
    }
}

void EventDispatcher::Wakeup() {
    if (_wakeup_fds[1] >= 0) {
        char c = 'W';
        ssize_t n = write(_wakeup_fds[1], &c, 1);
        (void)n;  // Ignore result
    }
}

void EventDispatcher::WakeupIfNeeded() {
    // Only signal the wakeup pipe when we transition from "no wakeup pending"
    // to "wakeup pending", to reduce redundant write() syscalls under bursts.
    if (_wakeup_fds[1] >= 0 &&
        _wakeup_pending.exchange(1, butil::memory_order_acq_rel) == 0) {
        char c = 'W';
        ssize_t n = write(_wakeup_fds[1], &c, 1);
        (void)n;
    }
}

// ============================================================================
// Public API: These methods enqueue operations to the ring owner thread
// In direct ring access mode, operations are performed directly with mutex.
// ============================================================================

int EventDispatcher::AddConsumer(IOEventDataId event_data_id, int fd) {
    if (_event_dispatcher_fd < 0) {
        errno = EINVAL;
        return -1;
    }
    
    if (_direct_ring_access) {
        // Direct mode: operate ring directly without lock.
        // This is safe because in direct mode, each EventDispatcher has at most
        // 1 pthread worker. Bthreads on the same pthread are cooperatively scheduled
        // and only yield at explicit yield points. The io_uring operations below
        // (get_sqe, submit) are pure userspace operations that don't yield.
        
        int result = 0;
        PollContext* ctx = _poll_contexts->Find(fd);
        if (ctx) {
            bool is_same_event = (ctx->event_data_id == event_data_id);
            ctx->event_data_id = event_data_id;
            if (!ctx->input_poll_active || !is_same_event) {
                if (ctx->input_poll_active && !is_same_event) {
                    CancelPoll(ctx, false);
                    ctx->input_poll_active = false;
                }
                result = SubmitInputPoll(ctx);
                if (result == 0) {
                    ctx->input_poll_active = true;
                }
            }
        } else {
            ctx = _poll_contexts->Create(fd, event_data_id);
            result = SubmitInputPoll(ctx);
            if (result == 0) {
                ctx->input_poll_active = true;
            }
        }

        // Submit immediately for low-latency; otherwise let Run() batch it.
        if (FLAGS_iouring_eager_submit) {
            io_uring_submit(&_ring);
        }

        // Wakeup to interrupt wait so Run() can submit/process new ops.
        WakeupIfNeeded();
        
        if (result != 0) {
            errno = result;
            return -1;
        }
        return 0;
    }
    
    // Queue mode: enqueue operation and wait for completion
    UringOpCompletion completion;
    UringOp op;
    op.type = UringOpType::ADD_POLL;
    op.fd = fd;
    op.event_data_id = event_data_id;
    op.pollin = true;
    op.completion = &completion;
    
    _op_queue->Enqueue(op);
    WakeupIfNeeded();
    
    while (!completion.done.load(butil::memory_order_acquire)) {
        sched_yield();
    }
    
    int result = completion.result.load(butil::memory_order_relaxed);
    if (result != 0) {
        errno = result;
        return -1;
    }
    return 0;
}

int EventDispatcher::RegisterEvent(IOEventDataId event_data_id,
                                   int fd, bool pollin) {
    if (_event_dispatcher_fd < 0) {
        errno = EINVAL;
        return -1;
    }

    if (_direct_ring_access) {
        // Direct mode: no lock needed (see AddConsumer comment for rationale)
        int result = 0;
        PollContext* ctx = _poll_contexts->Find(fd);
        if (ctx) {
            ctx->event_data_id = event_data_id;
            if (!ctx->output_poll_active) {
                result = SubmitOutputPoll(ctx);
                if (result == 0) {
                    ctx->output_poll_active = true;
                }
            }
            if (pollin && !ctx->input_poll_active) {
                int in_result = SubmitInputPoll(ctx);
                if (in_result == 0) {
                    ctx->input_poll_active = true;
                }
            }
        } else {
            ctx = _poll_contexts->Create(fd, event_data_id);
            result = SubmitOutputPoll(ctx);
            if (result == 0) {
                ctx->output_poll_active = true;
            }
            if (pollin) {
                int in_result = SubmitInputPoll(ctx);
                if (in_result == 0) {
                    ctx->input_poll_active = true;
                }
            }
        }

        // Submit immediately for low-latency; otherwise let Run() batch it.
        if (FLAGS_iouring_eager_submit) {
            io_uring_submit(&_ring);
        }
        WakeupIfNeeded();
        
        if (result != 0) {
            errno = result;
            return -1;
        }
        return 0;
    }

    // Queue mode: enqueue operation and wait for completion
    UringOpCompletion completion;
    UringOp op;
    op.type = UringOpType::ADD_OUTPUT;
    op.fd = fd;
    op.event_data_id = event_data_id;
    op.pollin = pollin;
    op.completion = &completion;
    
    _op_queue->Enqueue(op);
    WakeupIfNeeded();
    
    while (!completion.done.load(butil::memory_order_acquire)) {
        sched_yield();
    }
    
    int result = completion.result.load(butil::memory_order_relaxed);
    if (result != 0) {
        errno = result;
        return -1;
    }
    return 0;
}

int EventDispatcher::UnregisterEvent(IOEventDataId event_data_id,
                                     int fd, bool pollin) {
    if (_event_dispatcher_fd < 0) {
        errno = EINVAL;
        return -1;
    }

    if (_direct_ring_access) {
        // Direct mode: no lock needed (see AddConsumer comment for rationale)
        PollContext* ctx = _poll_contexts->Find(fd);
        if (ctx && ctx->output_poll_active) {
            CancelPoll(ctx, true /* is_output */);
            ctx->output_poll_active = false;
        }

        if (FLAGS_iouring_eager_submit) {
            io_uring_submit(&_ring);
        }
        WakeupIfNeeded();
        return 0;
    }

    // Queue mode: enqueue operation and wait for completion
    UringOpCompletion completion;
    UringOp op;
    op.type = UringOpType::REMOVE_OUTPUT;
    op.fd = fd;
    op.event_data_id = event_data_id;
    op.pollin = pollin;
    op.completion = &completion;
    
    _op_queue->Enqueue(op);
    WakeupIfNeeded();
    
    while (!completion.done.load(butil::memory_order_acquire)) {
        sched_yield();
    }
    
    int result = completion.result.load(butil::memory_order_relaxed);
    if (result != 0) {
        errno = result;
        return -1;
    }
    return 0;
}

int EventDispatcher::RemoveConsumer(int fd) {
    if (fd < 0) {
        return -1;
    }
    
    if (_direct_ring_access) {
        // Direct mode: no lock needed (see AddConsumer comment for rationale)
        int result = 0;
        PollContext* ctx = _poll_contexts->Remove(fd);
        if (ctx) {
            if (ctx->input_poll_active) {
                CancelPoll(ctx, false /* is_output */);
            }
            if (ctx->output_poll_active) {
                CancelPoll(ctx, true /* is_output */);
            }
            ctx->removed = true;
            if (ctx->refcount.load(butil::memory_order_acquire) == 0) {
                delete ctx;
            }
        } else {
            result = ENOENT;
        }

        if (FLAGS_iouring_eager_submit) {
            io_uring_submit(&_ring);
        }
        WakeupIfNeeded();
        
        if (result != 0) {
            errno = result;
            return -1;
        }
        return 0;
    }
    
    // Queue mode: enqueue operation and wait for completion
    UringOpCompletion completion;
    UringOp op;
    op.type = UringOpType::REMOVE_POLL;
    op.fd = fd;
    op.event_data_id = INVALID_IO_EVENT_DATA_ID;
    op.pollin = false;
    op.completion = &completion;
    
    _op_queue->Enqueue(op);
    WakeupIfNeeded();
    
    while (!completion.done.load(butil::memory_order_acquire)) {
        sched_yield();
    }
    
    int result = completion.result.load(butil::memory_order_relaxed);
    if (result != 0) {
        errno = result;
        return -1;
    }
    return 0;
}

// ============================================================================
// Ring Owner Thread: All io_uring operations happen here
// ============================================================================

void* EventDispatcher::RunThis(void* arg) {
    ((EventDispatcher*)arg)->Run();
    return NULL;
}

void EventDispatcher::DrainOpQueue() {
    UringOp op;
    while (_op_queue->Dequeue(op)) {
        HandleOp(op);
    }
}

void EventDispatcher::HandleOp(const UringOp& op) {
    int result = 0;
    
    switch (op.type) {
    case UringOpType::ADD_POLL: {
        // Add new poll for input events
        PollContext* ctx = _poll_contexts->Find(op.fd);
        if (ctx) {
            // Check if this is a different IOEventData (fd was reused after close)
            bool is_same_event = (ctx->event_data_id == op.event_data_id);
            ctx->event_data_id = op.event_data_id;
            
            // Re-submit poll if:
            // 1. Poll is not active, OR
            // 2. This is a different event (fd was reused)
            if (!ctx->input_poll_active || !is_same_event) {
                // Cancel old poll if still active with different event
                if (ctx->input_poll_active && !is_same_event) {
                    CancelPoll(ctx, false /* is_output */);
                    ctx->input_poll_active = false;
                }
                result = SubmitInputPoll(ctx);
                if (result == 0) {
                    ctx->input_poll_active = true;
                }
            }
        } else {
            // New fd, create context and submit poll
            ctx = _poll_contexts->Create(op.fd, op.event_data_id);
            result = SubmitInputPoll(ctx);
            if (result == 0) {
                ctx->input_poll_active = true;
            }
        }
        break;
    }
    
    case UringOpType::ADD_OUTPUT: {
        // Add poll for output events
        PollContext* ctx = _poll_contexts->Find(op.fd);
        if (ctx) {
            ctx->event_data_id = op.event_data_id;  // Update in case it changed
            if (!ctx->output_poll_active) {
                result = SubmitOutputPoll(ctx);
                if (result == 0) {
                    ctx->output_poll_active = true;
                }
            }
            // If pollin is requested but not active, add it
            if (op.pollin && !ctx->input_poll_active) {
                int in_result = SubmitInputPoll(ctx);
                if (in_result == 0) {
                    ctx->input_poll_active = true;
                }
            }
        } else {
            // Create context
            ctx = _poll_contexts->Create(op.fd, op.event_data_id);
            
            result = SubmitOutputPoll(ctx);
            if (result == 0) {
                ctx->output_poll_active = true;
            }
            if (op.pollin) {
                int in_result = SubmitInputPoll(ctx);
                if (in_result == 0) {
                    ctx->input_poll_active = true;
                }
            }
        }
        break;
    }
    
    case UringOpType::REMOVE_OUTPUT: {
        // Remove output poll
        PollContext* ctx = _poll_contexts->Find(op.fd);
        if (ctx && ctx->output_poll_active) {
            CancelPoll(ctx, true /* is_output */);
            ctx->output_poll_active = false;
        }
        // Note: input poll is kept if pollin is true (it should already be active from AddConsumer)
        break;
    }
    
    case UringOpType::REMOVE_POLL: {
        // Remove all polls for this fd
        PollContext* ctx = _poll_contexts->Remove(op.fd);
        if (ctx) {
            if (ctx->input_poll_active) {
                CancelPoll(ctx, false /* is_output */);
            }
            if (ctx->output_poll_active) {
                CancelPoll(ctx, true /* is_output */);
            }
            // Mark as removed, will be freed when refcount hits 0
            ctx->removed = true;
            // If no outstanding polls, free immediately
            if (ctx->refcount.load(butil::memory_order_acquire) == 0) {
                delete ctx;
            }
        } else {
            result = ENOENT;
        }
        break;
    }
    
    case UringOpType::STOP:
        // Stop is handled in the main loop
        break;
    }
    
    // Signal completion
    if (op.completion) {
        // For synchronous operations, submit SQEs immediately before signaling done.
        // This ensures the poll is active before the caller returns.
        io_uring_submit(&_ring);
        op.completion->result.store(result, butil::memory_order_relaxed);
        op.completion->done.store(true, butil::memory_order_release);
    }
}

int EventDispatcher::SubmitInputPoll(PollContext* ctx) {
    struct io_uring_sqe* sqe = io_uring_get_sqe(&_ring);
    if (!sqe) {
        LOG(ERROR) << "Failed to get SQE for input poll (fd=" << ctx->fd << ")";
        return EAGAIN;
    }
    
    io_uring_prep_poll_add(sqe, ctx->fd, POLLIN | POLLRDHUP | POLLERR | POLLHUP);
    io_uring_sqe_set_data64(sqe, MakeInputUserData(ctx));
    
    // Use multishot if supported
    if (_use_multishot_poll) {
        sqe->len = IORING_POLL_ADD_MULTI;
    }
    
    // Increment refcount for outstanding poll
    ctx->refcount.fetch_add(1, butil::memory_order_relaxed);
    
    return 0;
}

int EventDispatcher::SubmitOutputPoll(PollContext* ctx) {
    struct io_uring_sqe* sqe = io_uring_get_sqe(&_ring);
    if (!sqe) {
        LOG(ERROR) << "Failed to get SQE for output poll (fd=" << ctx->fd << ")";
        return EAGAIN;
    }
    
    // Output poll is always oneshot
    io_uring_prep_poll_add(sqe, ctx->fd, POLLOUT | POLLERR | POLLHUP);
    io_uring_sqe_set_data64(sqe, MakeOutputUserData(ctx));
    
    // Increment refcount for outstanding poll
    ctx->refcount.fetch_add(1, butil::memory_order_relaxed);
    
    return 0;
}

void EventDispatcher::CancelPoll(PollContext* ctx, bool is_output) {
    struct io_uring_sqe* sqe = io_uring_get_sqe(&_ring);
    if (!sqe) {
        LOG(WARNING) << "Failed to get SQE for poll cancel";
        return;
    }
    
    uint64_t user_data = is_output ? MakeOutputUserData(ctx) : MakeInputUserData(ctx);
    io_uring_prep_poll_remove(sqe, user_data);
    // Mark the cancel operation itself as IGNORE so we don't process its CQE
    io_uring_sqe_set_data64(sqe, static_cast<uint64_t>(UringUserDataType::IGNORE));
}

void EventDispatcher::Run() {
    LOG(INFO) << "EventDispatcher::Run started (io_uring, multishot=" 
              << (_use_multishot_poll ? "yes" : "no") 
              << ", direct_ring_access=" << (_direct_ring_access ? "yes" : "no")
              << ", eager_submit=" << (FLAGS_iouring_eager_submit ? "yes" : "no") << ")";
    
    // Register wakeup pipe for polling (multishot)
    struct io_uring_sqe* wakeup_sqe = io_uring_get_sqe(&_ring);
    if (wakeup_sqe) {
        io_uring_prep_poll_add(wakeup_sqe, _wakeup_fds[0], POLLIN);
        io_uring_sqe_set_data64(wakeup_sqe, static_cast<uint64_t>(UringUserDataType::WAKEUP));
        if (_use_multishot_poll) {
            wakeup_sqe->len = IORING_POLL_ADD_MULTI;
        }
        io_uring_submit(&_ring);
    }
    
    while (!_stop) {
        // Drain pending operations before waiting (queue mode only)
        if (!_direct_ring_access) {
            DrainOpQueue();
        }

        // Fast path: if CQ already has entries, avoid syscalls.
        // Otherwise, submit pending SQEs and wait for at least one CQE in a
        // single io_uring_enter() via submit_and_wait().
        struct io_uring_cqe* cqe = nullptr;
        int peek_ret = io_uring_peek_cqe(&_ring, &cqe);
        if (peek_ret == -EAGAIN) {
            int ret = io_uring_submit_and_wait(&_ring, 1);
            if (ret < 0) {
                if (ret == -EINTR) {
                    continue;
                }
                if (_stop) {
                    break;
                }
                LOG(WARNING) << "io_uring_submit_and_wait returned " << ret
                             << ": " << strerror(-ret);
                continue;
            }
        } else if (peek_ret < 0) {
            if (peek_ret == -EINTR) {
                continue;
            }
            if (_stop) {
                break;
            }
            LOG(WARNING) << "io_uring_peek_cqe returned " << peek_ret
                         << ": " << strerror(-peek_ret);
            continue;
        } else {
            // CQEs are available. If we're in eager mode or enough SQEs piled up,
            // submit without waiting so the kernel can start processing them.
            const unsigned sq_ready = io_uring_sq_ready(&_ring);
            if (sq_ready > 0 &&
                (FLAGS_iouring_eager_submit ||
                 (FLAGS_iouring_submit_batch > 0 &&
                  sq_ready >= (unsigned)FLAGS_iouring_submit_batch))) {
                int submit_ret = io_uring_submit(&_ring);
                if (submit_ret < 0 && submit_ret != -EBUSY && submit_ret != -EINTR) {
                    LOG(WARNING) << "io_uring_submit failed: " << strerror(-submit_ret);
                }
            }
        }
        
        if (_stop) {
            break;
        }
        
        // Process all available CQEs
        // In direct mode, no lock needed because bthreads are cooperatively scheduled.
        // RegisterEvent/etc can only run when we call user callbacks (yield point).
        unsigned head;
        unsigned count = 0;
        io_uring_for_each_cqe(&_ring, head, cqe) {
            const uint64_t user_data = io_uring_cqe_get_data64(cqe);
            const int32_t res = cqe->res;
            const uint32_t flags = cqe->flags;
            
            // Handle special sentinel values
            if (user_data == static_cast<uint64_t>(UringUserDataType::WAKEUP)) {
                // Wakeup event
                char buf[64];
                while (read(_wakeup_fds[0], buf, sizeof(buf)) > 0) {}
                // Wakeup pipe drained, allow future wakeups.
                _wakeup_pending.store(0, butil::memory_order_release);
                
                // Re-register wakeup poll if not multishot or if MORE flag not set
                if (!_use_multishot_poll || !(flags & IORING_CQE_F_MORE)) {
                    wakeup_sqe = io_uring_get_sqe(&_ring);
                    if (wakeup_sqe) {
                        io_uring_prep_poll_add(wakeup_sqe, _wakeup_fds[0], POLLIN);
                        io_uring_sqe_set_data64(wakeup_sqe, 
                            static_cast<uint64_t>(UringUserDataType::WAKEUP));
                        if (_use_multishot_poll) {
                            wakeup_sqe->len = IORING_POLL_ADD_MULTI;
                        }
                    }
                }
                ++count;
                continue;
            }
            
            if (user_data == static_cast<uint64_t>(UringUserDataType::IGNORE)) {
                // Ignore internal control operations (poll_remove completions)
                ++count;
                continue;
            }
            
            // Regular poll event - O(1) context lookup via pointer in user_data
            PollContext* ctx = ExtractPollContext(user_data);
            bool is_output = IsOutputPoll(user_data);
            
            // Determine if this poll request is truly done (no more CQEs expected)
            // - For multishot input poll: only done when MORE flag is NOT set
            // - For oneshot output poll: always done after one CQE
            // - For errors: always done
            bool poll_done = is_output || res < 0 || !(flags & IORING_CQE_F_MORE);
            
            // Decrement refcount only when poll is truly done
            if (poll_done) {
                int old_refcount = ctx->refcount.fetch_sub(1, butil::memory_order_acq_rel);
                
                // If context was removed and this is the last outstanding poll, free it
                if (ctx->removed) {
                    if (old_refcount == 1) {
                        delete ctx;
                    }
                    ++count;
                    continue;
                }
            } else if (ctx->removed) {
                // Multishot still active but context removed - skip processing
                ++count;
                continue;
            }
            
            // Handle errors
            if (res < 0) {
                if (res == -ECANCELED) {
                    // Poll was canceled, clear the active flag
                    if (is_output) {
                        ctx->output_poll_active = false;
                    } else {
                        ctx->input_poll_active = false;
                    }
                } else {
                    LOG(WARNING) << "Poll error for fd=" << ctx->fd 
                                 << ", is_output=" << is_output << ", res=" << res;
                }
                ++count;
                continue;
            }
            
            uint32_t poll_events = static_cast<uint32_t>(res);
            IOEventDataId event_data_id = ctx->event_data_id;
            
            // Update state BEFORE callback (callback may trigger new operations)
            if (is_output) {
                // Output poll is oneshot, mark as inactive
                ctx->output_poll_active = false;
            }
            
            // Dispatch to appropriate callback
            // Note: In direct mode, callback may yield (e.g., bthread sync calls),
            // allowing RegisterEvent/etc to run. This is safe because we've already
            // read all necessary state from ctx before calling callback.
            if (is_output) {
                // Output poll event
                if (poll_events & (POLLOUT | POLLERR | POLLHUP)) {
                    int64_t start_ns = butil::cpuwide_time_ns();
                    CallOutputEventCallback(event_data_id, poll_events, _thread_attr);
                    (*g_edisp_write_lantency) << (butil::cpuwide_time_ns() - start_ns);
                }
            } else {
                // Input poll event
                if (poll_events & (POLLIN | POLLRDHUP | POLLERR | POLLHUP)) {
                    int64_t start_ns = butil::cpuwide_time_ns();
                    CallInputEventCallback(event_data_id, poll_events, _thread_attr);
                    (*g_edisp_read_lantency) << (butil::cpuwide_time_ns() - start_ns);
                }
                
                // For non-multishot or if MORE flag not set, re-register input poll
                if (poll_done && ctx->input_poll_active) {
                    SubmitInputPoll(ctx);
                }
            }
            
            ++count;
        }
        
        io_uring_cq_advance(&_ring, count);
        
        // Drain any new operations that might have been added during CQE processing
        // (queue mode only, direct mode handles ops inline)
        if (!_direct_ring_access) {
            DrainOpQueue();
        }
    }
    
    LOG(INFO) << "EventDispatcher::Run stopped";
}

} // namespace brpc
#endif
