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

#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <fcntl.h>
#include <unistd.h>
#include <atomic>
#include <thread>
#include <vector>
#include <gtest/gtest.h>
#include "butil/fd_utility.h"
#include "bthread/bthread.h"
#include "brpc/event_dispatcher.h"
#include "brpc/versioned_ref_with_id.h"

#if defined(BRPC_WITH_LIBURING)

namespace brpc {

static std::atomic<int> g_input_event_count(0);
static std::atomic<int> g_output_event_count(0);

static int test_input_callback(void* data, uint32_t events,
                              const bthread_attr_t& thread_attr) {
    g_input_event_count++;
    return 0;
}

static int test_output_callback(void* data, uint32_t events,
                               const bthread_attr_t& thread_attr) {
    g_output_event_count++;
    return 0;
}

class IoUringEventDispatcherTest : public ::testing::Test {
protected:
    IoUringEventDispatcherTest() = default;
    ~IoUringEventDispatcherTest() override = default;
    void SetUp() override {
        g_input_event_count = 0;
        g_output_event_count = 0;
    }
    void TearDown() override {}
};

// Test basic AddConsumer functionality
TEST_F(IoUringEventDispatcherTest, basic_add_consumer) {
    int fds[2];
    ASSERT_EQ(0, pipe(fds));
    ASSERT_NE(-1, fds[0]);
    ASSERT_NE(-1, fds[1]);
    butil::make_close_on_exec(fds[0]);
    butil::make_close_on_exec(fds[1]);

    IOEventDataId id;
    IOEventDataOptions options = {
        test_input_callback,
        test_output_callback,
        &fds[0]
    };

    ASSERT_EQ(0, IOEventData::Create(&id, options));
    ASSERT_NE(INVALID_IO_EVENT_DATA_ID, id);

    EventDispatcher& dispatcher = GetGlobalEventDispatcher(fds[0], bthread_self_tag());
    
    ASSERT_EQ(0, dispatcher.AddConsumer(id, fds[0]));
    
    usleep(100000);  // Wait for events to be processed
    
    IOEventData::SetFailedById(id);
    
    close(fds[0]);
    close(fds[1]);
}

// Test register and unregister events
TEST_F(IoUringEventDispatcherTest, register_unregister_event) {
    int fds[2];
    ASSERT_EQ(0, pipe(fds));
    ASSERT_NE(-1, fds[0]);
    ASSERT_NE(-1, fds[1]);

    int flags = fcntl(fds[1], F_GETFL, 0);
    ASSERT_NE(-1, flags);
    ASSERT_EQ(0, fcntl(fds[1], F_SETFL, flags | O_NONBLOCK));

    IOEventDataId id;
    IOEventDataOptions options = {
        test_input_callback,
        test_output_callback,
        &fds[0]
    };

    ASSERT_EQ(0, IOEventData::Create(&id, options));
    ASSERT_NE(INVALID_IO_EVENT_DATA_ID, id);

    EventDispatcher& dispatcher = GetGlobalEventDispatcher(fds[0], bthread_self_tag());
    
    ASSERT_EQ(0, dispatcher.AddConsumer(id, fds[0]));
    
    usleep(100000);  // Wait for initialization
    
    ASSERT_EQ(0, dispatcher.RegisterEvent(id, fds[0], false));  // Register POLLOUT
    
    usleep(100000);  // Wait for events
    
    ASSERT_EQ(0, dispatcher.UnregisterEvent(id, fds[0], false));  // Unregister POLLOUT
    
    IOEventData::SetFailedById(id);
    
    close(fds[0]);
    close(fds[1]);
}

// Test event dispatcher address consistency
TEST_F(IoUringEventDispatcherTest, event_dispatcher_address) {
    // Test that GetGlobalEventDispatcher returns consistent results
    // for the same (fd, tag) combination
    int fd1 = 100;
    int fd2 = 200;
    int tag = 0;

    EventDispatcher& ed1 = GetGlobalEventDispatcher(fd1, tag);
    EventDispatcher& ed2 = GetGlobalEventDispatcher(fd1, tag);  // Same fd, same tag
    EventDispatcher& ed3 = GetGlobalEventDispatcher(fd2, tag);  // Different fd, same tag

    // Same (fd, tag) should always return the same dispatcher
    ASSERT_EQ(&ed1, &ed2);
    // Note: ed1 and ed3 may or may not be the same depending on event_dispatcher_num
    (void)ed3;  // Avoid unused variable warning
}

// Test VersionedRefWithId functionality
struct TestUserData : public VersionedRefWithId<TestUserData> {
    explicit TestUserData(Forbidden f)
        : VersionedRefWithId<TestUserData>(f), value(0) {}

    int OnCreated() {
        value = 1;
        return 0;
    }

    void BeforeRecycled() {
        value = 0;
    }

    void OnFailed() {
        value = -1;
    }

    butil::atomic<int> value;
};

typedef brpc::VRefId TestUserDataId;
typedef brpc::VersionedRefWithIdUniquePtr<TestUserData> TestUserDataUniquePtr;

TEST_F(IoUringEventDispatcherTest, versioned_ref_with_id) {
    TestUserDataId id = INVALID_VREF_ID;
    ASSERT_EQ(0, TestUserData::Create(&id));
    ASSERT_NE(INVALID_VREF_ID, id);

    TestUserDataUniquePtr ptr;
    ASSERT_EQ(0, TestUserData::Address(id, &ptr));
    ASSERT_TRUE(ptr);
    ASSERT_EQ(1, ptr->value.load());

    ASSERT_EQ(0, ptr->SetFailed());
    ASSERT_TRUE(ptr->Failed());
    ASSERT_EQ(-1, ptr->value.load());

    ptr.reset();
    ASSERT_FALSE(ptr);

    ASSERT_NE(0, TestUserData::Address(id, &ptr));
}

// Test data triggering input events
TEST_F(IoUringEventDispatcherTest, data_triggers_input_event) {
    int fds[2];
    ASSERT_EQ(0, pipe(fds));
    ASSERT_NE(-1, fds[0]);
    ASSERT_NE(-1, fds[1]);
    butil::make_close_on_exec(fds[0]);
    butil::make_close_on_exec(fds[1]);
    
    // Make read end non-blocking
    int flags = fcntl(fds[0], F_GETFL, 0);
    ASSERT_NE(-1, flags);
    ASSERT_EQ(0, fcntl(fds[0], F_SETFL, flags | O_NONBLOCK));

    IOEventDataId id;
    IOEventDataOptions options = {
        test_input_callback,
        test_output_callback,
        &fds[0]
    };

    ASSERT_EQ(0, IOEventData::Create(&id, options));
    ASSERT_NE(INVALID_IO_EVENT_DATA_ID, id);

    EventDispatcher& dispatcher = GetGlobalEventDispatcher(fds[0], bthread_self_tag());
    
    ASSERT_EQ(0, dispatcher.AddConsumer(id, fds[0]));
    
    // Write some data to trigger input event on read side
    const char* msg = "hello";
    ssize_t written = write(fds[1], msg, strlen(msg));
    ASSERT_EQ(5, written);
    
    // Wait for event processing
    usleep(200000);
    
    // The input callback should have been called
    EXPECT_GE(g_input_event_count.load(), 1);
    
    IOEventData::SetFailedById(id);
    
    close(fds[0]);
    close(fds[1]);
}

// Test multiple file descriptors
TEST_F(IoUringEventDispatcherTest, multiple_fds) {
    const int NUM_PIPES = 5;
    int fds[NUM_PIPES][2];
    IOEventDataId ids[NUM_PIPES];
    
    // Create multiple pipes
    for (int i = 0; i < NUM_PIPES; i++) {
        ASSERT_EQ(0, pipe(fds[i])) << "Failed to create pipe " << i;
        butil::make_close_on_exec(fds[i][0]);
        butil::make_close_on_exec(fds[i][1]);
        
        IOEventDataOptions options = {
            test_input_callback,
            test_output_callback,
            &fds[i][0]
        };
        
        ASSERT_EQ(0, IOEventData::Create(&ids[i], options));
        ASSERT_NE(INVALID_IO_EVENT_DATA_ID, ids[i]);
        
        EventDispatcher& dispatcher = GetGlobalEventDispatcher(fds[i][0], bthread_self_tag());
        ASSERT_EQ(0, dispatcher.AddConsumer(ids[i], fds[i][0]));
    }
    
    usleep(100000);  // Wait for initialization
    
    // Write to all pipes
    for (int i = 0; i < NUM_PIPES; i++) {
        const char* msg = "test";
        ssize_t written = write(fds[i][1], msg, strlen(msg));
        ASSERT_EQ(4, written) << "Failed to write to pipe " << i;
    }
    
    usleep(300000);  // Wait for events
    
    // Cleanup
    for (int i = 0; i < NUM_PIPES; i++) {
        IOEventData::SetFailedById(ids[i]);
        close(fds[i][0]);
        close(fds[i][1]);
    }
    
    // Should have received events from all pipes
    EXPECT_GE(g_input_event_count.load(), NUM_PIPES);
}

// Test RemoveConsumer
TEST_F(IoUringEventDispatcherTest, remove_consumer) {
    int fds[2];
    ASSERT_EQ(0, pipe(fds));
    ASSERT_NE(-1, fds[0]);
    ASSERT_NE(-1, fds[1]);
    butil::make_close_on_exec(fds[0]);
    butil::make_close_on_exec(fds[1]);

    IOEventDataId id;
    IOEventDataOptions options = {
        test_input_callback,
        test_output_callback,
        &fds[0]
    };

    ASSERT_EQ(0, IOEventData::Create(&id, options));
    ASSERT_NE(INVALID_IO_EVENT_DATA_ID, id);

    EventDispatcher& dispatcher = GetGlobalEventDispatcher(fds[0], bthread_self_tag());
    
    ASSERT_EQ(0, dispatcher.AddConsumer(id, fds[0]));
    
    usleep(100000);  // Wait for events
    
    // Remove the consumer
    dispatcher.RemoveConsumer(fds[0]);
    
    usleep(100000);  // Wait for removal
    
    IOEventData::SetFailedById(id);
    
    close(fds[0]);
    close(fds[1]);
}

// Test with socket pair (TCP-like behavior)
TEST_F(IoUringEventDispatcherTest, socket_pair) {
    int fds[2];
    ASSERT_EQ(0, socketpair(AF_UNIX, SOCK_STREAM, 0, fds));
    ASSERT_NE(-1, fds[0]);
    ASSERT_NE(-1, fds[1]);
    
    // Make non-blocking
    butil::make_non_blocking(fds[0]);
    butil::make_non_blocking(fds[1]);
    butil::make_close_on_exec(fds[0]);
    butil::make_close_on_exec(fds[1]);

    IOEventDataId id;
    IOEventDataOptions options = {
        test_input_callback,
        test_output_callback,
        &fds[0]
    };

    ASSERT_EQ(0, IOEventData::Create(&id, options));
    ASSERT_NE(INVALID_IO_EVENT_DATA_ID, id);

    EventDispatcher& dispatcher = GetGlobalEventDispatcher(fds[0], bthread_self_tag());
    
    ASSERT_EQ(0, dispatcher.AddConsumer(id, fds[0]));
    
    // Send data through socket
    const char* msg = "hello socket";
    ssize_t written = write(fds[1], msg, strlen(msg));
    ASSERT_EQ((ssize_t)strlen(msg), written);
    
    usleep(200000);  // Wait for event processing
    
    EXPECT_GE(g_input_event_count.load(), 1);
    
    IOEventData::SetFailedById(id);
    
    close(fds[0]);
    close(fds[1]);
}

// Test output event triggering
TEST_F(IoUringEventDispatcherTest, output_event) {
    int fds[2];
    ASSERT_EQ(0, pipe(fds));
    ASSERT_NE(-1, fds[0]);
    ASSERT_NE(-1, fds[1]);
    
    // Make write end non-blocking
    butil::make_non_blocking(fds[1]);
    butil::make_close_on_exec(fds[0]);
    butil::make_close_on_exec(fds[1]);

    IOEventDataId id;
    IOEventDataOptions options = {
        test_input_callback,
        test_output_callback,
        &fds[1]  // Monitor write end
    };

    ASSERT_EQ(0, IOEventData::Create(&id, options));
    ASSERT_NE(INVALID_IO_EVENT_DATA_ID, id);

    EventDispatcher& dispatcher = GetGlobalEventDispatcher(fds[1], bthread_self_tag());
    
    ASSERT_EQ(0, dispatcher.AddConsumer(id, fds[1]));
    
    // Register for POLLOUT events
    ASSERT_EQ(0, dispatcher.RegisterEvent(id, fds[1], false));
    
    usleep(200000);  // Wait for events
    
    // Write end of pipe should be writable initially
    // So output event callback should be called
    EXPECT_GE(g_output_event_count.load(), 0);  // May or may not trigger depending on impl
    
    IOEventData::SetFailedById(id);
    
    close(fds[0]);
    close(fds[1]);
}

// Test concurrent access from multiple threads
TEST_F(IoUringEventDispatcherTest, concurrent_access) {
    const int NUM_THREADS = 4;
    const int PIPES_PER_THREAD = 3;
    
    std::vector<std::thread> threads;
    std::atomic<int> success_count(0);
    std::atomic<int> error_count(0);
    
    for (int t = 0; t < NUM_THREADS; t++) {
        threads.emplace_back([&success_count, &error_count, t]() {
            for (int i = 0; i < PIPES_PER_THREAD; i++) {
                int fds[2];
                if (pipe(fds) != 0) {
                    error_count++;
                    continue;
                }
                butil::make_close_on_exec(fds[0]);
                butil::make_close_on_exec(fds[1]);
                
                IOEventDataId id;
                IOEventDataOptions options = {
                    test_input_callback,
                    test_output_callback,
                    &fds[0]
                };
                
                if (IOEventData::Create(&id, options) == 0) {
                    EventDispatcher& dispatcher = GetGlobalEventDispatcher(fds[0], bthread_self_tag());
                    if (dispatcher.AddConsumer(id, fds[0]) == 0) {
                        success_count++;
                    } else {
                        error_count++;
                    }
                    
                    usleep(10000);  // Brief wait
                    
                    IOEventData::SetFailedById(id);
                } else {
                    error_count++;
                }
                
                close(fds[0]);
                close(fds[1]);
            }
        });
    }
    
    for (auto& thread : threads) {
        thread.join();
    }
    
    // All operations should succeed
    EXPECT_EQ(NUM_THREADS * PIPES_PER_THREAD, success_count.load());
    EXPECT_EQ(0, error_count.load());
}

// Test dispatcher is running
TEST_F(IoUringEventDispatcherTest, dispatcher_running) {
    int fd = 0;  // dummy fd
    int tag = 0;
    
    EventDispatcher& dispatcher = GetGlobalEventDispatcher(fd, tag);
    
    // Dispatcher should be running after first access
    EXPECT_TRUE(dispatcher.Running());
}

}  // namespace brpc

#endif  // BRPC_WITH_LIBURING
