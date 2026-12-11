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

#include <cstring>

#include <gflags/gflags.h>
#include <gtest/gtest.h>

#if BRPC_WITH_URMA
#include "brpc/urma/urma_helper.h"

#ifdef BRPC_URMA_DEVICE_FAILURE_TESTS
#include <cstddef>
#include <string>

#include <linux/tcp.h>
#include <netinet/in.h>
#include <sys/socket.h>

#include "brpc/channel.h"
#include "brpc/closure_guard.h"
#include "brpc/controller.h"
#include "brpc/details/controller_private_accessor.h"
#include "brpc/server.h"
#include "brpc/socket.h"
#include "brpc/urma/mock_urma.h"
#include "echo.pb.h"
#endif

namespace brpc {
namespace urma {
namespace {

bool HasUrmaMock() {
    urma_init_attr_t attr{};
    const urma_status_t status = urma_init(&attr);
    if (status != URMA_SUCCESS && status != URMA_EEXIST) {
        return false;
    }
    int count = 0;
    urma_device_t** devices = urma_get_device_list(&count);
    const bool is_mock = devices && count > 0 &&
        strcmp(devices[0]->name, "mock_urma_device") == 0;
    urma_free_device_list(devices);
    if (status == URMA_SUCCESS) {
        EXPECT_EQ(URMA_SUCCESS, urma_uninit());
    }
    return is_mock;
}

TEST(UrmaDeviceSelectionTest, keeps_default_and_explicit_device_behavior) {
    urma_device_t first{};
    urma_device_t second{};
    strcpy(first.name, "udma0");
    strcpy(second.name, "udma1");
    urma_device_t* devices[] = {&first, &second};
    std::vector<UrmaDeviceCandidate> ordered;

    ASSERT_EQ(0, OrderUrmaDeviceCandidates(devices, 2, "", "", -1, &ordered));
    ASSERT_EQ(1u, ordered.size());
    EXPECT_EQ(&first, ordered[0].device);

    ASSERT_EQ(0, OrderUrmaDeviceCandidates(devices, 2, "udma1", "", -1, &ordered));
    ASSERT_EQ(1u, ordered.size());
    EXPECT_EQ(&second, ordered[0].device);

    EXPECT_EQ(ENODEV, OrderUrmaDeviceCandidates(devices, 2, "missing", "", -1,
                                                    &ordered));
    EXPECT_TRUE(ordered.empty());
}

TEST(UrmaDeviceSelectionTest, prefers_same_node_and_preserves_allowlist_order) {
    urma_device_t first{};
    urma_device_t second{};
    urma_device_t third{};
    urma_device_t extra{};
    strcpy(first.name, "bonding0");
    strcpy(second.name, "bonding1");
    strcpy(third.name, "udma2");
    strcpy(extra.name, "extra");
    urma_device_t* devices[] = {&extra, &second, &first, &third};
    std::vector<UrmaDeviceCandidate> ordered;
    const char* candidates = "missing@1, bonding0@0, udma2@1, bonding1@1";

    ASSERT_EQ(0, OrderUrmaDeviceCandidates(devices, 4, "", candidates, 1, &ordered));
    ASSERT_EQ(3u, ordered.size());
    EXPECT_EQ(&third, ordered[0].device);
    EXPECT_EQ(&second, ordered[1].device);
    EXPECT_EQ(&first, ordered[2].device);
    EXPECT_EQ(1, ordered[0].numa_node);

    ASSERT_EQ(0, OrderUrmaDeviceCandidates(devices, 4, "", candidates, 2, &ordered));
    ASSERT_EQ(3u, ordered.size());
    EXPECT_EQ(&first, ordered[0].device);
    EXPECT_EQ(&third, ordered[1].device);
    EXPECT_EQ(&second, ordered[2].device);

    EXPECT_EQ(ENODEV, OrderUrmaDeviceCandidates(devices, 4, "", "missing@1", 1,
                                                    &ordered));
    EXPECT_TRUE(ordered.empty());
}

TEST(UrmaDeviceSelectionTest, rejects_invalid_configuration) {
    urma_device_t device{};
    strcpy(device.name, "udma0");
    urma_device_t* devices[] = {&device};
    std::vector<UrmaDeviceCandidate> ordered;
    for (const char* list : {"udma0,", ",udma0", "udma0,,other", "@0", "udma0@",
                             "udma0@-1", "udma0@junk", "udma0@9999999999999",
                             "udma0@1, udma0@2"}) {
        SCOPED_TRACE(list);
        EXPECT_EQ(EINVAL, OrderUrmaDeviceCandidates(devices, 1, "", list, 0,
                                                        &ordered));
        EXPECT_TRUE(ordered.empty());
    }
    EXPECT_EQ(EINVAL, OrderUrmaDeviceCandidates(devices, 1, "udma0", "udma0", -1,
                                                    &ordered));
    EXPECT_EQ(EINVAL, OrderUrmaDeviceCandidates(devices, 1, "", "", 0, &ordered));
    EXPECT_EQ(EINVAL, OrderUrmaDeviceCandidates(devices, 1, "", "udma0", -2,
                                                    &ordered));
}

TEST(UrmaDeviceSelectionTest, initializes_from_available_candidate_on_another_node) {
    if (!HasUrmaMock()) {
        GTEST_SKIP() << "Requires the URMA link-time mock";
    }
    gflags::FlagSaver flags;
    gflags::SetCommandLineOption("urma_device", "");
    gflags::SetCommandLineOption("urma_device_candidates",
                                 "missing_local_device@0,mock_urma_device@1");
    gflags::SetCommandLineOption("urma_preferred_numa_node", "0");
    gflags::SetCommandLineOption("urma_buffer_count", "256");
    gflags::SetCommandLineOption("urma_prepared_jetty_cnt", "0");
    GlobalUrmaInitializeOrDie();
    ASSERT_TRUE(IsUrmaAvailable());
    const urma_context_t* context = GetUrmaContext();
    ASSERT_NE(nullptr, context);
    EXPECT_STREQ("mock_urma_device", context->dev->name);
    EXPECT_NE(nullptr, GetUrmaLocalEid());
}

#ifdef BRPC_URMA_DEVICE_FAILURE_TESTS
class UrmaDeviceFailureTest : public testing::Test {
protected:
    void SetUp() override {
        gflags::SetCommandLineOption("urma_device", "");
        gflags::SetCommandLineOption("urma_device_candidates",
                                     "mock_urma_device@0,mock_urma_preferred@1");
        gflags::SetCommandLineOption("urma_preferred_numa_node", "1");
        gflags::SetCommandLineOption("urma_buffer_count", "256");
        gflags::SetCommandLineOption("urma_prepared_jetty_cnt", "0");
    }

    void ExpectFallbackDevice() {
        ASSERT_TRUE(IsUrmaAvailable());
        const urma_context_t* context = GetUrmaContext();
        ASSERT_NE(nullptr, context);
        ASSERT_NE(nullptr, context->dev);
        EXPECT_STREQ("mock_urma_device", context->dev->name);
        const urma_eid_t* eid = GetUrmaLocalEid();
        ASSERT_NE(nullptr, eid);
        EXPECT_EQ(0x01, eid->raw[0]);
    }

private:
    gflags::FlagSaver _flags;
};

// CTest enables each case in its own process. URMA startup runs once per
// process, and unfiltered runs of this binary also include the startup test above.
TEST_F(UrmaDeviceFailureTest, DISABLED_falls_back_when_preferred_eid_lookup_fails) {
    ASSERT_TRUE(SetUrmaMockDeviceFailure("mock_urma_preferred",
                                         UrmaMockDeviceFailure::kEidLookup));
    GlobalUrmaInitializeOrDie();
    ExpectFallbackDevice();
}

TEST_F(UrmaDeviceFailureTest, DISABLED_falls_back_when_preferred_context_creation_fails) {
    ASSERT_TRUE(SetUrmaMockDeviceFailure("mock_urma_preferred",
                                         UrmaMockDeviceFailure::kContextCreation));
    GlobalUrmaInitializeOrDie();
    ExpectFallbackDevice();
}

TEST_F(UrmaDeviceFailureTest, DISABLED_first_rpc_uses_tcp_when_all_candidates_fail) {
    ASSERT_TRUE(SetUrmaMockDeviceFailure("mock_urma_preferred",
                                         UrmaMockDeviceFailure::kEidLookup));
    ASSERT_TRUE(SetUrmaMockDeviceFailure("mock_urma_device",
                                         UrmaMockDeviceFailure::kContextCreation));

    class EchoService : public ::test::EchoService {
        void Echo(google::protobuf::RpcController* controller,
                  const ::test::EchoRequest* request,
                  ::test::EchoResponse* response,
                  google::protobuf::Closure* done) override {
            ClosureGuard done_guard(done);
            auto* cntl = static_cast<Controller*>(controller);
            Socket* socket = ControllerPrivateAccessor(cntl).get_sending_socket();
            struct tcp_info info{};
            socklen_t size = sizeof(info);
            // The request is larger than transport control messages. Check
            // that the kernel TCP socket received at least its payload size.
            if (!socket || getsockopt(socket->fd(), IPPROTO_TCP, TCP_INFO,
                                      &info, &size) != 0 ||
                size < offsetof(struct tcp_info, tcpi_bytes_received) +
                           sizeof(info.tcpi_bytes_received) ||
                info.tcpi_bytes_received < request->message().size()) {
                cntl->SetFailed("First RPC payload was not received over TCP");
                return;
            }
            response->set_message(request->message());
        }
    } service;
    Server server;
    ASSERT_EQ(0, server.AddService(&service, SERVER_DOESNT_OWN_SERVICE));
    ServerOptions server_options;
    server_options.socket_mode = SOCKET_MODE_URMA;
    ASSERT_EQ(0, server.Start("127.0.0.1:0", &server_options));
    EXPECT_FALSE(IsUrmaAvailable());
    EXPECT_EQ(nullptr, GetUrmaContext());
    EXPECT_EQ(nullptr, GetUrmaLocalEid());

    ChannelOptions options;
    options.protocol = "baidu_std";
    options.socket_mode = SOCKET_MODE_URMA;
    options.max_retry = 0;
    Channel channel;
    ASSERT_EQ(0, channel.Init(server.listen_address(), &options));
    Controller cntl;
    ::test::EchoRequest request;
    ::test::EchoResponse response;
    request.set_message(std::string(4096, 't'));
    ::test::EchoService::Stub(&channel).Echo(&cntl, &request, &response, nullptr);
    ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
    EXPECT_EQ(request.message(), response.message());
    server.Stop(0);
    server.Join();
}
#endif

}  // namespace
}  // namespace urma
}  // namespace brpc
#endif  // BRPC_WITH_URMA
