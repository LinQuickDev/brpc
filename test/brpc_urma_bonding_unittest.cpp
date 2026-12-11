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
#include <sys/socket.h>

#include <gflags/gflags.h>
#include <gtest/gtest.h>

#if BRPC_WITH_URMA
#include "brpc/urma/urma_endpoint.h"
#include "brpc/urma/urma_handshake.h"
#include "brpc/urma/urma_handshake.pb.h"
#include "brpc/urma/urma_helper.h"
#include "brpc/urma_transport.h"
#include "butil/fd_guard.h"

namespace brpc {
namespace urma {

DECLARE_bool(urma_recv_zerocopy);
DECLARE_int32(urma_zerocopy_min_size);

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

TEST(UrmaHandshakeTest, ordered_bonding_requires_matching_enabled_providers) {
    const uint32_t v1 = ORDERED_BONDING_V1;
    EXPECT_TRUE(CanNegotiateOrderedBonding(false, 0, 0));
    EXPECT_FALSE(CanNegotiateOrderedBonding(false, 0, v1));
    EXPECT_FALSE(CanNegotiateOrderedBonding(true, 0, 0));
    EXPECT_FALSE(CanNegotiateOrderedBonding(true, 0, v1));
    EXPECT_FALSE(CanNegotiateOrderedBonding(true, v1, 0));
    EXPECT_FALSE(CanNegotiateOrderedBonding(true, v1, v1 + 1));
    EXPECT_FALSE(CanNegotiateOrderedBonding(true, v1 + 1, v1 + 1));
    EXPECT_TRUE(CanNegotiateOrderedBonding(true, v1, v1));
}

TEST(UrmaHandshakeTest, ordered_bonding_v3_advertisement_and_disabled_hello) {
    int fds[2];
    ASSERT_EQ(0, socketpair(AF_UNIX, SOCK_STREAM, 0, fds));
    butil::fd_guard client_fd(fds[0]);
    butil::fd_guard server_fd(fds[1]);
    Socket client(Socket::Forbidden{});
    Socket server(Socket::Forbidden{});
    client._fd.store(client_fd, butil::memory_order_relaxed);
    server._fd.store(server_fd, butil::memory_order_relaxed);
    auto* transport = new UrmaTransport;
    server._transport.reset(transport);
    UrmaEndpoint client_ep(&client);
    UrmaEndpoint server_ep(&server);
    UrmaHandshakeClientV3 reader(&client_ep);

    UrmaHello hello;
    server_ep.FillLocalHelloV3(&hello);
    hello.set_jetty_id(1);
    hello.set_seg_va(4096);
    hello.set_seg_len(8192);
    ASSERT_FALSE(hello.has_ordered_bonding_version());
    ASSERT_EQ(0, server_ep.WriteHelloV3(hello));
    ParsedHello peer;
    bool negotiated = false;
    ASSERT_EQ(0, reader.ReceiveAndParseRemoteHello(&peer, &negotiated));
    EXPECT_TRUE(negotiated);
    EXPECT_EQ(0u, peer.ordered_bonding_version);

    hello.set_ordered_bonding_version(ORDERED_BONDING_V1);
    ASSERT_EQ(0, server_ep.WriteHelloV3(hello));
    ASSERT_EQ(0, reader.ReceiveAndParseRemoteHello(&peer, &negotiated));
    EXPECT_TRUE(negotiated);
    EXPECT_EQ(ORDERED_BONDING_V1, peer.ordered_bonding_version);

    server_ep._resource = new UrmaResource;
    server_ep._resource->ordered_bonding_version = ORDERED_BONDING_V1;
    transport->_urma_state.store(UrmaTransport::URMA_OFF,
                                  butil::memory_order_relaxed);
    UrmaHandshakeServerV3 writer(&server_ep);
    ASSERT_EQ(0, writer.SendLocalHello());
    ASSERT_EQ(0, reader.ReceiveAndParseRemoteHello(&peer, &negotiated));
    EXPECT_FALSE(negotiated);
    EXPECT_EQ(0u, peer.ordered_bonding_version);

    UrmaHandshakeServerV2 legacy_writer(&server_ep);
    UrmaHandshakeClientV2 legacy_reader(&client_ep);
    ASSERT_EQ(0, legacy_writer.SendLocalHello());
    negotiated = true;
    ASSERT_EQ(0, legacy_reader.ReceiveAndParseRemoteHello(&peer, &negotiated));
    EXPECT_FALSE(negotiated);
}

TEST(UrmaEndpointTest, out_of_order_send_completion_releases_the_right_buffer) {
    Socket socket(Socket::Forbidden{});
    UrmaEndpoint endpoint(&socket);
    endpoint._sbuf.resize(2);
    endpoint._sq_completed.resize(2, 0);
    endpoint._local_window_capacity = 2;
    endpoint._sq_next_wr_id.store(3, butil::memory_order_relaxed);
    endpoint._sbuf[0].append("first");
    endpoint._sbuf[1].append("second");

    urma_cr_t cr{};
    cr.status = URMA_CR_SUCCESS;
    cr.user_ctx = 2;
    EXPECT_EQ(0, endpoint.HandleCompletion(cr, false));
    EXPECT_EQ("first", endpoint._sbuf[0].to_string());
    EXPECT_TRUE(endpoint._sbuf[1].empty());
    EXPECT_EQ(0, endpoint._sq_window_size.load(butil::memory_order_relaxed));
    EXPECT_EQ(-1, endpoint.HandleCompletion(cr, false));
    EXPECT_EQ(EPROTO, errno);

    cr.user_ctx = 1;
    EXPECT_EQ(0, endpoint.HandleCompletion(cr, false));
    EXPECT_TRUE(endpoint._sbuf[0].empty());
    EXPECT_EQ(2, endpoint._sq_window_size.load(butil::memory_order_relaxed));

    // WR 3 reuses slot 0. An old completion for WR 1 cannot release it.
    endpoint._sbuf[0].append("third");
    endpoint._sq_next_wr_id.store(4, butil::memory_order_relaxed);
    endpoint._sq_window_size.store(1, butil::memory_order_relaxed);
    EXPECT_EQ(-1, endpoint.HandleCompletion(cr, false));
    EXPECT_EQ(EPROTO, errno);
    EXPECT_EQ("third", endpoint._sbuf[0].to_string());
    cr.user_ctx = 3;
    EXPECT_EQ(0, endpoint.HandleCompletion(cr, false));
    EXPECT_TRUE(endpoint._sbuf[0].empty());
    EXPECT_EQ(2, endpoint._sq_window_size.load(butil::memory_order_relaxed));
}

TEST(UrmaBondingTest, endpoint_delivers_bonding_payload_and_tagged_credit) {
    if (!HasUrmaMock()) {
        GTEST_SKIP() << "Requires the URMA link-time mock";
    }
    gflags::FlagSaver flags;
    gflags::SetCommandLineOption("urma_buffer_count", "256");
    gflags::SetCommandLineOption("urma_prepared_jetty_cnt", "0");
    GlobalUrmaInitializeOrDie();
    urma_context_t* context = GetUrmaContext();
    ASSERT_NE(nullptr, context);
    FLAGS_urma_zerocopy_min_size = 0;

    for (bool zerocopy : {false, true}) {
        SCOPED_TRACE(zerocopy);
        FLAGS_urma_recv_zerocopy = zerocopy;
        Socket socket(Socket::Forbidden{});
        UrmaEndpoint endpoint(&socket);
        endpoint._resource = new UrmaResource;
        auto& resource = *endpoint._resource;
        urma_jfc_cfg_t jfc_cfg{};
        jfc_cfg.depth = 8;
        resource.jfc = urma_create_jfc(context, &jfc_cfg);
        ASSERT_NE(nullptr, resource.jfc);
        urma_jfr_cfg_t jfr_cfg{};
        jfr_cfg.depth = 3;
        jfr_cfg.max_sge = 1;
        jfr_cfg.trans_mode = URMA_TM_RM;
        jfr_cfg.jfc = resource.jfc;
        resource.jfr = urma_create_jfr(context, &jfr_cfg);
        ASSERT_NE(nullptr, resource.jfr);
        urma_jetty_cfg_t jetty_cfg{};
        jetty_cfg.flag.bs.share_jfr = 1;
        jetty_cfg.jfs_cfg.depth = 4;
        jetty_cfg.jfs_cfg.max_sge = 1;
        jetty_cfg.jfs_cfg.trans_mode = URMA_TM_RM;
        jetty_cfg.jfs_cfg.jfc = resource.jfc;
        jetty_cfg.shared.jfr = resource.jfr;
        jetty_cfg.shared.jfc = resource.jfc;
        resource.jetty = urma_create_jetty(context, &jetty_cfg);
        ASSERT_NE(nullptr, resource.jetty);
        urma_rjetty_t remote{};
        remote.jetty_id = resource.jetty->jetty_id;
        remote.trans_mode = URMA_TM_RM;
        remote.tp_type = URMA_CTP;
        remote.type = URMA_JETTY;
        urma_token_t token{};
        resource.remote_jetty = urma_import_jetty(context, &remote, &token);
        ASSERT_NE(nullptr, resource.remote_jetty);

        endpoint._rq_size = 3;
        endpoint._rbuf.resize(endpoint._rq_size);
        endpoint._rbuf_data.resize(endpoint._rq_size, nullptr);
        endpoint._local_window_capacity = 8;
        endpoint._remote_rq_window_size.store(2, butil::memory_order_relaxed);
        ASSERT_EQ(0, endpoint.PostInitialReceives());

        // Have the mock consume real receive WRs in physical order B, ACK, A.
        // Deliver A, ACK, B below to model the provider restoring logical order.
        const uint64_t port_tag = UINT64_C(3) << 22;
        const char payload_a[] = "aaa";
        const char payload_b[] = "bbbb";
        urma_sge_t sge_a{reinterpret_cast<uint64_t>(payload_a), 3, nullptr, nullptr};
        urma_sge_t sge_b{reinterpret_cast<uint64_t>(payload_b), 4, nullptr, nullptr};
        urma_jfs_wr_t a{};
        urma_jfs_wr_t b{};
        urma_jfs_wr_t ack{};
        a.opcode = b.opcode = URMA_OPC_SEND;
        a.tjetty = b.tjetty = ack.tjetty = resource.remote_jetty;
        a.send.src = {&sge_a, 1};
        b.send.src = {&sge_b, 1};
        ack.opcode = URMA_OPC_SEND_IMM;
        ack.send.imm_data = port_tag | 3;
        b.next = &ack;
        ack.next = &a;
        urma_jfs_wr_t* bad = nullptr;
        ASSERT_EQ(URMA_SUCCESS, urma_post_jetty_send_wr(resource.jetty, &b, &bad));
        urma_cr_t completions[3]{};
        ASSERT_EQ(3, urma_poll_jfc(resource.jfc, 3, completions));
        auto& cr_b = completions[0];
        auto& cr_ack = completions[1];
        auto& cr_a = completions[2];
        ASSERT_EQ(1u, cr_b.user_ctx);
        ASSERT_EQ(2u, cr_ack.user_ctx);
        ASSERT_EQ(3u, cr_a.user_ctx);

        cr_a.imm_data = UINT64_C(1) << 22;
        ASSERT_EQ(3, endpoint.HandleCompletion(cr_a, true));
        EXPECT_EQ("aaa", endpoint._input_processor.read_buf().to_string());
        EXPECT_EQ(2, endpoint._remote_rq_window_size.load(butil::memory_order_relaxed));

        // A credit-only CR carries the physical port in the upper metadata
        // field. It returns credits and reuses its RQ buffer without data.
        void* credit_buffer = endpoint._rbuf_data[1];
        ASSERT_EQ(0, endpoint.HandleCompletion(cr_ack, true));
        EXPECT_EQ(5, endpoint._remote_rq_window_size.load(butil::memory_order_relaxed));
        EXPECT_EQ(credit_buffer, endpoint._rbuf_data[1]);
        EXPECT_EQ("aaa", endpoint._input_processor.read_buf().to_string());

        cr_b.imm_data = port_tag;
        ASSERT_EQ(4, endpoint.HandleCompletion(cr_b, true));
        EXPECT_EQ("aaabbbb", endpoint._input_processor.read_buf().to_string());
        EXPECT_EQ(2, endpoint._new_rq_wrs.load(butil::memory_order_relaxed));

        auto invalid_cr = cr_b;
        invalid_cr.user_ctx = endpoint._rq_size + 1;
        EXPECT_EQ(-1, endpoint.HandleCompletion(invalid_cr, true));
        EXPECT_EQ(EPROTO, errno);

        invalid_cr = cr_ack;
        // Empty credit, window overflow and non-port upper bits are errors.
        for (uint64_t invalid : {port_tag, port_tag | 4,
                                 port_tag | (UINT64_C(1) << 40) | 1}) {
            invalid_cr.imm_data = invalid;
            EXPECT_EQ(-1, endpoint.HandleCompletion(invalid_cr, true));
            EXPECT_EQ(EPROTO, errno);
        }
        invalid_cr.imm_data = port_tag | 1;
        EXPECT_EQ(-1, endpoint.HandleCompletion(invalid_cr, false));
        EXPECT_EQ(EPROTO, errno);
        EXPECT_EQ(5, endpoint._remote_rq_window_size.load(butil::memory_order_relaxed));

        // Older bonding providers return plain immediate data.
        ack.next = nullptr;
        ack.send.imm_data = 1;
        ASSERT_EQ(URMA_SUCCESS, urma_post_jetty_send_wr(resource.jetty, &ack, &bad));
        urma_cr_t plain_ack{};
        ASSERT_EQ(1, urma_poll_jfc(resource.jfc, 1, &plain_ack));
        ASSERT_EQ(3u, plain_ack.user_ctx);
        EXPECT_EQ(0, endpoint.HandleCompletion(plain_ack, true));
        EXPECT_EQ(6, endpoint._remote_rq_window_size.load(butil::memory_order_relaxed));
        EXPECT_EQ("aaabbbb", endpoint._input_processor.read_buf().to_string());
    }
}

}  // namespace
}  // namespace urma
}  // namespace brpc
#endif  // BRPC_WITH_URMA
