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

// Tests of the one-sided bulk path of UrmaTransport. The end-to-end cases run
// a server and channels in this process over the link-time URMA mock, which
// implements SEND, READ, WRITE and WRITE_IMM by copying between addresses of
// the same process.

#include <stdlib.h>
#include <cstring>
#include <string>
#include <thread>
#include <vector>
#include <gtest/gtest.h>
#include <gflags/gflags.h>

#if BRPC_WITH_URMA
#include "butil/iobuf.h"
#include "bthread/bthread.h"
#include "bthread/countdown_event.h"
#include "bvar/variable.h"
#include "brpc/channel.h"
#include "brpc/policy/baidu_rpc_protocol.h"
#include "brpc/controller.h"
#include "brpc/server.h"
#include "brpc/urma/urma_bulk.h"
#include "brpc/urma/urma_endpoint.h"
#include "brpc/socket.h"
#include "brpc/urma/urma_handshake.h"
#include "brpc/urma/urma_helper.h"
#include "echo.pb.h"

namespace brpc {
namespace urma {
DECLARE_int32(urma_buffer_count);
DECLARE_int32(urma_buffer_size);
DECLARE_int32(urma_max_sge);
DECLARE_string(urma_device);
DECLARE_int32(urma_client_handshake_version);

// Exercise the receive state machine without changing the provider or
// exposing test-only switches on a live connection.
class UrmaPushTestPeer {
public:
    static void CheckLegacy(Socket* socket) {
        using namespace bulk_wire;
        UrmaEndpoint ep(socket);
        ParsedHello peer;
        peer.bulk_version = 4;
        peer.seg_va = 4096;
        peer.seg_len = 8192;
        peer.buffer_size = 4096;
        ep._local_bulk_flags = LocalPushFlags(true, true, true, true);
        ep.InitBulk(peer);
        EXPECT_EQ(MODE_PULL, ep._push_tx);
        EXPECT_EQ(MODE_PULL, ep._push_rx);
        const GrantRec grant{0, 1, 4096, 4096};
        ASSERT_EQ(0, ep.OnGrants({grant}));
        EXPECT_TRUE(ep._peer_slots.empty());
        EXPECT_TRUE(ep._pending_returns.empty());
        EXPECT_NE(0, ep.OnGrants({grant}));
        ep.OnRevokes({{0, 2}});
        EXPECT_TRUE(ep._pending_returns.empty());
        ep.OnRevokes({{0, 1}, {0, 1}});
        ASSERT_EQ(1u, ep._pending_returns.size());
        EXPECT_EQ(1, ep._pending_returns.front().gen);

        // GRANT and its matching REVOKE may arrive in a single frame.
        char buf[128];
        size_t consumed = 0;
        const GrantRec next{0, 2, 4096, 4096};
        const SlotRef revoke{0, 2};
        size_t n = EncodeGrants(&next, 1, sizeof(buf), buf, &consumed);
        ASSERT_EQ(1u, consumed);
        n += EncodeSlotRefs(REC_REVOKE, &revoke, 1, sizeof(buf) - n,
                            buf + n, &consumed);
        ASSERT_EQ(1u, consumed);
        ASSERT_EQ(0, ep.HandleCtrlFrame(buf, n));
        EXPECT_EQ(2u, ep._pending_returns.size());
        EXPECT_TRUE(ep._legacy_grants.empty());

        BulkWork work{};
        work.kind = WR_WRITE;
        for (auto mode : {BulkWork::IMM_NONE, BulkWork::IMM_ALL, BulkWork::IMM_LAST}) {
            work.imm_mode = mode;
            int error = 0;
            EXPECT_EQ(0, ep.PostBulkWork(&work, 4096, &error));
            EXPECT_EQ(EPROTO, error);
        }
        ep.ReleaseBulkMemory();
        EXPECT_TRUE(ep._pending_returns.empty());
        EXPECT_EQ(0u, ep._local_bulk_flags);
        peer.bulk_version = 3;
        ep.InitBulk(peer);
        ASSERT_EQ(0, ep.OnGrants({grant}));
        EXPECT_TRUE(ep._peer_slots.empty());
        EXPECT_TRUE(ep._legacy_grants.empty());
        ep.ReleaseBulkMemory();
        peer.bulk_version = 4;
        peer.bulk_flags = LocalPushFlags(true, true, true, true);
        ep.InitBulk(peer);
        // Local flags were cleared on teardown. A capable peer alone
        // cannot authorize a WRITE in either direction.
        EXPECT_EQ(MODE_PULL, ep._push_tx);
        EXPECT_EQ(MODE_PULL, ep._push_rx);
        EXPECT_NE(0, ep.OnGrants({grant}));
        ep.ReleaseBulkMemory();

        ep._local_bulk_flags = LocalPushFlags(true, false, false, false);
        ep.InitBulk(peer);
        EXPECT_EQ(MODE_PUSH_SEND, ep._push_tx);
        EXPECT_EQ(MODE_PULL, ep._push_rx);
        ASSERT_EQ(0, ep.OnGrants({grant}));
        ep.OnRevokes({{0, 1}});
        ASSERT_EQ(0, ep.OnGrants({next}));
        ep.OnRevokes({{0, 1}});
        ASSERT_EQ(1u, ep._peer_slots.size());
        EXPECT_TRUE(ep._revoked_in_use.empty());
        ep.OnRevokes({{0, 2}});
        EXPECT_NE(0, ep.OnGrants({grant}));
        EXPECT_TRUE(ep._peer_slots.empty());
        const GrantRec wrap{1, 65535, 4096, 4096};
        ASSERT_EQ(0, ep.OnGrants({wrap}));
        ep.OnRevokes({{1, 65535}});
        ASSERT_EQ(0, ep.OnGrants({{1, 1, 4096, 4096}}));
        ep.ReleaseBulkMemory();
        EXPECT_EQ(MODE_PULL, ep._push_tx);
        EXPECT_TRUE(ep._peer_slots.empty());
    }

    static void CheckRevokeOrder(Socket* socket) {
        using namespace bulk_wire;
        UrmaEndpoint ep(socket);
        ParsedHello peer;
        peer.bulk_version = 4;
        peer.seg_va = 4096;
        peer.seg_len = 8192;
        peer.buffer_size = 4096;
        const GrantRec grant{0, 1, 4096, 4096};
        const SlotRef revoke{0, 1};
        char buf[128];
        size_t consumed = 0;
        for (bool legacy : {true, false}) {
            SCOPED_TRACE(legacy);
            ep._local_bulk_flags = PUSH_SEND_TX;
            peer.bulk_flags = legacy ? 0u : static_cast<uint32_t>(PUSH_SEND_RX);
            ep.InitBulk(peer);
            size_t n = EncodeSlotRefs(REC_REVOKE, &revoke, 1, sizeof(buf),
                                      buf, &consumed);
            ASSERT_EQ(1u, consumed);
            ASSERT_EQ(0, ep.HandleCtrlFrame(buf, n));
            ASSERT_EQ(0, ep.HandleCtrlFrame(buf, n));
            EXPECT_TRUE(ep._pending_returns.empty());
            n = EncodeGrants(&grant, 1, sizeof(buf), buf, &consumed);
            ASSERT_EQ(0, ep.HandleCtrlFrame(buf, n));
            EXPECT_TRUE(ep._peer_slots.empty());
            EXPECT_TRUE(ep._legacy_grants.empty());
            ASSERT_EQ(1u, ep._pending_returns.size());
            EXPECT_EQ(1, ep._pending_returns.front().gen);
            ep.OnRevokes({revoke});
            EXPECT_EQ(1u, ep._pending_returns.size());
            ep.OnRevokes({{0, 2}});
            ASSERT_EQ(0, ep.OnGrants({{0, 2, 4096, 4096}}));
            EXPECT_EQ(2u, ep._pending_returns.size());
            ep.OnRevokes({{0, 1}, {1, 65535}});
            ASSERT_EQ(0, ep.OnGrants({{1, 65535, 4096, 4096}}));
            ep.OnRevokes({{1, 1}});
            ASSERT_EQ(0, ep.OnGrants({{1, 1, 4096, 4096}}));
            ASSERT_EQ(4u, ep._pending_returns.size());
            EXPECT_EQ(1, ep._pending_returns.back().gen);
            ep.OnRevokes({{65535, 1}, {2, 0}});
            EXPECT_LE(ep._early_revokes.size(), 2u);
            ep.OnRevokes({{2, 1}});
            ep.ReleaseBulkMemory();
        }
        ep._local_bulk_flags = PUSH_SEND_TX;
        ep.InitBulk(peer);
        ASSERT_EQ(0, ep.OnGrants({{2, 1, 4096, 4096}}));
        EXPECT_EQ(1u, ep._peer_slots.size());
        EXPECT_TRUE(ep._pending_returns.empty());
    }

    static void CheckReturnedFrame(Socket* socket) {
        using namespace bulk_wire;
        // Simulate a legacy v4 issuer with a real arena allocation. Deliver
        // the reply through the control codec, not just the pending queue.
        ParsedHello peer;
        peer.bulk_version = 4;
        peer.buffer_size = 4096;
        UrmaEndpoint issuer(socket);
        issuer.InitBulk(peer);
        issuer._push_rx = MODE_PUSH_SEND;
        GrantRec grant{};
        ASSERT_TRUE(issuer.AddGrantLocked(BulkArena::ARENA_PAGE_SIZE, 0, &grant));
        issuer._slots[grant.slot].revoking = true;
        peer.seg_va = grant.addr;
        peer.seg_len = grant.cap;
        UrmaEndpoint receiver(socket);
        receiver.InitBulk(peer);
        receiver.OnRevokes({{grant.slot, grant.gen}});
        ASSERT_EQ(0, receiver.OnGrants({grant}));
        char buf[64];
        const size_t n = receiver.PackPendingCtrlLocked(buf, sizeof(buf));
        ASSERT_EQ(RECORD_HEADER_LEN + SLOT_REF_ITEM_LEN, n);
        ASSERT_EQ(REC_RETURN, buf[0]);
        ASSERT_EQ(0, issuer.HandleCtrlFrame(buf, n));
        EXPECT_EQ(nullptr, issuer._slots[grant.slot].frame);
        EXPECT_EQ(UrmaEndpoint::SLOT_FREE, issuer._slots[grant.slot].state);
        EXPECT_EQ(0u, issuer.PushBytesLocked());
        EXPECT_EQ(0u, receiver.PackPendingCtrlLocked(buf, sizeof(buf)));
    }

    static void CheckControlPacking(Socket* socket) {
        using namespace bulk_wire;
        UrmaEndpoint ep(socket);
        char buf[64];
        for (size_t tail = 8; tail < 20; ++tail) {
            ep._pending_grants.push_back({0, 1, 4096, 4096});
            ep._pending_revokes.push_back({0, 1});
            ASSERT_EQ(0u, ep.PackPendingCtrlLocked(buf, tail));
            EXPECT_EQ(1u, ep._pending_grants.size());
            EXPECT_EQ(1u, ep._pending_revokes.size());
            ASSERT_EQ(20u, ep.PackPendingCtrlLocked(buf, 20));
            EXPECT_EQ(REC_GRANT, buf[0]);
            ASSERT_EQ(8u, ep.PackPendingCtrlLocked(buf, 8));
            EXPECT_EQ(REC_REVOKE, buf[0]);
        }
    }

    static void CheckMultiPieceImm(Socket* socket) {
        using namespace bulk_wire;
        UrmaEndpoint ep(socket);
        ep._push_rx = MODE_PUSH_IMM;
        ep._slots.resize(1);
        auto& slot = ep._slots.front();
        slot.gen = 5;
        slot.cap = 16384;
        slot.state = UrmaEndpoint::SLOT_GRANTED;
        // One completion precedes DESC, the remaining pieces follow it.
        const uint64_t full = MakePushImm(0, 5, 4096);
        ASSERT_EQ(0, ep.OnPushImm(full));
        Desc desc{};
        desc.mode = MODE_PUSH_IMM;
        desc.slot_gen = 5;
        desc.nseg = 1;
        desc.total_len = 9216;
        desc.segs[0] = Seg{9216, false, 4096};
        ASSERT_EQ(0, ep.OnDesc(desc));
        EXPECT_NE(0, ep.OnPushImm(MakePushImm(0, 4, 4096)));
        EXPECT_NE(0, ep.OnPushImm(MakePushImm(0, 5, 0)));
        EXPECT_NE(0, ep.OnPushImm(MakePushImm(0, 5, 5121)));
        EXPECT_EQ(4096u, slot.recv_bytes);
        // Equal-sized pieces have identical notifications on this wire.
        // The provider must not duplicate a completion within the byte budget.
        ASSERT_EQ(0, ep.OnPushImm(full));
        EXPECT_EQ(8192u, slot.recv_bytes);
        EXPECT_NE(0, ep.OnPushImm(full));
        ASSERT_EQ(0, ep.OnPushImm(MakePushImm(0, 5, 1024)));
        EXPECT_EQ(slot.expect_bytes, slot.recv_bytes);
        EXPECT_NE(0, ep.OnPushImm(MakePushImm(0, 5, 1024)));
        EXPECT_EQ(9216u, slot.recv_bytes);
    }

    static void CheckCompletions(Socket* socket) {
        using namespace bulk_wire;
        UrmaEndpoint ep(socket);
        Desc desc{};
        desc.mode = MODE_PUSH_IMM;
        desc.slot_gen = 1;
        desc.nseg = 1;
        desc.total_len = 4096;
        desc.segs[0] = Seg{4096, false, 4096};
        const uint64_t imm = MakePushImm(0, 1, 4096);
        EXPECT_NE(0, ep.OnDesc(desc));
        EXPECT_NE(0, ep.OnPushImm(imm));
        EXPECT_NE(0, ep.OnPushDones({{0, 1}}));
        for (auto mode : {MODE_PUSH_IMM, MODE_PUSH_LAST_IMM, MODE_PUSH_SEND}) {
            ep._push_rx = mode;
            ep._slots.clear();
            ep._slots.resize(1);
            auto& slot = ep._slots.front();
            slot.gen = 1;
            slot.cap = 8192;
            slot.state = UrmaEndpoint::SLOT_GRANTED;
            EXPECT_NE(0, ep.OnPushImm(MakePushImm(0, 2, 4096)));
            if (mode == MODE_PUSH_SEND) {
                EXPECT_NE(0, ep.OnPushImm(imm));
                EXPECT_NE(0, ep.OnPushDones({{0, 1}}));
            } else {
                ASSERT_EQ(0, ep.OnPushImm(imm));
                desc.mode = MODE_PUSH_SEND;
                EXPECT_NE(0, ep.OnDesc(desc));
            }
            desc.mode = mode;
            ASSERT_EQ(0, ep.OnDesc(desc));
            EXPECT_NE(0, ep.OnPushImm(imm));
            EXPECT_NE(0, ep.OnPushDones({{0, 2}}));
            if (mode == MODE_PUSH_SEND) {
                EXPECT_EQ(0, ep.OnPushDones({{0, 1}}));
            }
            EXPECT_NE(0, ep.OnPushDones({{0, 1}}));
        }
    }
};

}  // namespace urma
}  // namespace brpc

using namespace brpc::urma;
using namespace brpc::urma::bulk_wire;

namespace {

// ---------------------------------------------------------------------------
// BulkArena
// ---------------------------------------------------------------------------

class ArenaMemory {
public:
    explicit ArenaMemory(size_t size) : _size(size) {
        if (posix_memalign(&_mem, BulkArena::ARENA_PAGE_SIZE, size) != 0) {
            _mem = nullptr;
        }
    }
    ~ArenaMemory() { free(_mem); }
    void* get() const { return _mem; }
    size_t size() const { return _size; }

private:
    void* _mem{nullptr};
    size_t _size;
};

TEST(UrmaBulkArenaTest, rounds_to_pages_and_coalesces) {
    const size_t page = BulkArena::ARENA_PAGE_SIZE;
    ArenaMemory mem(64 * page);
    ASSERT_TRUE(mem.get() != nullptr);
    BulkArena arena;
    ASSERT_EQ(0, arena.Init(mem.get(), mem.size()));
    EXPECT_EQ(64 * page, arena.capacity());

    void* a = arena.Allocate(1);
    void* b = arena.Allocate(page + 1);
    void* c = arena.Allocate(2 * 1024 * 1024 + 32);  // 2MiB IOBuf block
    ASSERT_TRUE(a && b && c);
    EXPECT_EQ(page, arena.AllocationSize(a));
    EXPECT_EQ(2 * page, arena.AllocationSize(b));
    EXPECT_EQ(33 * page, arena.AllocationSize(c));
    EXPECT_EQ(36 * page, arena.used_bytes());
    EXPECT_TRUE(arena.Contains(c, 2 * 1024 * 1024));
    EXPECT_FALSE(arena.Contains(static_cast<char*>(mem.get()) + mem.size(), 1));

    // 28 pages are left: a 29-page request fails.
    EXPECT_EQ(nullptr, arena.Allocate(29 * page));
    // A pointer into the first page (an aligned or shifted start) frees the
    // whole allocation.
    arena.Free(static_cast<char*>(b) + 4064);
    arena.Free(a);
    arena.Free(c);
    EXPECT_EQ(0u, arena.used_bytes());
    // Everything coalesced back into one range.
    void* all = arena.Allocate(64 * page);
    ASSERT_TRUE(all != nullptr);
    EXPECT_EQ(mem.get(), all);
    arena.Free(all);
}

TEST(UrmaBulkArenaTest, serialization_preserves_receive_extent) {
    const size_t page = BulkArena::ARENA_PAGE_SIZE;
    ArenaMemory mem(8 * page);
    BulkArena arena;
    ASSERT_EQ(0, arena.Init(mem.get(), mem.size()));
    void* a = arena.Allocate(2 * page);
    void* b = arena.Allocate(2 * page);
    ASSERT_TRUE(a && b);
    arena.Free(a);
    // Six free pages, but only one four-page extent.
    EXPECT_EQ(nullptr, arena.AllocateWithReserve(3 * page, 3 * page));
    EXPECT_EQ(2 * page, arena.used_bytes());
    void* body = arena.AllocateWithReserve(page + 1, 4 * page);
    ASSERT_EQ(a, body);
    void* rx = arena.Allocate(4 * page);
    ASSERT_NE(nullptr, rx);
    arena.Free(rx);
    arena.Free(body);
    arena.Free(b);
    EXPECT_EQ(0u, arena.used_bytes());
}

TEST(UrmaBulkArenaTest, concurrent_serialization_preserves_reserve) {
    const size_t page = BulkArena::ARENA_PAGE_SIZE;
    ArenaMemory mem(12 * page);
    ASSERT_NE(nullptr, mem.get());
    BulkArena arena;
    ASSERT_EQ(0, arena.Init(mem.get(), mem.size()));
    void* frames[8] = {};
    std::vector<std::thread> workers;
    bthread::CountdownEvent start(1);
    for (int i = 0; i < 8; ++i) {
        workers.emplace_back([&, i] {
            start.wait();
            frames[i] = arena.AllocateWithReserve(2 * page, 4 * page);
        });
    }
    start.signal();
    for (auto& worker : workers) {
        worker.join();
    }
    EXPECT_EQ(8 * page, arena.used_bytes());
    void* rx = arena.Allocate(4 * page);
    ASSERT_NE(nullptr, rx);
    arena.Free(rx);
    for (void* frame : frames) {
        if (frame) {
            arena.Free(frame);
        }
    }
    EXPECT_EQ(0u, arena.used_bytes());
}

TEST(UrmaBulkArenaTest, quarantine_delays_reuse) {
    const size_t page = BulkArena::ARENA_PAGE_SIZE;
    ArenaMemory mem(4 * page);
    ASSERT_TRUE(mem.get() != nullptr);
    BulkArena arena;
    ASSERT_EQ(0, arena.Init(mem.get(), mem.size()));
    void* a = arena.Allocate(4 * page);
    ASSERT_TRUE(a != nullptr);
    arena.Quarantine(a, 3600LL * 1000 * 1000);
    EXPECT_EQ(nullptr, arena.Allocate(page));

    BulkArena arena2;
    ASSERT_EQ(0, arena2.Init(mem.get(), mem.size()));
    void* b = arena2.Allocate(4 * page);
    ASSERT_TRUE(b != nullptr);
    arena2.Quarantine(b, 0);
    // Reclaimed by the next allocation.
    EXPECT_EQ(b, arena2.Allocate(4 * page));
}

// ---------------------------------------------------------------------------
// Wire format
// ---------------------------------------------------------------------------

TEST(UrmaBulkWireTest, frame_header_roundtrip) {
    char buf[FRAME_HEADER_LEN];
    EncodeFrameHeader(buf, FRAME_CTRL, 1234);
    uint8_t type = 0;
    uint32_t len = 0;
    ASSERT_TRUE(DecodeFrameHeader(buf, &type, &len));
    EXPECT_EQ(FRAME_CTRL, type);
    EXPECT_EQ(1234u, len);
    buf[0] = 9;
    EXPECT_FALSE(DecodeFrameHeader(buf, &type, &len));
}

TEST(UrmaBulkWireTest, desc_roundtrip_with_inline_segments) {
    Desc d;
    d.mode = MODE_PUSH_IMM;
    d.msg_id = 0x00070003;
    d.slot = 5;
    d.slot_gen = 9;
    d.nseg = 3;
    d.segs[0] = Seg{60, true, 0};
    d.segs[1] = Seg{2 * 1024 * 1024, false, 0x7f0000001000ull};
    d.segs[2] = Seg{100, true, 0};
    d.total_len = 60 + 2 * 1024 * 1024 + 100;
    std::string inline_bytes(160, '\0');
    for (size_t i = 0; i < inline_bytes.size(); ++i) {
        inline_bytes[i] = static_cast<char>(i);
    }
    std::vector<char> out(DescSize(d));
    ASSERT_EQ(out.size(), EncodeDesc(d, inline_bytes.data(), out.data()));

    RecordReader reader(out.data(), out.size());
    uint8_t type = 0;
    ASSERT_TRUE(reader.NextType(&type));
    EXPECT_EQ(REC_DESC, type);
    Desc got;
    ASSERT_TRUE(reader.ReadDesc(&got));
    EXPECT_TRUE(reader.done());
    EXPECT_EQ(d.mode, got.mode);
    EXPECT_EQ(d.msg_id, got.msg_id);
    EXPECT_EQ(d.total_len, got.total_len);
    EXPECT_EQ(d.slot, got.slot);
    EXPECT_EQ(d.slot_gen, got.slot_gen);
    ASSERT_EQ(d.nseg, got.nseg);
    for (uint16_t i = 0; i < d.nseg; ++i) {
        EXPECT_EQ(d.segs[i].len, got.segs[i].len);
        EXPECT_EQ(d.segs[i].is_inline, got.segs[i].is_inline);
        if (!d.segs[i].is_inline) {
            EXPECT_EQ(d.segs[i].addr, got.segs[i].addr);
        }
    }
    ASSERT_EQ(160u, got.inline_len);
    EXPECT_EQ(0, memcmp(inline_bytes.data(), got.inline_data, 160));

    // A truncated record or a wrong total is rejected.
    RecordReader truncated(out.data(), out.size() - 1);
    EXPECT_FALSE(truncated.ReadDesc(&got));
    d.total_len += 1;
    std::vector<char> bad(DescSize(d));
    EncodeDesc(d, inline_bytes.data(), bad.data());
    RecordReader bad_reader(bad.data(), bad.size());
    EXPECT_FALSE(bad_reader.ReadDesc(&got));
}

TEST(UrmaBulkWireTest, rejects_incomplete_or_inconsistent_descriptors) {
    Desc d{};
    d.mode = MODE_PULL;
    d.nseg = 2;
    d.segs[0] = Seg{3, true, 0};
    d.segs[1] = Seg{4096, false, 4096};
    d.total_len = 4099;
    std::vector<char> out(DescSize(d));
    ASSERT_EQ(out.size(), EncodeDesc(d, "abc", out.data()));
    Desc got{};
    for (size_t n = 0; n < out.size(); ++n) {
        RecordReader reader(out.data(), n);
        EXPECT_FALSE(reader.ReadDesc(&got)) << "prefix length=" << n;
    }
    ++d.total_len;
    ASSERT_EQ(out.size(), EncodeDesc(d, "abc", out.data()));
    RecordReader wrong_total(out.data(), out.size());
    EXPECT_FALSE(wrong_total.ReadDesc(&got));
    d.segs[1].len = 0;
    d.total_len = 3;
    ASSERT_EQ(out.size(), EncodeDesc(d, "abc", out.data()));
    RecordReader zero_segment(out.data(), out.size());
    EXPECT_FALSE(zero_segment.ReadDesc(&got));
}

TEST(UrmaBulkWireTest, landing_pad_aligns_first_remote_segment) {
    Desc d;
    d.nseg = 3;
    d.segs[0] = Seg{70, true, 0};
    d.segs[1] = Seg{1 << 20, false, 0x1000};
    d.segs[2] = Seg{10, true, 0};
    EXPECT_EQ(LANDING_ALIGN - 70, LandingPad(d));
    EXPECT_EQ(0u, (LandingPad(d) + 70) % LANDING_ALIGN);
    d.segs[0] = Seg{1 << 20, false, 0x1000};
    EXPECT_EQ(0u, LandingPad(d));
    d.segs[0] = Seg{LANDING_ALIGN, true, 0};
    EXPECT_EQ(0u, LandingPad(d));
    EXPECT_EQ(MODE_PUSH_IMM, BaseMode(MODE_PUSH_IMM | MODE_FLAG_ALIGNED));
}

TEST(UrmaBulkWireTest, counted_records_split_by_space) {
    std::vector<uint32_t> ids;
    for (uint32_t i = 0; i < 10; ++i) {
        ids.push_back(i * 7);
    }
    char buf[64];
    size_t consumed = 0;
    // Room for the header and 3 items only.
    const size_t n = EncodeReleases(ids.data(), ids.size(),
                                    RECORD_HEADER_LEN + 3 * RELEASE_ITEM_LEN + 2,
                                    buf, &consumed);
    EXPECT_EQ(3u, consumed);
    EXPECT_EQ(RECORD_HEADER_LEN + 3 * RELEASE_ITEM_LEN, n);
    RecordReader reader(buf, n);
    std::vector<uint32_t> got;
    ASSERT_TRUE(reader.ReadReleases(&got));
    ASSERT_EQ(3u, got.size());
    EXPECT_EQ(14u, got[2]);

    GrantRec g[2] = {{1, 2, 8 << 20, 0x1000}, {3, 4, 4096, 0x2000}};
    SlotRef r[1] = {{7, 8}};
    char buf2[128];
    size_t off = EncodeGrants(g, 2, sizeof(buf2), buf2, &consumed);
    EXPECT_EQ(2u, consumed);
    off += EncodePushDones(r, 1, sizeof(buf2) - off, buf2 + off, &consumed);
    EXPECT_EQ(1u, consumed);
    RecordReader reader2(buf2, off);
    std::vector<GrantRec> grants;
    std::vector<SlotRef> dones;
    ASSERT_TRUE(reader2.ReadGrants(&grants));
    ASSERT_TRUE(reader2.ReadPushDones(&dones));
    EXPECT_TRUE(reader2.done());
    ASSERT_EQ(2u, grants.size());
    EXPECT_EQ(8u << 20, grants[0].cap);
    EXPECT_EQ(0x2000u, grants[1].addr);
    ASSERT_EQ(1u, dones.size());
    EXPECT_EQ(7, dones[0].slot);
    EXPECT_EQ(8, dones[0].gen);
}

TEST(UrmaBulkWireTest, wr_context_and_immediate) {
    const uint64_t ctx = MakeWrCtx(WR_READ, 255, 0xBEEF, 512 * 1024);
    EXPECT_EQ(static_cast<uint64_t>(WR_READ), WrCtxKind(ctx));
    EXPECT_EQ(255u, WrCtxIndex(ctx));
    EXPECT_EQ(0xBEEFu, WrCtxGen(ctx));
    EXPECT_EQ(512u * 1024, WrCtxLen(ctx));
    // Original stream/ack contexts keep kind 0.
    EXPECT_EQ(0u, WrCtxKind(1));

    const uint64_t imm = MakePushImm(12, 0xFFFF, MAX_CHUNK);
    EXPECT_TRUE(IsPushImm(imm));
    EXPECT_EQ(12u, PushImmSlot(imm));
    EXPECT_EQ(0xFFFFu, PushImmGen(imm));
    EXPECT_EQ(MAX_CHUNK, PushImmLen(imm));
    // Receive credits are small integers and never look like a push.
    EXPECT_FALSE(IsPushImm(64));
}

TEST(UrmaBulkWireTest, push_capability_matrix) {
    EXPECT_EQ(0u, LocalPushFlags(false, true, true, true));
    EXPECT_EQ(PUSH_SEND_TX, LocalPushFlags(true, false, false, false));
    for (uint32_t tx = 0; tx < 64; ++tx) {
        for (uint32_t rx = 0; rx < 64; ++rx) {
            Mode expected = MODE_PULL;
            if ((tx & PUSH_LAST_IMM_TX) && (rx & PUSH_LAST_IMM_RX)) {
                expected = MODE_PUSH_LAST_IMM;
            } else if ((tx & PUSH_IMM_TX) && (rx & PUSH_IMM_RX)) {
                expected = MODE_PUSH_IMM;
            } else if ((tx & PUSH_SEND_TX) && (rx & PUSH_SEND_RX)) {
                expected = MODE_PUSH_SEND;
            }
            EXPECT_EQ(expected, NegotiatePush(tx, rx, 4));
            EXPECT_EQ(expected, NegotiatePush(tx | 0xffffffc0u,
                                              rx | 0xffffffc0u, 4));
            for (uint32_t version = 0; version < 4; ++version) {
                EXPECT_EQ(MODE_PULL, NegotiatePush(tx, rx, version));
            }
        }
    }
}

TEST(UrmaBulkWireTest, hello_bulk_extension_roundtrip) {
    ParsedHello h;
    h.bulk_version = BULK_VERSION;
    h.bulk_flags = 0;
    h.bulk_max_inflight = MAX_INFLIGHT;
    h.bulk_max_msg = 64ull << 20;
    uint8_t buf[v2_wire::BULK_EXT_LEN];
    v2_wire::SerializeBulkExt(h, buf);
    ParsedHello got;
    ASSERT_TRUE(v2_wire::DeserializeBulkExt(buf, &got));
    EXPECT_EQ(h.bulk_version, got.bulk_version);
    EXPECT_EQ(0u, got.bulk_flags);
    EXPECT_EQ(h.bulk_max_inflight, got.bulk_max_inflight);
    EXPECT_EQ(h.bulk_max_msg, got.bulk_max_msg);
    buf[0] = 'X';
    ParsedHello untouched;
    EXPECT_FALSE(v2_wire::DeserializeBulkExt(buf, &untouched));
    EXPECT_EQ(0u, untouched.bulk_version);
}

// ---------------------------------------------------------------------------
// End to end over the URMA mock.
// ---------------------------------------------------------------------------

class BulkEchoService : public test::EchoService {
public:
    void BytesEcho1(google::protobuf::RpcController* cntl_base,
                    const test::BytesRequest* request,
                    test::BytesResponse* response,
                    google::protobuf::Closure* done) override {
        brpc::ClosureGuard done_guard(done);
        brpc::Controller* cntl = static_cast<brpc::Controller*>(cntl_base);
        response->set_databytes(request->databytes());
        // Echo the attachment by reference: it points into the landing frame.
        cntl->response_attachment().append(cntl->request_attachment());
    }
};

std::string Pattern(size_t len, uint32_t seed) {
    std::string s(len, '\0');
    uint32_t x = seed * 2654435761u + 1;
    for (size_t i = 0; i < len; ++i) {
        x = x * 1103515245u + 12345u;
        s[i] = static_cast<char>(x >> 24);
    }
    return s;
}

int64_t ReadCounter(const char* name) {
    const std::string v = bvar::Variable::describe_exposed(name);
    return v.empty() ? 0 : atoll(v.c_str());
}

class UrmaBulkEndToEnd : public ::testing::Test {
protected:
    static void SetUpTestCase() {
        // Keep the registered region small for CI machines.
        FLAGS_urma_bulk_enable = true;
        FLAGS_urma_buffer_count = 8192;     // 64MiB of 8KiB blocks
        FLAGS_urma_bulk_arena_mb = 512;
        FLAGS_urma_bulk_push_slots = 4;
        FLAGS_urma_bulk_push_slot_kb = 8 * 1024 + 64;
        FLAGS_urma_device = "mock_urma_device";
#ifdef URMA_BULK_TEST_SINGLE_SGE
        // Devices limited to one SGE per WR with 4KiB buffers: stream frames
        // are copied into staging buffers, bulk WRs are single-SGE anyway.
        FLAGS_urma_max_sge = 1;
        FLAGS_urma_buffer_size = 4096;
        // Also push requests into server-granted slots instead of letting
        // the server READ them, and signal pushes with WRITE_IMM (the default
        // binary covers WRITE + PUSH_DONE).
        FLAGS_urma_bulk_server_push_slots = 4;
        FLAGS_urma_bulk_push_imm = true;
#endif
#ifdef URMA_BULK_TEST_LAST_IMM
        // Pushes in both directions, signalled by one strong-order WRITE_IMM.
        FLAGS_urma_bulk_server_push_slots = 4;
        FLAGS_urma_bulk_push_last_imm = true;
#endif
        GlobalUrmaInitializeOrDie();
        s_available = IsUrmaAvailable() && GetBulkArena() != nullptr;
        if (!s_available) {
            return;
        }
        s_server = new brpc::Server;
        s_service = new BulkEchoService;
        ASSERT_EQ(0, s_server->AddService(s_service,
                                          brpc::SERVER_DOESNT_OWN_SERVICE));
        brpc::ServerOptions options;
        options.socket_mode = brpc::SOCKET_MODE_URMA;
        ASSERT_EQ(0, s_server->Start("127.0.0.1:0", &options));
        s_port = s_server->listen_address().port;
    }

    static void TearDownTestCase() {
        if (s_server) {
            s_server->Stop(0);
            s_server->Join();
            delete s_server;
            s_server = nullptr;
        }
        delete s_service;
        s_service = nullptr;
    }

    void InitChannel(brpc::Channel* channel,
                     const char* connection_type = nullptr) {
        brpc::ChannelOptions options;
        options.socket_mode = brpc::SOCKET_MODE_URMA;
        options.timeout_ms = 10000;
        options.max_retry = 0;
        if (connection_type != nullptr) {
            options.connection_type = connection_type;
        }
        const std::string addr = "127.0.0.1:" + std::to_string(s_port);
        ASSERT_EQ(0, channel->Init(addr.c_str(), &options));
    }

    static bool s_available;
    static int s_port;
    static brpc::Server* s_server;
    static BulkEchoService* s_service;
};

bool UrmaBulkEndToEnd::s_available = false;
int UrmaBulkEndToEnd::s_port = 0;
brpc::Server* UrmaBulkEndToEnd::s_server = nullptr;
BulkEchoService* UrmaBulkEndToEnd::s_service = nullptr;

TEST_F(UrmaBulkEndToEnd, push_legacy_and_invalid_completions) {
    ASSERT_TRUE(s_available);
    brpc::SocketId sid;
    brpc::SocketOptions options;
    ASSERT_EQ(0, brpc::Socket::Create(options, &sid));
    brpc::SocketUniquePtr socket;
    ASSERT_EQ(0, brpc::Socket::Address(sid, &socket));
    UrmaPushTestPeer::CheckLegacy(socket.get());
    UrmaPushTestPeer::CheckCompletions(socket.get());
    UrmaPushTestPeer::CheckMultiPieceImm(socket.get());
    socket->SetFailed();
}

TEST_F(UrmaBulkEndToEnd, push_revoke_order) {
    ASSERT_TRUE(s_available);
    brpc::SocketId sid;
    brpc::SocketOptions options;
    ASSERT_EQ(0, brpc::Socket::Create(options, &sid));
    brpc::SocketUniquePtr socket;
    ASSERT_EQ(0, brpc::Socket::Address(sid, &socket));
    UrmaPushTestPeer::CheckRevokeOrder(socket.get());
    UrmaPushTestPeer::CheckControlPacking(socket.get());
    UrmaPushTestPeer::CheckReturnedFrame(socket.get());
    socket->SetFailed();
}

TEST_F(UrmaBulkEndToEnd, push_permissions_on_wire) {
    ASSERT_TRUE(s_available);
    GFLAGS_NAMESPACE::FlagSaver saved;
    ASSERT_FALSE(bvar::Variable::describe_exposed("urma_mock_write_count").empty());
    ASSERT_FALSE(bvar::Variable::describe_exposed("urma_mock_write_imm_count").empty());
    for (int version : {2, 3}) {
        for (int mask = 0; mask < 4; ++mask) {
            SCOPED_TRACE(::testing::Message() << "version=" << version << " mask=" << mask);
            FLAGS_urma_client_handshake_version = version;
            FLAGS_urma_bulk_push_slots = (mask & 1) ? 4 : 0;
            FLAGS_urma_bulk_server_push_slots = (mask & 2) ? 4 : 0;
            const bool last = FLAGS_urma_bulk_push_last_imm;
            const bool imm = FLAGS_urma_bulk_push_imm && !last;
            brpc::Channel channel;
            brpc::ChannelOptions options;
            options.socket_mode = brpc::SOCKET_MODE_URMA;
            options.connection_group = "caps-" + std::to_string(version * 4 + mask);
            options.timeout_ms = 10000;
            options.max_retry = 0;
            const std::string addr = "127.0.0.1:" + std::to_string(s_port);
            ASSERT_EQ(0, channel.Init(addr.c_str(), &options));
            test::EchoService_Stub stub(&channel);
            test::BytesRequest req;
            req.set_databytes(Pattern(1u << 20, 71));
            const int64_t client = ReadCounter("urma_mock_client_write_count");
            const int64_t server = ReadCounter("urma_mock_server_write_count");
            const int64_t writes = ReadCounter("urma_mock_write_count");
            const int64_t imms = ReadCounter("urma_mock_write_imm_count");
            const int64_t pulls = ReadCounter("urma_bulk_tx_pull_count");
            const int64_t pushes = ReadCounter("urma_bulk_tx_push_count");
            for (int i = 0; i < 6; ++i) {
                brpc::Controller cntl;
                test::BytesResponse res;
                stub.BytesEcho1(&cntl, &req, &res, nullptr);
                ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
                ASSERT_TRUE(req.databytes() == res.databytes());
            }
            const int64_t pushed = ReadCounter("urma_bulk_tx_push_count") - pushes;
            EXPECT_EQ(12, pushed + ReadCounter("urma_bulk_tx_pull_count") - pulls);
            const int directions = (mask & 1) + ((mask >> 1) & 1);
            EXPECT_GE(pushed, 4 * directions);
            EXPECT_LE(pushed, 5 * directions);
            EXPECT_EQ(mask != 0 && !imm, ReadCounter("urma_mock_write_count") > writes);
            const int64_t notified = ReadCounter("urma_mock_write_imm_count") - imms;
            const int64_t requests = ReadCounter("urma_mock_client_write_count") - client;
            const int64_t responses = ReadCounter("urma_mock_server_write_count") - server;
            EXPECT_EQ((mask & 2) != 0, requests > 0);
            EXPECT_EQ((mask & 1) != 0, responses > 0);
            EXPECT_EQ(requests + responses,
                      ReadCounter("urma_mock_write_count") - writes + notified);
            if (imm && mask != 0) {
                EXPECT_GT(notified, pushed);
            } else {
                EXPECT_EQ(last ? pushed : 0, notified);
            }
        }
    }
}

TEST_F(UrmaBulkEndToEnd, sizes_through_stream_pull_and_push) {
    ASSERT_TRUE(s_available) << "URMA mock or bulk arena unavailable";
    brpc::Channel channel;
    InitChannel(&channel);
    test::EchoService_Stub stub(&channel);

    const int64_t pull0 = ReadCounter("urma_bulk_tx_pull_count");
    const int64_t push0 = ReadCounter("urma_bulk_tx_push_count");
    // Small sizes stay on the stream path; the rest move one-sidedly.
    const size_t sizes[] = {1, 1000, 31 * 1024, 100 * 1000, 512 * 1024 + 7,
                            2 * 1024 * 1024, 3 * 1024 * 1024 + 11,
                            8 * 1024 * 1024};
    for (size_t round = 0; round < 2; ++round) {
        for (size_t i = 0; i < sizeof(sizes) / sizeof(sizes[0]); ++i) {
            const size_t len = sizes[i];
            brpc::Controller cntl;
            test::BytesRequest req;
            test::BytesResponse res;
            const std::string body = Pattern(len, static_cast<uint32_t>(i));
            req.set_databytes(body);
            const std::string att = Pattern(len / 2 + 1, static_cast<uint32_t>(i + 100));
            cntl.request_attachment().append(att);
            stub.BytesEcho1(&cntl, &req, &res, nullptr);
            ASSERT_FALSE(cntl.Failed()) << "len=" << len << " "
                                        << cntl.ErrorText();
            ASSERT_EQ(len, res.databytes().size());
            ASSERT_TRUE(res.databytes() == body) << "len=" << len;
            ASSERT_EQ(att.size(), cntl.response_attachment().size());
            ASSERT_TRUE(cntl.response_attachment().to_string() == att)
                << "len=" << len;
        }
    }
    // Requests always PULL; responses PUSH once the client granted slots.
    EXPECT_GT(ReadCounter("urma_bulk_tx_pull_count"), pull0);
    EXPECT_GT(ReadCounter("urma_bulk_tx_push_count"), push0);
}

TEST_F(UrmaBulkEndToEnd, stream_survives_registered_pool_exhaustion) {
    ASSERT_TRUE(s_available) << "URMA mock or bulk arena unavailable";
    brpc::Channel channel;
    InitChannel(&channel);
    test::EchoService_Stub stub(&channel);

    // Establish both receive queues before exhausting the ordinary block pool.
    test::BytesRequest req;
    test::BytesResponse res;
    brpc::Controller warmup;
    const int64_t pull0 = ReadCounter("urma_bulk_tx_pull_count");
    req.set_databytes(Pattern(100 * 1024, 91));
    stub.BytesEcho1(&warmup, &req, &res, nullptr);
    ASSERT_FALSE(warmup.Failed()) << warmup.ErrorText();
    ASSERT_TRUE(res.databytes() == req.databytes());
    ASSERT_GT(ReadCounter("urma_bulk_tx_pull_count"), pull0);

    // Hold the registered blocks and send a slice of the first malloc block.
    // The stream payload is large enough to exercise receive replenishment.
    butil::IOBuf held;
    const std::string payload = Pattern(3000, 92);
    brpc::Controller cntl;
    {
        butil::IOBufAsZeroCopyOutputStream out(
            &held, static_cast<uint32_t>(butil::GetDefaultBlockSize()));
        for (int i = 0; i <= FLAGS_urma_buffer_count; ++i) {
            void* p = nullptr;
            int size = 0;
            ASSERT_TRUE(out.Next(&p, &size));
            if (!GetPoolSegFor(p)) {
                ASSERT_GE(size, static_cast<int>(payload.size()));
                memcpy(p, payload.data(), payload.size());
                ASSERT_EQ(payload.size(), held.append_to(
                    &cntl.request_attachment(), payload.size(), held.size() - size));
                break;
            }
        }
    }
    ASSERT_EQ(payload.size(), cntl.request_attachment().size());
    req.set_databytes("stream");
    res.Clear();
    stub.BytesEcho1(&cntl, &req, &res, nullptr);
    ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
    EXPECT_EQ(req.databytes(), res.databytes());
    EXPECT_TRUE(cntl.response_attachment().to_string() == payload);
}

TEST_F(UrmaBulkEndToEnd, serialization_threshold_and_fallback) {
    ASSERT_TRUE(s_available);
    const size_t threshold = BulkThreshold();
    test::BytesRequest req;
    req.set_databytes(Pattern(threshold, 3));
    const size_t overhead = req.ByteSizeLong() - threshold;
    for (size_t size : {threshold - 1, threshold, threshold + 1}) {
        req.set_databytes(Pattern(size - overhead, 3));
        ASSERT_EQ(size, req.ByteSizeLong());
        brpc::Controller cntl;
        butil::IOBuf body;
        brpc::policy::SerializeUrmaRpcRequest(&body, &cntl, &req);
        ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
        ASSERT_EQ(req.SerializeAsString(), body.to_string());
        const auto block = body.backing_block(0);
        EXPECT_EQ(size >= threshold,
                  GetBulkArena()->Contains(block.data(), block.size()));
        if (size >= threshold) {
            ASSERT_EQ(1u, body.backing_block_num());
            butil::IOBuf retained = body;
            body.clear();
            EXPECT_EQ(req.SerializeAsString(), retained.to_string());
        }
    }

    // A normal serializer must not opt in just because URMA is initialized.
    brpc::Controller normal;
    butil::IOBuf plain;
    brpc::policy::SerializeRpcRequest(&plain, &normal, &req);
    ASSERT_FALSE(normal.Failed());
    EXPECT_FALSE(GetBulkArena()->Contains(plain.backing_block(0).data(), 1));
    EXPECT_EQ(req.SerializeAsString(), plain.to_string());

    // Hold the largest extent without touching its pages. Leave less than
    // the configured receive reserve, but enough for the message itself.
    BulkArena* arena = GetBulkArena();
    const size_t largest = arena->largest_free();
    ASSERT_GT(largest, 2 * BulkArena::ARENA_PAGE_SIZE);
    butil::IOBuf held;
    ASSERT_NE(nullptr, AppendRegisteredBuffer(
                           &held, largest - BulkArena::ARENA_PAGE_SIZE));
    brpc::Controller fallback;
    butil::IOBuf body;
    brpc::policy::SerializeUrmaRpcRequest(&body, &fallback, &req);
    ASSERT_FALSE(fallback.Failed());
    EXPECT_EQ(plain.to_string(), body.to_string());
    EXPECT_FALSE(arena->Contains(body.backing_block(0).data(), 1));
}

TEST_F(UrmaBulkEndToEnd, compression_and_json_keep_normal_serializer) {
    ASSERT_TRUE(s_available);
    test::BytesRequest req;
    req.set_databytes(std::string(128 * 1024, 'a'));
    for (bool json : {false, true}) {
        brpc::Controller cntl;
        if (json) {
            cntl.set_request_content_type(brpc::CONTENT_TYPE_JSON);
        } else {
            cntl.set_request_compress_type(brpc::COMPRESS_TYPE_ZLIB);
        }
        butil::IOBuf plain;
        butil::IOBuf candidate;
        brpc::policy::SerializeRpcRequest(&plain, &cntl, &req);
        ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
        brpc::policy::SerializeUrmaRpcRequest(&candidate, &cntl, &req);
        ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
        ASSERT_FALSE(candidate.empty());
        EXPECT_EQ(plain.to_string(), candidate.to_string());
        EXPECT_FALSE(GetBulkArena()->Contains(candidate.backing_block(0).data(), 1));
    }
}

TEST_F(UrmaBulkEndToEnd, tcp_client_with_bulk_server) {
    ASSERT_TRUE(s_available);
    brpc::Channel channel;
    brpc::ChannelOptions options;
    options.socket_mode = brpc::SOCKET_MODE_TCP;
    options.timeout_ms = 10000;
    options.max_retry = 0;
    const std::string addr = "127.0.0.1:" + std::to_string(s_port);
    ASSERT_EQ(0, channel.Init(addr.c_str(), &options));
    test::EchoService_Stub stub(&channel);
    test::BytesRequest req;
    test::BytesResponse res;
    req.set_databytes(Pattern(2u << 20, 9));
    brpc::Controller cntl;
    stub.BytesEcho1(&cntl, &req, &res, nullptr);
    ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
    EXPECT_EQ(req.databytes(), res.databytes());
}

TEST_F(UrmaBulkEndToEnd, registered_protobuf_avoids_gather) {
    ASSERT_TRUE(s_available);
    brpc::Channel channel;
    InitChannel(&channel);
    test::EchoService_Stub stub(&channel);
    for (size_t len : {2u << 20, 8u << 20}) {
        test::BytesRequest req;
        test::BytesResponse res;
        req.set_databytes(Pattern(len, 51));
        brpc::Controller cntl;
        cntl.set_request_checksum_type(brpc::CHECKSUM_TYPE_CRC32C);
        cntl.set_request_checksum_attachment(true);
        cntl.request_attachment().append("check");
        const int64_t before = ReadCounter("urma_bulk_gather_bytes");
        const int64_t tx = ReadCounter("urma_bulk_tx_pull_count") +
                           ReadCounter("urma_bulk_tx_push_count");
        stub.BytesEcho1(&cntl, &req, &res, nullptr);
        ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
        EXPECT_EQ(req.databytes(), res.databytes());
        EXPECT_EQ("check", cntl.response_attachment().to_string());
        EXPECT_EQ(before, ReadCounter("urma_bulk_gather_bytes"));
        EXPECT_GE(ReadCounter("urma_bulk_tx_pull_count") +
                      ReadCounter("urma_bulk_tx_push_count"), tx + 2);
    }
}

// Leave enough space for a gather copy, but less than one maximum READ.
static void HoldArenaForGatherTest(butil::IOBuf* held) {
    const size_t keep = 4u << 20;
    BulkArena* arena = GetBulkArena();
    ASSERT_GT(arena->largest_free(), keep);
    for (;;) {
        const size_t largest = arena->largest_free();
        if (largest <= keep) {
            break;
        }
        ASSERT_NE(nullptr, AppendRegisteredBuffer(held, largest - keep));
    }
    ASSERT_GE(arena->largest_free(), 1u << 20);
}

TEST_F(UrmaBulkEndToEnd, rpc_survives_bulk_arena_pressure) {
    ASSERT_TRUE(s_available);
    brpc::Channel channel;
    InitChannel(&channel);
    test::EchoService_Stub stub(&channel);
    test::BytesRequest req;
    test::BytesResponse res;
    brpc::Controller warmup;
    req.set_databytes("warmup");
    stub.BytesEcho1(&warmup, &req, &res, nullptr);
    ASSERT_FALSE(warmup.Failed()) << warmup.ErrorText();

    butil::IOBuf held;
    ASSERT_NO_FATAL_FAILURE(HoldArenaForGatherTest(&held));
    const int64_t fallback = ReadCounter("urma_bulk_stream_fallback_count");
    const int64_t gathered = ReadCounter("urma_bulk_gather_bytes");
    brpc::Controller cntl;
    req.set_databytes(Pattern(256 * 1024, 87));
    stub.BytesEcho1(&cntl, &req, &res, nullptr);
    ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
    EXPECT_TRUE(req.databytes() == res.databytes());
    EXPECT_GE(ReadCounter("urma_bulk_stream_fallback_count"), fallback + 2);
    EXPECT_EQ(gathered, ReadCounter("urma_bulk_gather_bytes"));
    held.clear();

    // The same connection should resume one-sided transfers after pressure.
    const int64_t tx = ReadCounter("urma_bulk_tx_pull_count") +
                       ReadCounter("urma_bulk_tx_push_count");
    cntl.Reset();
    res.Clear();
    stub.BytesEcho1(&cntl, &req, &res, nullptr);
    ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
    EXPECT_TRUE(req.databytes() == res.databytes());
    EXPECT_GE(ReadCounter("urma_bulk_tx_pull_count") +
                  ReadCounter("urma_bulk_tx_push_count"), tx + 2);
}

TEST_F(UrmaBulkEndToEnd, overflow_gather_preserves_receive_reserve) {
    ASSERT_TRUE(s_available);
    brpc::Channel channel;
    InitChannel(&channel);
    test::EchoService_Stub stub(&channel);
    test::BytesRequest req;
    test::BytesResponse res;
    brpc::Controller warmup;
    req.set_databytes("warmup");
    stub.BytesEcho1(&warmup, &req, &res, nullptr);
    ASSERT_FALSE(warmup.Failed()) << warmup.ErrorText();

    brpc::Controller cntl;
    std::string expected;
    // Half-page slices cannot coalesce across page-aligned allocations.
    const size_t len = BulkArena::ARENA_PAGE_SIZE / 2;
    for (uint32_t i = 0; i <= MAX_SEGS; ++i) {
        void* p = AppendRegisteredBuffer(&cntl.request_attachment(), len);
        ASSERT_NE(nullptr, p);
        const std::string piece = Pattern(len, i);
        memcpy(p, piece.data(), len);
        expected.append(piece);
    }
    butil::IOBuf held;
    ASSERT_NO_FATAL_FAILURE(HoldArenaForGatherTest(&held));
    const int64_t fallback = ReadCounter("urma_bulk_stream_fallback_count");
    const int64_t gathered = ReadCounter("urma_bulk_gather_bytes");
    res.Clear();
    stub.BytesEcho1(&cntl, &req, &res, nullptr);
    ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
    EXPECT_TRUE(expected == cntl.response_attachment().to_string());
    EXPECT_GT(ReadCounter("urma_bulk_stream_fallback_count"), fallback);
    EXPECT_EQ(gathered, ReadCounter("urma_bulk_gather_bytes"));
}

TEST_F(UrmaBulkEndToEnd, completed_controller_retains_registered_body) {
    ASSERT_TRUE(s_available);
    brpc::Channel channel;
    InitChannel(&channel);
    test::EchoService_Stub stub(&channel);
    test::BytesRequest req;
    req.set_databytes(Pattern(2u << 20, 39));
    BulkArena* arena = GetBulkArena();
    for (bool reset : {true, false}) {
        size_t retained = 0;
        {
            brpc::Controller cntl;
            test::BytesResponse res;
            stub.BytesEcho1(&cntl, &req, &res, nullptr);
            ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
            EXPECT_TRUE(req.databytes() == res.databytes());
            retained = arena->used_bytes();
            ASSERT_GE(retained, req.ByteSizeLong());
            if (reset) {
                cntl.Reset();
                EXPECT_LE(arena->used_bytes(), retained - req.ByteSizeLong());
            }
        }
        EXPECT_LE(arena->used_bytes(), retained - req.ByteSizeLong());
    }
}

TEST_F(UrmaBulkEndToEnd, registered_attachment_is_zero_copy) {
    ASSERT_TRUE(s_available) << "URMA mock or bulk arena unavailable";
    brpc::Channel channel;
    InitChannel(&channel);
    test::EchoService_Stub stub(&channel);
    const size_t len = 4 * 1024 * 1024;
    const std::string att = Pattern(len, 77);
    butil::IOBuf registered;
    char* p = static_cast<char*>(AppendRegisteredBuffer(&registered, len));
    ASSERT_TRUE(p != nullptr);
    memcpy(p, att.data(), len);
    ASSERT_EQ(1u, registered.backing_block_num());

    const int64_t gathered0 = ReadCounter("urma_bulk_gather_bytes");
    brpc::Controller cntl;
    test::BytesRequest req;
    test::BytesResponse res;
    req.set_databytes("x");
    cntl.request_attachment().append(registered);
    stub.BytesEcho1(&cntl, &req, &res, nullptr);
    ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
    ASSERT_TRUE(cntl.response_attachment().to_string() == att);
    // Neither side copied the 4MiB attachment into a gather frame.
    EXPECT_LT(ReadCounter("urma_bulk_gather_bytes") - gathered0,
              static_cast<int64_t>(len));
}

struct AsyncCall {
    brpc::Controller cntl;
    test::BytesRequest req;
    test::BytesResponse res;
    std::string expect;
    bthread::CountdownEvent* event;
};

void OnAsyncDone(AsyncCall* call) {
    call->event->signal();
}

TEST_F(UrmaBulkEndToEnd, concurrent_mixed_sizes) {
    ASSERT_TRUE(s_available) << "URMA mock or bulk arena unavailable";
    brpc::Channel channel;
    InitChannel(&channel);
    test::EchoService_Stub stub(&channel);
    const int kCalls = 40;
    for (int round = 0; round < 3; ++round) {
        bthread::CountdownEvent event(kCalls);
        std::vector<AsyncCall*> calls;
        for (int i = 0; i < kCalls; ++i) {
            AsyncCall* call = new AsyncCall;
            call->event = &event;
            const size_t len = (i % 4 == 0) ? 3000
                             : (i % 4 == 1) ? 100 * 1024
                             : (i % 4 == 2) ? 2 * 1024 * 1024
                                            : 8 * 1024 * 1024 - 13;
            call->expect = Pattern(len, static_cast<uint32_t>(round * 1000 + i));
            call->req.set_databytes(call->expect);
            calls.push_back(call);
            stub.BytesEcho1(&call->cntl, &call->req, &call->res,
                            brpc::NewCallback(OnAsyncDone, call));
        }
        event.wait();
        for (AsyncCall* call : calls) {
            EXPECT_FALSE(call->cntl.Failed()) << call->cntl.ErrorText();
            EXPECT_TRUE(call->res.databytes() == call->expect)
                << "size=" << call->expect.size();
            delete call;
        }
    }
    // Every posted chunk was given back to the process-wide windows.
    for (int i = 0; i < 200 && (BulkReadScheduler().inflight() != 0 ||
                                BulkWriteScheduler().inflight() != 0); ++i) {
        bthread_usleep(10000);
    }
    EXPECT_EQ(0, BulkReadScheduler().inflight());
    EXPECT_EQ(0, BulkWriteScheduler().inflight());
}

// Concurrent calls on a pooled channel open several URMA connections at once.
// Their handshakes must not share one UrmaConnect: a shared one let a socket
// start writing before its handshake finished (ENOTCONN) and left another
// waiting forever (timeout).
TEST_F(UrmaBulkEndToEnd, pooled_connections_handshake_concurrently) {
    ASSERT_TRUE(s_available) << "URMA mock or bulk arena unavailable";
    brpc::Channel channel;
    InitChannel(&channel, "pooled");
    test::EchoService_Stub stub(&channel);
    const int kCalls = 10;
    for (int round = 0; round < 3; ++round) {
        bthread::CountdownEvent event(kCalls);
        std::vector<AsyncCall*> calls;
        for (int i = 0; i < kCalls; ++i) {
            AsyncCall* call = new AsyncCall;
            call->event = &event;
            call->expect = Pattern(2 * 1024 * 1024,
                                   static_cast<uint32_t>(round * 100 + i));
            call->req.set_databytes(call->expect);
            calls.push_back(call);
            stub.BytesEcho1(&call->cntl, &call->req, &call->res,
                            brpc::NewCallback(OnAsyncDone, call));
        }
        event.wait();
        for (AsyncCall* call : calls) {
            EXPECT_FALSE(call->cntl.Failed()) << call->cntl.ErrorText();
            EXPECT_TRUE(call->res.databytes() == call->expect);
            delete call;
        }
    }
}

// Closing a connection releases its bulk state on both ends, so the
// process-wide counters drop back to 0 once every channel is gone. The server
// side used to stay until the server exited: it never read the client's FIN,
// so its push slots stayed reserved and the connection kept a share of the
// push budget.
TEST_F(UrmaBulkEndToEnd, closed_connections_release_push_slots) {
    ASSERT_TRUE(s_available) << "URMA mock or bulk arena unavailable";
    gflags::FlagSaver flag_saver;
    // Let the server grant push slots as well, so both ends of a connection
    // reserve slot memory.
    FLAGS_urma_bulk_server_push_slots = 4;
    const int64_t grants0 = ReadCounter("urma_bulk_push_grant_count");
    {
        brpc::Channel channel;
        // A short connection is closed by the client right after its call.
        InitChannel(&channel, "short");
        test::EchoService_Stub stub(&channel);
        for (int i = 0; i < 3; ++i) {
            brpc::Controller cntl;
            test::BytesRequest req;
            test::BytesResponse res;
            const std::string body =
                Pattern(2 * 1024 * 1024, static_cast<uint32_t>(300 + i));
            req.set_databytes(body);
            stub.BytesEcho1(&cntl, &req, &res, nullptr);
            ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
            ASSERT_TRUE(res.databytes() == body);
        }
    }
    // Slots were granted for the 2MiB messages, so memory was reserved.
    EXPECT_GT(ReadCounter("urma_bulk_push_grant_count"), grants0);

    // Earlier tests closed their channels too, so nothing is left.
    for (int i = 0; i < 500 &&
                    (ReadCounter("urma_bulk_push_conns") != 0 ||
                     ReadCounter("urma_bulk_push_reserved_bytes") != 0);
         ++i) {
        bthread_usleep(10000);
    }
    EXPECT_EQ(0, ReadCounter("urma_bulk_push_conns"));
    EXPECT_EQ(0, ReadCounter("urma_bulk_push_reserved_bytes"));
    EXPECT_EQ(0, BulkReadScheduler().inflight());
    EXPECT_EQ(0, BulkWriteScheduler().inflight());
}

}  // namespace

#else  // BRPC_WITH_URMA

TEST(UrmaBulkTest, disabled) {}

#endif  // BRPC_WITH_URMA
