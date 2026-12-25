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

#include "brpc/urma/urma_endpoint.h"

#if BRPC_WITH_URMA

#include <sys/resource.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cstdio>
#include <cstring>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include <gflags/gflags.h>

#include "butil/atomicops.h"
#include "butil/iobuf.h"
#include "butil/logging.h"
#include "butil/macros.h"
#include "butil/sys_byteorder.h"
#include "butil/time.h"
#include "bthread/bthread.h"
#include "bthread/butex.h"
#include "bvar/bvar.h"

#include "urma_api.h"

#include "brpc/input_messenger.h"
#include "brpc/socket.h"
#include "brpc/urma/urma_bonding.h"
#include "brpc/urma/urma_handshake.h"
#include "brpc/urma/urma_handshake.pb.h"
#include "brpc/urma/urma_helper.h"
#include "brpc/urma_transport.h"

DECLARE_int32(task_group_ntags);

namespace brpc {
namespace urma {

// Flags used here are declared in urma_endpoint.h (urma_use_polling,
// urma_poller_num, urma_disable_bthread). Declare the rest here.
DECLARE_int32(urma_sq_size);
DECLARE_int32(urma_rq_size);
DECLARE_int32(urma_cqe_poll_once);
DECLARE_bool(urma_recv_zerocopy);
DECLARE_int32(urma_zerocopy_min_size);
DECLARE_int32(urma_prepared_jetty_cnt);
DECLARE_bool(urma_poller_yield);

// ---- Constants shared with the handshake module ----
static const int WAIT_TIMEOUT_MS = 50;
static const size_t HELLO_ACK_LEN = 4;
static const uint32_t HELLO_ACK_URMA_OK = 0x1;
static const size_t IOBUF_BLOCK_HEADER_LEN = sizeof(butil::IOBuf::Block);

// ---- Bulk path helpers ----
using namespace bulk_wire;

static bvar::Adder<int64_t> g_bulk_tx_pull("urma_bulk_tx_pull_count");
static bvar::Adder<int64_t> g_bulk_tx_push("urma_bulk_tx_push_count");
static bvar::Adder<int64_t> g_bulk_tx_bytes("urma_bulk_tx_bytes");
static bvar::Adder<int64_t> g_bulk_rx_bytes("urma_bulk_rx_bytes");
static bvar::Adder<int64_t> g_bulk_gather_bytes("urma_bulk_gather_bytes");
static bvar::Adder<int64_t> g_bulk_stream_fallback(
    "urma_bulk_stream_fallback_count");
// Stages of one bulk message, in microseconds:
//   pull_wait:  receiver got the DESC -> landing frame allocated, READs posted
//   pull_read:  READs posted -> last READ completed
//   push_write: sender submitted the WRITEs -> last WRITE completed
//   push_land:  receiver got the DESC -> whole pushed message landed
static bvar::LatencyRecorder g_bulk_pull_wait_us("urma_bulk_pull_wait_us");
static bvar::LatencyRecorder g_bulk_pull_read_us("urma_bulk_pull_read_us");
static bvar::LatencyRecorder g_bulk_push_write_us("urma_bulk_push_write_us");
static bvar::LatencyRecorder g_bulk_push_land_us("urma_bulk_push_land_us");
// Push slot memory (see "Push slot memory" in urma_bulk.h):
//   grant:         new slots granted on demand (re-grants not counted)
//   grant_refused: PULLs that wanted a slot but the budget, the fair share
//                  or the arena said no
//   revoke:        unused slots asked back from the peer
//   return:        revoked slots the peer gave back
//   shrink:        slots freed instead of re-granted under memory pressure
static bvar::Adder<int64_t> g_push_grants("urma_bulk_push_grant_count");
static bvar::Adder<int64_t> g_push_grant_refused(
    "urma_bulk_push_grant_refused_count");
static bvar::Adder<int64_t> g_push_revokes("urma_bulk_push_revoke_count");
static bvar::Adder<int64_t> g_push_returns("urma_bulk_push_return_count");
static bvar::Adder<int64_t> g_push_shrinks("urma_bulk_push_shrink_count");

// Oldest bulk protocol version this side still talks to.
static const uint32_t MIN_PEER_BULK_VERSION = 1;

// Refs at least this large in registered memory are sent without copying.
static const size_t ZERO_COPY_MIN_REF = 32 * 1024;
// A peer may still write into slots it was granted for a while after the
// connection is torn down. Their memory is reused only after this delay.
static const int64_t SLOT_QUARANTINE_US = 5 * 1000 * 1000;

static butil::atomic<uint64_t> g_next_bulk_epoch(1);

// Largest number of push slots one connection grants (slot indexes).
static const uint32_t MAX_PUSH_SLOTS = 1024;
// Only the synchronous mock currently guarantees no late remote writes.
using MockJettyObserver = void (*)(urma_jetty_t*, bool);
static std::atomic<MockJettyObserver> g_mock_jetty_observer{nullptr};
// How often the grant sweeper looks for idle push slots.
static const int64_t GRANT_SWEEP_INTERVAL_US = 50 * 1000;

// Connections that grant push slots, visited by the grant sweeper. Never
// destroyed: the sweeper may still run while the process exits.
struct PushConnRegistry {
    butil::Mutex mutex;
    std::unordered_set<SocketId> ids;
};
static PushConnRegistry& PushConns() {
    static PushConnRegistry* r = new PushConnRegistry;
    return *r;
}
static butil::atomic<int> g_push_conn_count(0);
static int PushConnCountForVar(void*) {
    return g_push_conn_count.load(butil::memory_order_relaxed);
}
static bvar::PassiveStatus<int> g_push_conns_var(
    "urma_bulk_push_conns", PushConnCountForVar, nullptr);

// Share of the push budget a connection may hold once memory gets short,
// and at least one slot of @cap bytes.
static uint64_t PushFairShare(uint32_t cap) {
    const int n =
        std::max(1, g_push_conn_count.load(butil::memory_order_relaxed));
    return std::max<uint64_t>(PushBudgetBytes() / n, cap);
}

// Capacity of a slot granted for messages of @len bytes: room for the
// landing pad, rounded up to arena pages. 0 if a slot cannot hold it.
static uint32_t SlotCapFor(uint32_t len, uint32_t max_cap) {
    if (len == 0 || len > max_cap) {
        return 0;
    }
    const uint64_t page = BulkArena::ARENA_PAGE_SIZE;
    const uint64_t cap =
        (static_cast<uint64_t>(len) + LANDING_ALIGN + page - 1) / page * page;
    return static_cast<uint32_t>(std::min<uint64_t>(cap, max_cap));
}

static uint16_t NextSlotGen(uint16_t gen) {
    gen = static_cast<uint16_t>(gen + 1);
    return gen == 0 ? 1 : gen;
}

// Why this process cannot use the bulk path, or nullptr if it can. Every
// bulk WR uses one SGE, so any max_sge works.
static const char* LocalBulkDisabledReason() {
    if (!FLAGS_urma_bulk_enable) {
        return "--urma_bulk_enable=false";
    }
    if (GetBulkArena() == nullptr) {
        return "no bulk arena (--urma_bulk_arena_mb=0 or registration failed)";
    }
    if (GetUrmaRecvBlockSize() < MIN_RECV_BLOCK) {
        return "--urma_buffer_size too small for a bulk descriptor";
    }
    return nullptr;
}

static bool LocalBulkCapable() {
    return LocalBulkDisabledReason() == nullptr;
}

static uint16_t LocalBulkSqCapacity() {
    if (!LocalBulkCapable()) {
        return 0;
    }
    return static_cast<uint16_t>(
        std::max(16, std::min(4096, static_cast<int>(FLAGS_urma_bulk_sq_size))));
}

static uint64_t LocalBulkMaxMsg() {
    BulkArena* arena = GetBulkArena();
    if (arena == nullptr) {
        return 0;
    }
    uint64_t max_msg = static_cast<uint64_t>(
        std::max(1, static_cast<int>(FLAGS_urma_bulk_max_msg_mb))) << 20;
    max_msg = std::min<uint64_t>(max_msg, arena->capacity() / 2);
    return std::min<uint64_t>(max_msg, 0xFFFFFFFFull - 4096);
}

// Serialization and both gather paths share the arena with inbound READs.
static size_t BulkReceiveReserve() {
    return LocalBulkMaxMsg() + LANDING_ALIGN;
}

bool UrmaEndpoint::CanSerializeBulk(const Socket* socket) {
    if (socket == nullptr) {
        return LocalBulkCapable();
    }
    if (socket->_socket_mode != SOCKET_MODE_URMA) {
        return false;
    }
    const auto* tp = static_cast<const UrmaTransport*>(socket->_transport.get());
    return tp && tp->_urma_state.load(butil::memory_order_acquire) ==
                     UrmaTransport::URMA_ON &&
           tp->_urma_ep && tp->_urma_ep->_framed.load(butil::memory_order_acquire);
}

void* UrmaEndpoint::TryAllocateBulkBody(butil::IOBuf* out, size_t size) {
    const size_t limit = LocalBulkMaxMsg();
    if (size < ZERO_COPY_MIN_REF || size < BulkThreshold() || size > limit) {
        return nullptr;
    }
    return AppendSerializationBuffer(out, size, BulkReceiveReserve());
}

// ---- Globals: prepared jetty pool + poller groups ----
struct PreparedJetty {
    UrmaResource* res;
};
static butil::Mutex g_prepared_mutex;
static UrmaResource* g_prepared_list = nullptr;  // singly-linked
static int g_prepared_cnt = 0;

static int PreparedJettyCount() {
    const int requested =
        std::max(0, std::min(FLAGS_urma_prepared_jetty_cnt, 1024));
    if (requested == 0) {
        return 0;
    }

    struct rlimit nofile;
    if (getrlimit(RLIMIT_NOFILE, &nofile) != 0 ||
        nofile.rlim_cur == RLIM_INFINITY) {
        return requested;
    }

    // In event mode each prepared JFCE consumes a file descriptor. Keep room
    // for one TCP fd per future URMA connection and for brpc/system internals.
    static const rlim_t kReservedFdCount = 64;
    const rlim_t max_prepared =
        nofile.rlim_cur > kReservedFdCount
            ? (nofile.rlim_cur - kReservedFdCount) / 2
            : 0;
    if (max_prepared >= static_cast<rlim_t>(requested)) {
        return requested;
    }

    LOG(WARNING) << "Cap URMA prepared jetty count from " << requested
                 << " to " << max_prepared
                 << " due to RLIMIT_NOFILE=" << nofile.rlim_cur;
    return static_cast<int>(max_prepared);
}

std::vector<UrmaEndpoint::PollerGroup> UrmaEndpoint::_poller_groups;

// ============================================================================
// UrmaResource lifecycle.
// ============================================================================

UrmaResource::~UrmaResource() {
    if (remote_jetty) {
        urma_unimport_jetty(remote_jetty);
    }
    if (remote_seg) {
        urma_unimport_seg(remote_seg);
    }
    if (jetty) {
        urma_delete_jetty(jetty);
    }
    if (jfr) {
        urma_delete_jfr(jfr);
    }
    if (jfc) {
        urma_delete_jfc(jfc);
    }
    if (jfce) {
        urma_delete_jfce(jfce);
    }
}

// ============================================================================
// Constructor / destructor / Reset.
// ============================================================================

UrmaEndpoint::UrmaEndpoint(Socket* s)
    : _socket(s),
      _state(UNINIT),
      _handshake_version(0),
      _resource(nullptr) {
    _sq_size = static_cast<uint16_t>(
        std::max(16, std::min(4096, static_cast<int>(FLAGS_urma_sq_size))));
    _rq_size = static_cast<uint16_t>(
        std::max(16, std::min(4096, static_cast<int>(FLAGS_urma_rq_size))));
    _input_processor.Init(s, InputMessengerProcessor::STREAM_URMA_JETTY);
    _bulk_sq_capacity = LocalBulkSqCapacity();
    _read_butex = bthread::butex_create_checked<butil::atomic<int>>();
    _read_butex->store(0, butil::memory_order_relaxed);
}

UrmaEndpoint::~UrmaEndpoint() {
    DeallocateResources();
    if (_read_butex) {
        bthread::butex_destroy(_read_butex);
        _read_butex = nullptr;
    }
}

void UrmaEndpoint::Reset() {
    DeallocateResources();
    _input_processor.Reset();
    _state = UNINIT;
    _handshake_version = 0;
    _remote_recv_block_size = 0;
    _local_window_capacity = 0;
    _remote_window_capacity = 0;
    _remote_rq_window_size.store(0, butil::memory_order_relaxed);
    _sq_window_size.store(0, butil::memory_order_relaxed);
    _new_rq_wrs.store(0, butil::memory_order_relaxed);
    _sq_imm_window_size = 0;
    _sq_current = 0;
    _sq_sent = 0;
    _rq_received = 0;
    _pending_received_bytes.store(0, butil::memory_order_relaxed);
    _tx_blocked.store(false, butil::memory_order_relaxed);
    _sbuf.clear();
    _rbuf.clear();
    _rbuf_data.clear();
    _read_butex->store(0, butil::memory_order_relaxed);
}

// ============================================================================
// Handshake IO helpers (ReadFromFd / WriteToFd / PushBackToReadBuf).
// Modeled on RdmaEndpoint::ReadFromFdLoop / WriteToFdLoop.
// ============================================================================

int UrmaEndpoint::ReadFromFd(void* data, size_t len) {
    char* p = static_cast<char*>(data);
    size_t received = 0;
    while (received < len) {
        const int expected_val = _read_butex->load(butil::memory_order_acquire);
        const timespec duetime = butil::milliseconds_from_now(WAIT_TIMEOUT_MS);
        const int fd = _socket->fd();
        const ssize_t nr = read(fd, p + received, len - received);
        if (nr < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                int rc = bthread::butex_wait(_read_butex, expected_val, &duetime);
                if (rc < 0 && errno != EWOULDBLOCK && errno != ETIMEDOUT) {
                    return -1;
                }
                continue;
            }
            return -1;
        }
        if (nr == 0) {
            errno = EEOF;
            return -1;
        }
        received += nr;
    }
    return 0;
}

void UrmaEndpoint::PushBackToReadBuf(const void* data, size_t len) {
    _socket->fd_input_processor().read_buf().append(data, len);
}

int UrmaEndpoint::WriteToFd(void* data, size_t len) {
    char* p = static_cast<char*>(data);
    size_t written = 0;
    while (written < len) {
        const timespec duetime = butil::milliseconds_from_now(WAIT_TIMEOUT_MS);
        const int fd = _socket->fd();
        const ssize_t nw = write(fd, p + written, len - written);
        if (nw >= 0) {
            written += nw;
            continue;
        }
        if (errno != EAGAIN && errno != EWOULDBLOCK) {
            return -1;
        }
        if (_socket->WaitEpollOut(fd, true, &duetime, false) != 0 && errno != ETIMEDOUT) {
            return -1;
        }
    }
    return 0;
}

// ============================================================================
// Hello builders / parsers.
// ============================================================================

void UrmaEndpoint::MakeLocalParsedHello(ParsedHello* out) const {
    *out = ParsedHello{};  // value-initialize (avoids memset on non-trivial type)
    out->buffer_size = static_cast<uint32_t>(GetUrmaRecvBlockSize());
    out->recv_buffer_cnt = _rq_size - 1;
    if (_resource && _resource->jetty) {
        out->jetty_id = _resource->jetty->jetty_id.id;
        out->uasid = _resource->jetty->jetty_id.uasid;
        const urma_eid_t* local_eid = GetUrmaLocalEid();
        const uint8_t* advertised_eid =
            local_eid != nullptr
                ? local_eid->raw
                : _resource->jetty->jetty_id.eid.raw;
        std::memcpy(out->eid, advertised_eid, 16);
    }
    out->tp_type = static_cast<uint8_t>(URMA_CTP);
    // The bulk path is advertised only when its control buffers exist, so a
    // peer that agrees can always rely on it.
    if (_ctrl_region != nullptr && LocalBulkCapable()) {
        out->bulk_version = BULK_VERSION;
        out->bulk_flags = _local_bulk_flags;
        out->bulk_max_inflight = MAX_INFLIGHT;
        out->bulk_max_msg = LocalBulkMaxMsg();
    }
    // Pool segment: flatten g_pool_seg's seg fields.
    urma_target_seg_t* pool = GetPoolSegFor(nullptr);
    if (pool) {
        std::memcpy(out->seg_eid, pool->seg.ubva.eid.raw, 16);
        out->seg_uasid = pool->seg.ubva.uasid;
        out->seg_va = pool->seg.ubva.va;
        out->seg_len = pool->seg.len;
        out->seg_token_id = pool->seg.token_id;
    }
}

void UrmaEndpoint::FillLocalHelloV2(v2_wire::HelloMessage* out) const {
    *out = v2_wire::HelloMessage{};  // value-initialize
    out->msg_len = v2_wire::HELLO_PACKET_LEN;
    out->hello_ver = v2_wire::HELLO_V2_VERSION;
    out->impl_ver = v2_wire::IMPL_V2_VERSION;
    ParsedHello p;
    MakeLocalParsedHello(&p);
    out->buffer_size = p.buffer_size;
    out->recv_buffer_cnt = p.recv_buffer_cnt;
    out->jetty_id = p.jetty_id;
    std::memcpy(out->eid, p.eid, 16);
    out->uasid = p.uasid;
    out->tp_type = p.tp_type;
    std::memcpy(out->seg_eid, p.seg_eid, 16);
    out->seg_uasid = p.seg_uasid;
    out->seg_va = p.seg_va;
    out->seg_len = p.seg_len;
    out->seg_token_id = p.seg_token_id;
}

void UrmaEndpoint::FillLocalHelloV3(UrmaHello* out) const {
    ParsedHello p;
    MakeLocalParsedHello(&p);
    out->set_buffer_size(p.buffer_size);
    out->set_recv_buffer_cnt(p.recv_buffer_cnt);
    out->set_jetty_id(p.jetty_id);
    out->set_eid(p.eid, 16);
    out->set_uasid(p.uasid);
    out->set_tp_type(p.tp_type);
    out->set_seg_eid(p.seg_eid, 16);
    out->set_seg_uasid(p.seg_uasid);
    out->set_seg_va(p.seg_va);
    out->set_seg_len(p.seg_len);
    out->set_seg_token_id(p.seg_token_id);
    if (p.bulk_version > 0) {
        out->set_bulk_version(p.bulk_version);
        out->set_bulk_flags(p.bulk_flags);
        out->set_bulk_max_inflight(p.bulk_max_inflight);
        out->set_bulk_max_msg(p.bulk_max_msg);
    }
}

int UrmaEndpoint::WriteHelloV3(const UrmaHello& msg) {
    butil::IOBuf packet;
    packet.append("URM3", 4);
    std::string body;
    if (!msg.SerializeToString(&body)) {
        LOG(ERROR) << "Fail to serialize UrmaHello";
        return -1;
    }
    uint32_t pb_size_be = butil::HostToNet32(static_cast<uint32_t>(body.size()));
    packet.append(&pb_size_be, sizeof(pb_size_be));
    packet.append(body);
    return WriteToFd(packet);
}

int UrmaEndpoint::WriteToFd(butil::IOBuf& data) {
    // Write out the IOBuf in a single WriteToFd-style loop.
    while (!data.empty()) {
        const timespec duetime = butil::milliseconds_from_now(WAIT_TIMEOUT_MS);
        const int fd = _socket->fd();
        const ssize_t nw = data.cut_into_file_descriptor(fd);
        if (nw >= 0) {
            continue;
        }
        if (errno != EAGAIN && errno != EWOULDBLOCK) {
            return -1;
        }
        if (_socket->WaitEpollOut(fd, true, &duetime, false) != 0 && errno != ETIMEDOUT) {
            return -1;
        }
    }
    return 0;
}

int UrmaEndpoint::ReadAndParseHelloV3(ParsedHello* out, bool* negotiated) {
    *negotiated = false;
    uint32_t pb_size_be = 0;
    if (ReadFromFd(&pb_size_be, sizeof(pb_size_be)) < 0) {
        return -1;
    }
    const uint32_t pb_size = butil::NetToHost32(pb_size_be);
    if (pb_size == 0 || pb_size > 4096) {
        return 0;
    }
    std::string body(pb_size, '\0');
    if (ReadFromFd(&body[0], pb_size) < 0) {
        return -1;
    }
    UrmaHello msg;
    if (!msg.ParseFromArray(body.data(), static_cast<int>(body.size()))) {
        return 0;
    }
    if (msg.eid().size() != 16 || msg.seg_eid().size() != 16) {
        return 0;
    }
    out->buffer_size = msg.buffer_size();
    out->recv_buffer_cnt = msg.recv_buffer_cnt();
    out->jetty_id = msg.jetty_id();
    std::memcpy(out->eid, msg.eid().data(), 16);
    out->uasid = msg.uasid();
    out->tp_type = static_cast<uint8_t>(msg.tp_type());
    std::memcpy(out->seg_eid, msg.seg_eid().data(), 16);
    out->seg_uasid = msg.seg_uasid();
    out->seg_va = msg.seg_va();
    out->seg_len = msg.seg_len();
    out->seg_token_id = msg.seg_token_id();
    out->bulk_version = msg.bulk_version();
    out->bulk_flags = msg.bulk_flags();
    out->bulk_max_inflight = msg.bulk_max_inflight();
    out->bulk_max_msg = msg.bulk_max_msg();
    if (!ValidHello(*out)) {
        return 0;
    }
    *negotiated = true;
    return 0;
}

// ============================================================================
// Allocate / deallocate per-connection resources.
// ============================================================================

int UrmaEndpoint::AllocateResources() {
    if (_resource) {
        return 0;
    }
    urma_context_t* ctx = GetUrmaContext();
    if (!ctx) {
        errno = ENODEV;
        return -1;
    }

    _resource = new (std::nothrow) UrmaResource();
    if (!_resource) {
        return -1;
    }

    // Try the prepared pool first (sized sq/rq match).
    if (_sq_size <= static_cast<uint16_t>(FLAGS_urma_sq_size) &&
        _rq_size <= static_cast<uint16_t>(FLAGS_urma_rq_size)) {
        BAIDU_SCOPED_LOCK(g_prepared_mutex);
        if (g_prepared_list) {
            UrmaResource* next = g_prepared_list->next;
            delete _resource;
            _resource = g_prepared_list;
            g_prepared_list = next;
            _resource->next = nullptr;
            --g_prepared_cnt;
        }
    }

    if (!_resource->jfc) {
        // The SDK requires every JFC to reference a JFCE. Polling mode does
        // not arm or consume it, but still supplies the required object.
        _resource->jfce = urma_create_jfce(ctx);
        if (!_resource->jfce ||
            (!FLAGS_urma_use_polling && _resource->jfce->fd < 0)) {
            LOG(ERROR) << "Fail to create a usable URMA JFCE";
            errno = ENODEV;
            return -1;
        }

        urma_jfc_cfg_t jfc_cfg{};
        jfc_cfg.depth =
            static_cast<uint32_t>(_sq_size + _bulk_sq_capacity + _rq_size);
        jfc_cfg.jfce = _resource->jfce;
        _resource->jfc = urma_create_jfc(ctx, &jfc_cfg);
        if (!_resource->jfc) {
            PLOG(ERROR) << "urma_create_jfc";
            return -1;
        }

        urma_jfr_cfg_t jfr_cfg{};
        jfr_cfg.depth = static_cast<uint32_t>(_rq_size);
        jfr_cfg.trans_mode = URMA_TM_RM;
        jfr_cfg.max_sge = 1;
        jfr_cfg.min_rnr_timer = URMA_TYPICAL_MIN_RNR_TIMER;
        jfr_cfg.jfc = _resource->jfc;
        _resource->jfr = urma_create_jfr(ctx, &jfr_cfg);
        if (!_resource->jfr) {
            PLOG(ERROR) << "urma_create_jfr";
            return -1;
        }

        urma_jetty_cfg_t jetty_cfg{};
        jetty_cfg.flag.bs.share_jfr = 1;
        jetty_cfg.jfs_cfg.depth =
            static_cast<uint32_t>(_sq_size + _bulk_sq_capacity);
        jetty_cfg.jfs_cfg.trans_mode = URMA_TM_RM;
        jetty_cfg.jfs_cfg.priority = GetUrmaJettyPriority();
        jetty_cfg.jfs_cfg.max_sge =
            static_cast<uint8_t>(GetUrmaMaxSge());
        jetty_cfg.jfs_cfg.rnr_retry = URMA_TYPICAL_RNR_RETRY;
        jetty_cfg.jfs_cfg.err_timeout = URMA_TYPICAL_ERR_TIMEOUT;
        jetty_cfg.jfs_cfg.jfc = _resource->jfc;
        jetty_cfg.shared.jfr = _resource->jfr;
        jetty_cfg.shared.jfc = _resource->jfc;
        _resource->jetty = urma_create_jetty(ctx, &jetty_cfg);
        if (!_resource->jetty) {
            PLOG(ERROR) << "urma_create_jetty";
            return -1;
        }
    }

    _sbuf.resize(_sq_size - RESERVED_WR_NUM);
    // Control buffers and stream frame headers of the bulk path. They are
    // allocated before the hello is built so the hello advertises the bulk
    // path only when it can really be used.
    if (_bulk_sq_capacity > 0 && _ctrl_region == nullptr) {
        const size_t stream_slots = _sq_size - RESERVED_WR_NUM;
        const uint32_t stage_size =
            GetUrmaMaxSge() < 2
                ? static_cast<uint32_t>(GetUrmaRecvBlockSize())
                : 0;
        const size_t region =
            static_cast<size_t>(CTRL_BUF_NUM) * CTRL_BUF_SIZE +
            stream_slots * FRAME_HEADER_LEN + stream_slots * stage_size;
        BulkArena* arena = GetBulkArena();
        _ctrl_region = arena ? static_cast<char*>(arena->Allocate(region))
                             : nullptr;
        if (_ctrl_region == nullptr) {
            LOG(WARNING) << "No bulk arena memory for control buffers; "
                            "connection uses SEND only: "
                         << _socket->description();
        } else {
            _stream_headers = _ctrl_region +
                              static_cast<size_t>(CTRL_BUF_NUM) * CTRL_BUF_SIZE;
            if (stage_size > 0) {
                _stream_stage = _stream_headers + stream_slots * FRAME_HEADER_LEN;
                _stream_stage_size = stage_size;
            }
        }
    }
    // Client sends first, server applies the remote hello first. Both paths
    // must advertise exactly the flags that they use for negotiation.
    const int slots = _socket->CreatedByConnect()
                          ? FLAGS_urma_bulk_push_slots
                          : FLAGS_urma_bulk_server_push_slots;
    _local_push_slots = std::min<uint32_t>(MAX_PUSH_SLOTS, std::max(0, slots));
    const auto observer = g_mock_jetty_observer.load(std::memory_order_acquire);
    if (observer) {
        observer(_resource->jetty, _socket->CreatedByConnect());
    }
    _local_bulk_flags = LocalPushFlags(observer != nullptr, _local_push_slots != 0,
                                      FLAGS_urma_bulk_push_imm,
                                      FLAGS_urma_bulk_push_last_imm);
    _rbuf.resize(_rq_size);
    _rbuf_data.resize(_rq_size, nullptr);

    // Wrap the JFCE fd in a brpc Socket so PollCq is driven by epoll.
    if (!FLAGS_urma_use_polling) {
        if (!_resource->jfce || _resource->jfce->fd < 0) {
            LOG(ERROR) << "Prepared URMA resource has no usable JFCE";
            errno = ENODEV;
            return -1;
        }
        if (ReqNotifyCq() != 0) {
            return -1;
        }
        SocketOptions options;
        options.user = this;
        options.keytable_pool = _socket->keytable_pool();
        options.fd = _resource->jfce->fd;
        options.on_edge_triggered_events = PollCq;
        if (Socket::Create(options, &_cq_sid) < 0) {
            PLOG(ERROR) << "Fail to create CQ socket";
            return -1;
        }
    } else {
        // Polling mode: synthetic carrier socket (no fd).
        SocketOptions options;
        options.user = this;
        options.keytable_pool = _socket->keytable_pool();
        options.on_edge_triggered_events = PollCq;
        if (Socket::Create(options, &_cq_sid) < 0) {
            PLOG(ERROR) << "Fail to create CQ socket (polling)";
            return -1;
        }
        PollerAddCqSid();
    }
    return 0;
}

void UrmaEndpoint::DeallocateResources() {
    if (!_resource) {
        ReleaseBulkMemory();
        return;
    }

    // No new bulk chunk may be posted once the jetty starts going away.
    StopBulkScheduling();

    if (FLAGS_urma_use_polling) {
        PollerRemoveCqSid();
    }

    // Tear down the CQ socket so the EventDispatcher stops calling PollCq.
    if (_cq_sid != INVALID_SOCKET_ID) {
        SocketUniquePtr s;
        if (Socket::Address(_cq_sid, &s) == 0) {
            if (s->fd() >= 0) {
                s->_io_event.RemoveConsumer(s->_fd);
            }
            s->_user = nullptr;  // Do not release user (this UrmaEndpoint).
            s->_fd = -1;  // Already removed fd from epoll.
            s->SetFailed();
        }
        _cq_sid = INVALID_SOCKET_ID;
    }

    // Reusing a Jetty requires a driver-supported RESET plus a complete JFC
    // drain. Until that lifecycle is implemented, prepared resources are
    // one-shot: they accelerate connection setup but are destroyed on close.
    delete _resource;
    _resource = nullptr;

    // The jetty is gone, so the local NIC no longer touches bulk memory.
    ReleaseBulkMemory();
}

// ============================================================================
// ImportPeer: the critical import_seg-before-import_jetty sequence.
// ============================================================================

int UrmaEndpoint::ImportPeer(const ParsedHello& peer) {
    urma_context_t* ctx = GetUrmaContext();
    if (!ctx) {
        errno = ENODEV;
        return -1;
    }

    // 1. urma_import_seg FIRST so the kernel establishes TP routing for the
    //    remote EID. Without this the first SEND is rejected by hardware with
    //    URMA_CR_RNR_RETRY_CNT_EXC_ERR.
    urma_seg_t peer_seg{};
    std::memcpy(peer_seg.ubva.eid.raw, peer.seg_eid, 16);
    peer_seg.ubva.uasid = peer.seg_uasid;
    peer_seg.ubva.va = peer.seg_va;
    peer_seg.len = peer.seg_len;
    peer_seg.token_id = peer.seg_token_id;
    urma_token_t seg_token{};
    urma_import_seg_flag_t seg_flag{};
    seg_flag.bs.cacheable = URMA_NON_CACHEABLE;
    seg_flag.bs.access = URMA_ACCESS_READ | URMA_ACCESS_WRITE | URMA_ACCESS_ATOMIC;
    seg_flag.bs.mapping = URMA_SEG_NOMAP;
    _resource->remote_seg = urma_import_seg(ctx, &peer_seg, &seg_token, 0, seg_flag);
    if (!_resource->remote_seg) {
        PLOG(ERROR) << "urma_import_seg failed";
        return -1;
    }

    // 2. urma_import_jetty.
    urma_rjetty_t remote{};
    std::memcpy(remote.jetty_id.eid.raw, peer.eid, 16);
    remote.jetty_id.uasid = peer.uasid;
    remote.jetty_id.id = peer.jetty_id;
    remote.trans_mode = URMA_TM_RM;
    remote.type = URMA_JETTY;
    if (peer.tp_type > static_cast<uint8_t>(URMA_UTP)) {
        errno = EPROTO;
        return -1;
    }
    remote.tp_type = static_cast<urma_tp_type_t>(peer.tp_type);

    urma_token_t token{};
    const bool use_bonding_extension =
        IsUrmaBondingDevice() && remote.trans_mode == URMA_TM_RM;
    errno = 0;
    if (use_bonding_extension) {
#if BRPC_URMA_HAS_BONDING_EXT
        // The bonding provider needs the local jetty to associate its send
        // path with the imported target. A plain import may return success
        // without setting that association, leaving traffic one-way only.
        bondp_rjetty_t bonding_remote{};
        bonding_remote.base = remote;
        bonding_remote.base.flag.bs.has_drv_ext = 1;
        bonding_remote.jetty = _resource->jetty;
        _resource->remote_jetty =
            urma_import_jetty(ctx, &bonding_remote.base, &token);
#else
        LOG(ERROR) << "Bonding remote jetty import requires provider header "
                      "urma_ubagg.h";
        errno = ENOTSUP;
#endif
    } else {
        _resource->remote_jetty = urma_import_jetty(ctx, &remote, &token);
    }
    if (!_resource->remote_jetty) {
        if (errno == 0) {
            errno = EIO;
        }
        char remote_eid[URMA_EID_STR_LEN + 1] = {};
        std::snprintf(remote_eid, sizeof(remote_eid), EID_FMT,
                      EID_RAW_ARGS(peer.eid));
        PLOG(ERROR) << "urma_import_jetty failed"
                    << " remote_eid=" << remote_eid
                    << " remote_uasid=" << peer.uasid
                    << " remote_jetty_id=" << peer.jetty_id
                    << " trans_mode=" << remote.trans_mode
                    << " tp_type=" << remote.tp_type
                    << " bonding_extension=" << use_bonding_extension;
        return -1;
    }
    return 0;
}

// ============================================================================
// Send / recv data path.
// ============================================================================

// Private IOBuf accessor mirroring RdmaIOBuf: reach into IOBuf block refs to
// build a urma_sge_t directly, without memcpy.
class UrmaIOBuf : private butil::IOBuf {
    friend class ::brpc::urma::UrmaEndpoint;
public:
    using butil::IOBuf::_ref_num;
    using butil::IOBuf::_ref_at;
    using butil::IOBuf::fetch1;
    using butil::IOBuf::get_first_data_meta;
    using butil::IOBuf::cutn;
    using butil::IOBuf::pop_front;
    // Build the SGE for the current head block.
    // Returns bytes added, or -1 (errno set).
    ssize_t cut_into_sglist(urma_sge_t* sglist, size_t* sge_index,
                            butil::IOBuf* to, size_t max_sge,
                            size_t max_len) {
        size_t len = 0;
        while (*sge_index < max_sge && len < max_len && _ref_num() != 0) {
            butil::IOBuf::BlockRef const& r = _ref_at(0);
            const void* start = fetch1();
            urma_target_seg_t* tseg =
                GetPoolSegFor(const_cast<void*>(start));
            if (!tseg) {
                // User-registered memory: look up the seg handle.
                uint64_t meta = get_first_data_meta();
                if (meta != 0) {
                    tseg = reinterpret_cast<urma_target_seg_t*>(
                        static_cast<uintptr_t>(meta));
                }
            }
            size_t this_len = r.length;
            if (len + this_len > max_len) {
                this_len = max_len - len;
            }
            if (!tseg && !GetBulkArena()) {
                errno = ERDMAMEM;
                return -1;
            }
            if (!tseg) {
                // The ordinary pool may already be exhausted. Keep an arena
                // slice in the SQ slot until this SEND completes.
                void* dst = AppendRegisteredBuffer(to, this_len);
                if (!dst) {
                    errno = ENOMEM;
                    return -1;
                }
                std::memcpy(dst, start, this_len);
                sglist[*sge_index].addr = reinterpret_cast<uint64_t>(dst);
                sglist[*sge_index].len = static_cast<uint32_t>(this_len);
                sglist[*sge_index].tseg = GetPoolSegFor(dst);
                pop_front(this_len);
            } else {
                sglist[*sge_index].addr = reinterpret_cast<uint64_t>(start);
                sglist[*sge_index].len = static_cast<uint32_t>(this_len);
                sglist[*sge_index].tseg = tseg;
                cutn(to, this_len);
            }
            len += this_len;
            (*sge_index)++;
        }
        return static_cast<ssize_t>(len);
    }
};

ssize_t UrmaEndpoint::CutFromIOBufList(butil::IOBuf** from, size_t ndata) {
    if (!_resource || !_resource->jetty || !_resource->remote_jetty) {
        errno = ENOTCONN;
        return -1;
    }
    // On a bulk-enabled connection every SEND starts with a frame header
    // (one extra SGE), and large messages leave through SendBulk().
    const bool framed = _framed.load(butil::memory_order_acquire);
    int max_sge = GetUrmaMaxSge();
    if (max_sge < 1) {
        max_sge = 1;
    }

    urma_sge_t* sglist = static_cast<urma_sge_t*>(
        alloca(sizeof(urma_sge_t) * max_sge));
    if (!sglist) {
        errno = ENOMEM;
        return -1;
    }
    std::memset(sglist, 0, sizeof(urma_sge_t) * max_sge);

    size_t current = 0;
    ssize_t total_len = 0;
    // A message the bulk path could not take in this call (no arena memory
    // for gathering); it goes through the stream path instead.
    const butil::IOBuf* stream_fallback = nullptr;
    while (current < ndata) {
        if (from[current]->empty()) {
            ++current;
            continue;
        }
        if (framed && from[current] != stream_fallback &&
            QualifiesForBulk(from[current]->size())) {
            const ssize_t n = SendBulk(from[current]);
            if (n > 0) {
                total_len += n;
                ++current;
                continue;
            }
            if (n < 0) {
                if (errno == EAGAIN && total_len > 0) {
                    break;
                }
                return -1;
            }
            stream_fallback = from[current];
        }

        uint16_t sq_wnd = _sq_window_size.load(butil::memory_order_relaxed);
        if (sq_wnd == 0 || !TryAcquire(&_remote_rq_window_size, 1)) {
            if (total_len > 0) {
                break;
            }
            errno = EAGAIN;
            return -1;
        }
        // Reserve both credits before making the WR visible to the provider.
        // In polling mode a completion (and even the peer's receive-credit
        // ACK) can be processed by another thread before post_send returns.
        // Decrementing after post therefore creates a transient capacity + 1
        // window and makes the strict credit check tear down a healthy
        // connection. The stream SQ window has a single consumer (the
        // writer); the remote credit is shared with bulk control SENDs.
        _sq_window_size.fetch_sub(1, butil::memory_order_relaxed);

        butil::IOBuf* to = &_sbuf[_sq_current];
        const size_t first_data_sge = framed ? 1 : 0;
        size_t sge_index = first_data_sge;
        size_t this_len = 0;
        size_t max_len = _remote_recv_block_size > 0
                             ? _remote_recv_block_size
                             : GetUrmaRecvBlockSize();
        if (framed) {
            max_len -= FRAME_HEADER_LEN;
        }
        const bool copy_frame = framed && _stream_stage != nullptr;
        if (copy_frame) {
            // Single-SGE device: copy the payload behind the frame header in
            // this slot's staging buffer. Only messages below the bulk
            // threshold come here, so the copy is small.
            char* stage = StreamStage(_sq_current);
            max_len = std::min<size_t>(max_len,
                                       _stream_stage_size - FRAME_HEADER_LEN);
            while (this_len < max_len && current < ndata) {
                butil::IOBuf* msg = from[current];
                if (msg->empty()) {
                    ++current;
                    continue;
                }
                if (msg != stream_fallback && QualifiesForBulk(msg->size())) {
                    break;
                }
                this_len += msg->cutn(stage + FRAME_HEADER_LEN + this_len,
                                      max_len - this_len);
            }
            if (this_len > 0) {
                EncodeFrameHeader(stage, FRAME_STREAM,
                                  static_cast<uint32_t>(this_len));
                sglist[0].addr = reinterpret_cast<uint64_t>(stage);
                sglist[0].len = static_cast<uint32_t>(FRAME_HEADER_LEN + this_len);
                sglist[0].tseg = GetPoolSegFor(stage);
                sge_index = 1;
            } else {
                sge_index = 0;
            }
        }
        while (!copy_frame && sge_index < static_cast<size_t>(max_sge) &&
               this_len < max_len && current < ndata) {
            butil::IOBuf* msg = from[current];
            if (msg->empty()) {
                ++current;
                continue;
            }
            if (framed && msg != stream_fallback &&
                QualifiesForBulk(msg->size())) {
                // Leaves through the bulk path in the next round.
                break;
            }
            auto* data = reinterpret_cast<UrmaIOBuf*>(msg);
            ssize_t n = data->cut_into_sglist(sglist, &sge_index, to,
                                              max_sge, max_len - this_len);
            if (n < 0) {
                const int saved_errno = errno;
                _sq_window_size.fetch_add(1, butil::memory_order_relaxed);
                _remote_rq_window_size.fetch_add(1, butil::memory_order_relaxed);
                errno = saved_errno;
                return -1;
            }
            this_len += n;
        }
        if (this_len == 0) {
            _sq_window_size.fetch_add(1, butil::memory_order_relaxed);
            _remote_rq_window_size.fetch_add(1, butil::memory_order_relaxed);
            continue;
        }
        if (framed && !copy_frame) {
            char* hdr = StreamHeader(_sq_current);
            EncodeFrameHeader(hdr, FRAME_STREAM, static_cast<uint32_t>(this_len));
            sglist[0].addr = reinterpret_cast<uint64_t>(hdr);
            sglist[0].len = FRAME_HEADER_LEN;
            sglist[0].tseg = GetPoolSegFor(hdr);
        }

        urma_sg_t sg{sglist, static_cast<uint32_t>(sge_index)};
        urma_jfs_wr_t wr{};
        std::memset(&wr, 0, sizeof(wr));
        // Send payload with URMA_OPC_SEND. Receive credits are flushed
        // separately by SendImm() after SendAck() reaches its threshold.
        // Piggybacking credits turns every payload into SEND_IMM and can
        // produce asymmetric completions with the bonding provider.
        wr.opcode = URMA_OPC_SEND;
        wr.flag.bs.complete_enable = 1;
        wr.tjetty = _resource->remote_jetty;
        wr.send.src = sg;
        wr.user_ctx = 1;
        urma_jfs_wr_t* bad_wr = nullptr;
        const uint16_t sq_slot = _sq_current;
        const uint32_t local_jetty_id = _resource->jetty->jetty_id.id;
        const uint32_t remote_jetty_id = _resource->remote_jetty->id.id;

        int rc = urma_post_jetty_send_wr(_resource->jetty, &wr, &bad_wr);
        if (rc != URMA_SUCCESS) {
            const int provider_errno = errno;
            _remote_rq_window_size.fetch_add(1, butil::memory_order_relaxed);
            _sq_window_size.fetch_add(1, butil::memory_order_relaxed);
            LOG(WARNING) << "urma_post_jetty_send_wr failed: " << rc
                         << ", provider_errno=" << provider_errno
                         << " (" << berror(provider_errno) << ')'
                         << ", bad_wr=" << static_cast<const void*>(bad_wr)
                         << ", bad_is_current=" << (bad_wr == &wr)
                         << ", sq_slot=" << sq_slot
                         << ", local_jetty_id=" << local_jetty_id
                         << ", remote_jetty_id=" << remote_jetty_id
                         << ", state=" << GetStateStr()
                         << ", sq_window=" << sq_wnd
                         << ", remote_rq_window="
                         << _remote_rq_window_size.load(
                                butil::memory_order_relaxed)
                         << ", num_sge=" << sge_index
                         << ", configured_max_sge=" << GetUrmaMaxSge()
                         << ", payload_size=" << this_len
                         << " on " << _socket->description();
            errno = rc;
            return -1;
        }
        _sq_current = (_sq_current + 1) % (_sq_size - RESERVED_WR_NUM);
        total_len += static_cast<ssize_t>(this_len);
    }
    return total_len;
}

bool UrmaEndpoint::IsWritable() const {
    return !_tx_blocked.load(butil::memory_order_relaxed) &&
           _remote_rq_window_size.load(butil::memory_order_relaxed) > 0 &&
           _sq_window_size.load(butil::memory_order_relaxed) > 0;
}

// ============================================================================
// Recv path.
// ============================================================================

int UrmaEndpoint::DoPostRecv(void* block, size_t block_size) {
    urma_target_seg_t* tseg = GetPoolSegFor(block);
    if (!tseg) {
        errno = ERDMAMEM;
        return -1;
    }
    urma_sge_t sge{reinterpret_cast<uint64_t>(block),
                   static_cast<uint32_t>(block_size), tseg, nullptr};
    urma_sg_t sg{&sge, 1};
    urma_jfr_wr_t wr{sg, 0, nullptr};
    urma_jfr_wr_t* bad = nullptr;
    // Use the shared-JFR path on every device, including bonding. The bonding
    // provider owns physical receive scheduling for the JFR; a local
    // jetty-to-target association is not part of the RM receive API.
    const urma_status_t status =
        urma_post_jfr_wr(_resource->jfr, &wr, &bad);
    if (status != URMA_SUCCESS) {
        LOG(WARNING) << "Failed to post URMA receive WR: status=" << status
                     << " bonding=" << IsUrmaBondingDevice()
                     << " bad_wr=" << static_cast<const void*>(bad)
                     << " bad_is_current=" << (bad == &wr)
                     << " local_jetty_id=" << _resource->jetty->jetty_id.id
                     << " provider_associated_remote="
                     << static_cast<const void*>(
                            _resource->jetty->remote_jetty)
                     << " state=" << GetStateStr()
                     << " on " << _socket->description();
        errno = status;
        return -1;
    }
    return 0;
}

static void* AllocateRecvBlock(butil::IOBuf* block, size_t block_size) {
    butil::IOBufAsZeroCopyOutputStream out(
        block, block_size + IOBUF_BLOCK_HEADER_LEN);
    void* data = nullptr;
    int size = 0;
    if (!out.Next(&data, &size) || !data || size < static_cast<int>(block_size)) {
        return nullptr;
    }
    return data;
}

int UrmaEndpoint::PostRecv(uint32_t num, bool zerocopy) {
    const size_t block_size = GetUrmaRecvBlockSize();
    for (uint32_t i = 0; i < num; ++i) {
        void*& data = _rbuf_data[_rq_received];
        if (zerocopy || !data) {
            _rbuf[_rq_received].clear();
            data = AllocateRecvBlock(&_rbuf[_rq_received], block_size);
            if (!data) {
                errno = ENOMEM;
                return -1;
            }
        }
        if (DoPostRecv(data, block_size) < 0) {
            return -1;
        }
        _rq_received = (_rq_received + 1) % _rq_size;
    }
    return 0;
}

int UrmaEndpoint::SendImm(uint32_t imm) {
    if (imm == 0) {
        return 0;
    }
    if (!_resource || !_resource->jetty || !_resource->remote_jetty) {
        errno = ENOTCONN;
        return -1;
    }
    if (_sq_imm_window_size == 0) {
        errno = EAGAIN;
        return -1;
    }
    // Empty-payload SEND_IMM flushes peer-side receive credit. Connection
    // lifetime is owned by the TCP fd, so this is not an EOF marker.
    urma_jfs_wr_t wr{};
    std::memset(&wr, 0, sizeof(wr));
    wr.opcode = URMA_OPC_SEND_IMM;
    wr.flag.bs.complete_enable = 1;
    wr.flag.bs.solicited_enable = 1;
    wr.tjetty = _resource->remote_jetty;
    wr.send.imm_data = imm;
    wr.user_ctx = 0;  // 0 == pure ack (HandleCompletion reuses budget).
    urma_jfs_wr_t* bad = nullptr;
    // Reserve the ACK-only SQ slot before posting for the same reason as the
    // data windows in CutFromIOBufList: polling may observe its completion as
    // soon as the provider accepts the WR.
    --_sq_imm_window_size;
    const urma_status_t status =
        urma_post_jetty_send_wr(_resource->jetty, &wr, &bad);
    if (status != URMA_SUCCESS) {
        const int provider_errno = errno;
        ++_sq_imm_window_size;
        _new_rq_wrs.fetch_add(imm, butil::memory_order_relaxed);
        LOG(WARNING) << "Failed to post URMA credit ACK: status=" << status
                     << " provider_errno=" << provider_errno
                     << " (" << berror(provider_errno) << ')'
                     << " bad_wr=" << static_cast<const void*>(bad)
                     << " bad_is_current=" << (bad == &wr)
                     << " imm=" << imm
                     << " local_jetty_id="
                     << _resource->jetty->jetty_id.id
                     << " remote_jetty_id="
                     << _resource->remote_jetty->id.id
                     << " state=" << GetStateStr()
                     << " on " << _socket->description();
        errno = status;
        return -1;
    }
    return 0;
}

int UrmaEndpoint::SendAck(int num) {
    const uint16_t old =
        _new_rq_wrs.fetch_add(num, butil::memory_order_relaxed);
    if (old + num > _remote_window_capacity / 2 &&
        _sq_imm_window_size > 0) {
        return SendImm(_new_rq_wrs.exchange(0, butil::memory_order_relaxed));
    }
    return 0;
}

ssize_t UrmaEndpoint::HandleCompletion(const urma_cr_t& cr) {
    bool zerocopy = FLAGS_urma_recv_zerocopy;
    if (cr.status != URMA_CR_SUCCESS) {
        LOG(WARNING) << "URMA completion failed, status=" << cr.status
                     << " s_r=" << static_cast<int>(cr.flag.bs.s_r)
                     << " kind=" << WrCtxKind(cr.user_ctx)
                     << " on " << _socket->description();
        errno = EIO;
        return -1;
    }
    if (cr.flag.bs.s_r == 0) {
        const uint64_t kind = WrCtxKind(cr.user_ctx);
        if (kind == WR_CTRL || kind == WR_READ || kind == WR_WRITE) {
            // Bulk WR: give back its bulk send-queue slot.
            if (_bulk_sq_window.load(butil::memory_order_relaxed) >=
                _bulk_sq_capacity) {
                LOG(WARNING) << "URMA bulk completion exceeds the bulk SQ "
                                "window on " << _socket->description();
                errno = EPROTO;
                return -1;
            }
            int rc = 0;
            if (kind == WR_CTRL) {
                OnCtrlSendDone(cr.user_ctx);
            } else if (kind == WR_READ) {
                rc = OnReadChunkDone(cr.user_ctx);
            } else {
                rc = OnWriteChunkDone(cr.user_ctx);
            }
            _bulk_sq_window.fetch_add(1, butil::memory_order_relaxed);
            _bulk_sq_returned = true;
            if (rc != 0) {
                errno = EPROTO;
                return -1;
            }
            return 0;
        }
        // Send completion: reclaim SQ window and wake the writer.
        if (cr.user_ctx == 0) {
            // Pure-ack WR: just replenish the imm budget.
            if (_sq_imm_window_size >= RESERVED_WR_NUM) {
                LOG(WARNING)
                    << "URMA credit-ACK completion exceeds reserved SQ "
                       "window: current="
                    << _sq_imm_window_size
                    << " capacity=" << RESERVED_WR_NUM
                    << " on " << _socket->description();
                errno = EPROTO;
                return -1;
            }
            _sq_imm_window_size += 1;
            SendAck(0);
            return 0;
        }
        uint16_t wnd = 1;  // We signal every WR (complete_enable=1).
        uint16_t old =
            _sq_window_size.load(butil::memory_order_relaxed);
        if (old >= _local_window_capacity) {
            LOG(WARNING)
                << "URMA send completion exceeds SQ window: old=" << old
                << " increment=" << wnd
                << " capacity=" << _local_window_capacity
                << " user_ctx=" << cr.user_ctx
                << " on " << _socket->description();
            errno = EPROTO;
            return -1;
        }
        for (uint16_t i = 0; i < wnd; ++i) {
            _sbuf[_sq_sent].clear();
            _sq_sent = (_sq_sent + 1) % (_sq_size - RESERVED_WR_NUM);
        }
        butil::subtle::MemoryBarrier();
        // Do not publish the reclaimed SQ slot until its IOBuf has been
        // released. Otherwise the writer may reuse the slot while this
        // completion thread is still clearing it.
        while (!_sq_window_size.compare_exchange_weak(
                old, static_cast<uint16_t>(old + wnd),
                butil::memory_order_relaxed)) {
            if (old >= _local_window_capacity) {
                LOG(WARNING)
                    << "URMA send completion exceeds SQ window: old=" << old
                    << " increment=" << wnd
                    << " capacity=" << _local_window_capacity
                    << " user_ctx=" << cr.user_ctx
                    << " on " << _socket->description();
                errno = EPROTO;
                return -1;
            }
        }
        if (_remote_rq_window_size.load(butil::memory_order_relaxed) >=
            _local_window_capacity / 8) {
            _socket->WakeAsEpollOut();
        }
        return 0;
    }
    // Recv completion.
    if (cr.opcode == URMA_CR_OPC_WRITE_WITH_IMM) {
        // A pushed bulk chunk landed in one of our slots. It consumed a
        // receive WR but no receive-buffer bytes.
        if (!_framed.load(butil::memory_order_relaxed) ||
            OnPushImm(cr.imm_data) != 0) {
            LOG(WARNING) << "Unexpected URMA WRITE_IMM, imm=" << cr.imm_data
                         << " on " << _socket->description();
            errno = EPROTO;
            return -1;
        }
        if (PostRecv(1, false) < 0) {
            return -1;
        }
        SendAck(1);
        return 0;
    }
    if (cr.opcode == URMA_CR_OPC_SEND_WITH_IMM && cr.imm_data > 0) {
        if (cr.imm_data > _local_window_capacity) {
            LOG(WARNING) << "Invalid URMA receive credit: " << cr.imm_data;
            errno = EPROTO;
            return -1;
        }
        const uint16_t acks = static_cast<uint16_t>(cr.imm_data);
        uint16_t old =
            _remote_rq_window_size.load(butil::memory_order_relaxed);
        while (true) {
            if (old > _local_window_capacity - acks) {
                LOG(WARNING)
                    << "URMA receive credit exceeds window: old=" << old
                    << " credit=" << acks
                    << " capacity=" << _local_window_capacity
                    << " imm=" << cr.imm_data
                    << " remote_window_capacity="
                    << _remote_window_capacity
                    << " on " << _socket->description();
                errno = EPROTO;
                return -1;
            }
            if (_remote_rq_window_size.compare_exchange_weak(
                    old, static_cast<uint16_t>(old + acks),
                    butil::memory_order_relaxed)) {
                break;
            }
        }
        _credit_returned = true;
        if (_sq_window_size.load(butil::memory_order_relaxed) > 0) {
            _socket->WakeAsEpollOut();
        }
    } else if (cr.completion_len == 0) {
        LOG(WARNING) << "Zero-length URMA receive without immediate credit";
        errno = EPROTO;
        return -1;
    }
    if (cr.completion_len > GetUrmaRecvBlockSize()) {
        LOG(WARNING) << "URMA completion exceeds receive buffer: "
                     << cr.completion_len;
        errno = EPROTO;
        return -1;
    }
    if (cr.completion_len > 0 && _framed.load(butil::memory_order_relaxed)) {
        return HandleRecvFramed(cr, zerocopy);
    }
    if (cr.completion_len < static_cast<uint32_t>(FLAGS_urma_zerocopy_min_size)) {
        zerocopy = false;
    }
    if (zerocopy) {
        _rbuf[_rq_received].cutn(&_input_processor.read_buf(), cr.completion_len);
    } else {
        _input_processor.read_buf().append(_rbuf_data[_rq_received], cr.completion_len);
    }
    if (PostRecv(1, zerocopy) < 0) {
        return -1;
    }
    if (cr.completion_len > 0) {
        SendAck(1);
    }
    return static_cast<ssize_t>(cr.completion_len);
}

void UrmaEndpoint::DispatchReceivedBytes(SocketUniquePtr& s, ssize_t bytes) {
    int64_t pending = _pending_received_bytes.load(butil::memory_order_relaxed);
    if (bytes > 0) {
        pending = _pending_received_bytes.fetch_add(
                      bytes, butil::memory_order_acq_rel) + bytes;
    }

    const State state = _state.load(butil::memory_order_acquire);
    if (state != ESTABLISHED) {
        return;
    }

    // PollCq and the handshake bthread can both reach this method when the
    // state changes to ESTABLISHED. Serialize them so each byte added to the
    // URMA input processor is reported to InputMessenger exactly once.
    std::unique_lock<butil::Mutex> dispatch_lock(_dispatch_mutex);
    if (_state.load(butil::memory_order_acquire) != ESTABLISHED) {
        return;
    }
    pending = _pending_received_bytes.exchange(
        0, butil::memory_order_acq_rel);
    if (pending <= 0 || s->Failed()) {
        return;
    }

    if (!s->user()) {
        LOG(ERROR) << "URMA socket has no InputMessenger: "
                   << s->description();
        return;
    }

    const int64_t received_us = butil::cpuwide_time_us();
    const int64_t base_realtime = butil::gettimeofday_us() - received_us;
    InputMessageClosure last_msg;
    _input_processor.ProcessNewMessage(static_cast<ssize_t>(pending), false,
                                       received_us, base_realtime, &last_msg);
}

void UrmaEndpoint::PollCq(Socket* m) {
    auto* ep = static_cast<UrmaEndpoint*>(m->user());
    if (!ep || !ep->_resource || !ep->_resource->jfc) {
        return;
    }
    SocketUniquePtr s;
    if (Socket::Address(ep->_socket->id(), &s) != 0) {
        return;
    }
    if (s->Failed()) {
        return;
    }

    const bool event_mode = !FLAGS_urma_use_polling;
    int progress = Socket::PROGRESS_INIT;
    while (true) {
        urma_jfc_t* event_jfc = nullptr;
        if (event_mode) {
            const int event_count = ep->WaitCqEvent(s, &event_jfc);
            if (event_count < 0) {
                return;
            }
            if (event_count == 0) {
                if (!m->MoreReadEvents(&progress)) {
                    return;
                }
                continue;
            }
        }

        ssize_t bytes = 0;
        auto drain_cq = [&]() -> int {
            while (true) {
                const int n =
                    std::max(1, std::min<int>(FLAGS_urma_cqe_poll_once, 32));
                urma_cr_t crs[32];
                const int cnt =
                    urma_poll_jfc(ep->_resource->jfc, n, crs);
                if (cnt < 0) {
                    return EIO;
                }
                if (cnt == 0) {
                    return 0;
                }
                for (int i = 0; i < cnt; ++i) {
                    if (s->Failed()) {
                        return ECANCELED;
                    }
                    const ssize_t nr = ep->HandleCompletion(crs[i]);
                    if (nr < 0) {
                        return errno ? errno : EIO;
                    }
                    bytes += nr;
                }
            }
        };

        int completion_error = drain_cq();
        if (event_mode) {
            // The bonding provider records which physical JFCs produced CRs
            // while bondp_poll_jfc drains the virtual JFC.
            // bondp_rearm_jfc consumes that mask, so rearming before the drain
            // leaves those physical JFCs unarmed.
            uint32_t nevents = 1;
            urma_ack_jfc(&event_jfc, &nevents, 1);
            if (completion_error == 0) {
                if (ep->ReqNotifyCq() != 0) {
                    ep->ReportChunksDone();
                    return;
                }

                // Close the drain/rearm race. A completion that arrived while
                // the JFC was unarmed may not produce an edge on every
                // provider. The JFC is armed now, so a final nonblocking drain
                // is safe.
                completion_error = drain_cq();
            }
        }

        if (completion_error != 0) {
            ep->ReportChunksDone();
            if (!s->Failed()) {
                s->SetFailed(completion_error, "URMA completion error");
            }
            return;
        }
        if (ep->_framed.load(butil::memory_order_acquire)) {
            const ssize_t delivered = ep->AfterCompletionBatch();
            if (delivered < 0) {
                s->SetFailed(ENOMEM, "Failed to attach URMA bulk buffer");
                return;
            }
            bytes += delivered;
        }
        ep->DispatchReceivedBytes(s, bytes);

        if (!event_mode) {
            return;
        }
        // The bonding JFCE fd is itself an epoll fd aggregating physical
        // JFCEs, while brpc watches it with EPOLLET. urma_wait_jfc(..., 1, ...)
        // consumes only one aggregated event. Keep draining the inner JFCE
        // until it reports no event; otherwise another physical event can
        // leave the fd continuously readable and never create a new outer
        // edge. The event_count == 0 branch above resets _nevent only after
        // the inner queue is empty.
    }
}

// ============================================================================
// ApplyRemoteHello: size the send/recv windows from the peer's hello.
// ============================================================================

void UrmaEndpoint::ApplyRemoteHello(const ParsedHello& remote) {
    _remote_recv_block_size = remote.buffer_size;
    const uint32_t peer_rq_size = remote.recv_buffer_cnt + 1;
    const uint32_t local_capacity =
        std::min<uint32_t>(_sq_size, peer_rq_size);
    _local_window_capacity = static_cast<uint16_t>(
        local_capacity > RESERVED_WR_NUM
            ? local_capacity - RESERVED_WR_NUM
            : 0);
    _remote_window_capacity =
        _rq_size > RESERVED_WR_NUM ? _rq_size - RESERVED_WR_NUM : 0;
    _sq_imm_window_size = RESERVED_WR_NUM;
    _remote_rq_window_size.store(_local_window_capacity,
                                 butil::memory_order_relaxed);
    _sq_window_size.store(_local_window_capacity, butil::memory_order_relaxed);
    // Both sides decide from the same two hellos: the bulk path is used iff
    // both advertised it. Conditions on local flags only are already folded
    // into whether this side advertised it.
    if (_ctrl_region != nullptr && LocalBulkCapable() &&
        remote.bulk_version >= MIN_PEER_BULK_VERSION &&
        remote.bulk_max_inflight > 0 && remote.bulk_max_msg >= 4096 &&
        remote.buffer_size >= MIN_RECV_BLOCK) {
        InitBulk(remote);
        LOG_FIRST_N(INFO, 16) << "URMA bulk path on for "
                              << _socket->description()
                              << " peer_max_msg=" << _peer_bulk_max_msg
                              << " push_slots_max=" << _push_max_slots
                              << " single_sge_framing="
                              << (_stream_stage != nullptr);
    } else if (FLAGS_urma_bulk_enable) {
        const char* local = LocalBulkDisabledReason();
        LOG_FIRST_N(WARNING, 16)
            << "URMA bulk path off for " << _socket->description() << ": "
            << (local ? local
                : _ctrl_region == nullptr ? "no arena memory for control buffers"
                : remote.bulk_version < MIN_PEER_BULK_VERSION
                    ? "peer does not support it"
                : "peer parameters too small");
    }
}


void RegisterSynchronousMock(MockJettyObserver observer) {
    g_mock_jetty_observer.store(observer, std::memory_order_release);
}

void UrmaEndpoint::InitBulk(const ParsedHello& remote) {
    BulkArena* arena = GetBulkArena();
    _peer_bulk_version = remote.bulk_version;
    const uint32_t known = PUSH_SEND_TX | PUSH_SEND_RX | PUSH_IMM_TX |
                           PUSH_IMM_RX | PUSH_LAST_IMM_TX | PUSH_LAST_IMM_RX;
    _legacy_push_peer = (remote.bulk_flags & known) == 0 || remote.bulk_version < 4;
    _push_tx = NegotiatePush(_local_bulk_flags, remote.bulk_flags, remote.bulk_version);
    _push_rx = NegotiatePush(remote.bulk_flags, _local_bulk_flags, remote.bulk_version);
    _peer_bulk_max_msg = std::min<uint64_t>(remote.bulk_max_msg,
                                            0xFFFFFFFFull - 4096);
    _peer_max_inflight = std::min<uint32_t>(remote.bulk_max_inflight,
                                            MAX_INFLIGHT);
    _peer_seg_va = remote.seg_va;
    _peer_seg_len = remote.seg_len;
    // A control frame must fit in one receive buffer of the peer.
    _ctrl_buf_size = std::min<uint32_t>(CTRL_BUF_SIZE, remote.buffer_size);
    _bulk_sq_window.store(_bulk_sq_capacity, butil::memory_order_relaxed);
    _bulk_read_inflight.store(0, butil::memory_order_relaxed);
    _bulk_write_inflight.store(0, butil::memory_order_relaxed);
    {
        BAIDU_SCOPED_LOCK(_ctrl_mutex);
        _free_ctrl_bufs.clear();
        for (uint16_t i = CTRL_BUF_NUM; i > 0; --i) {
            _free_ctrl_bufs.push_back(i - 1);
        }
        _pending_releases.clear();
        _pending_grants.clear();
        _pending_push_dones.clear();
        _pending_revokes.clear();
        _pending_returns.clear();
        _peer_slots.clear();
        _legacy_grants.clear();
        _early_revokes.clear();
        _peer_grant_gen.clear();
        _revoked_in_use.clear();
    }
    {
        BAIDU_SCOPED_LOCK(_tx_mutex);
        _tx_ops.reset(new TxOp[MAX_INFLIGHT]);
        _free_tx_ops.clear();
        for (uint32_t i = MAX_INFLIGHT; i > 0; --i) {
            _free_tx_ops.push_back(static_cast<uint16_t>(i - 1));
        }
        _tx_pull_inflight = 0;
    }
    _rx_ops.reset(new RxOp[MAX_INFLIGHT]);
    _free_rx_ops.clear();
    for (uint32_t i = MAX_INFLIGHT; i > 0; --i) {
        _free_rx_ops.push_back(static_cast<uint16_t>(i - 1));
    }
    _rx_queue.clear();

    uint32_t max_slots = 0;
    {
        BAIDU_SCOPED_LOCK(_slot_mutex);
        _bulk_epoch = g_next_bulk_epoch.fetch_add(1, butil::memory_order_relaxed);
        _slots.clear();
        // Clients grant landing slots only when responses should be pushed,
        // servers only when requests should be; by default neither does and
        // both directions PULL. Nothing is
        // reserved up front: the peer's first PULLs ask for slots (see
        // MaybeGrantForPull()), sized to what it actually sends.
        _push_max_slots = 0;
        _push_max_cap = 0;
        if (_push_rx != MODE_PULL && arena != nullptr) {
            uint64_t cap = static_cast<uint64_t>(
                std::max(0, static_cast<int>(FLAGS_urma_bulk_push_slot_kb))) << 10;
            cap = std::max<uint64_t>(cap, BulkThreshold());
            cap = std::min<uint64_t>(cap, LocalBulkMaxMsg());
            _push_max_slots = _local_push_slots;
            _push_max_cap = static_cast<uint32_t>(cap);
        }
        _push_revocable = remote.bulk_version >= 4;
        max_slots = _push_max_slots;
    }
    if (max_slots > 0 && _push_sid == INVALID_SOCKET_ID) {
        _push_sid = _socket->id();
        PushConnRegistry& reg = PushConns();
        {
            BAIDU_SCOPED_LOCK(reg.mutex);
            if (reg.ids.insert(_push_sid).second) {
                g_push_conn_count.fetch_add(1, butil::memory_order_relaxed);
            }
        }
        static butil::atomic<bool> s_sweeper_started(false);
        if (!s_sweeper_started.exchange(true, butil::memory_order_relaxed)) {
            bthread_t tid;
            bthread_attr_t attr = BTHREAD_ATTR_NORMAL;
            bthread_attr_set_name(&attr, "UrmaGrantSweeper");
            if (bthread_start_background(&tid, &attr, RunGrantSweeper,
                                         nullptr) != 0) {
                LOG(WARNING) << "Fail to start the URMA push grant sweeper; "
                                "idle push slots are not revoked";
            }
        }
    }
    _bulk_inited = true;
    _framed.store(true, butil::memory_order_release);
}

// ============================================================================
// OnNewDataFromTcp: edge-triggered dispatcher.
// ============================================================================

static void TryReadOnTcpDuringUrmaEst(Socket* socket);

void UrmaEndpoint::OnNewDataFromTcp(Socket* m) {
    auto* tp = static_cast<UrmaTransport*>(m->_transport.get());
    if (!tp) {
        return;
    }
    // Access _urma_ep directly (OnNewDataFromTcp is a friend of UrmaTransport);
    // GetUrmaEp() CHECKs non-null which would crash on TCP-fallback sockets.
    UrmaEndpoint* ep = tp->_urma_ep;
    if (!ep) {
        // No URMA endpoint: pure TCP path.
        InputMessenger::OnNewMessages(m);
        return;
    }
    // Only the FALLBACK_TCP and ESTABLISHED branches consume the events
    // themselves. Every other branch must reach MoreReadEvents() so _nevent
    // drops back to 0; otherwise Socket::OnInputEvent never starts another
    // read handler and a FIN from the peer is never read.
    int progress = Socket::PROGRESS_INIT;
    while (true) {
        const State state =
            ep->_state.load(butil::memory_order_acquire);
        if (state == UNINIT) {
            if (!m->CreatedByConnect()) {
                // Server side: kick off the handshake bthread.
                if (!IsUrmaAvailable()) {
                    ep->_state = FALLBACK_TCP;
                    tp->_urma_state = UrmaTransport::URMA_OFF;
                    InputMessenger::OnNewMessages(m);
                    return;
                }
                SocketUniquePtr s;
                m->ReAddress(&s);
                ep->_state = S_HELLO_WAIT;
                bthread_t tid;
                bthread_attr_t attr = BTHREAD_ATTR_NORMAL;
                bthread_attr_set_name(&attr, "UrmaServerHandshake");
                if (bthread_start_background(&tid, &attr,
                        ProcessHandshakeAtServer, ep) != 0) {
                    ep->_state = UNINIT;
                    LOG(FATAL) << "Fail to start UrmaServerHandshake bthread";
                } else {
                    s.release();
                }
            } else {
                // The connection may be closed or reset before the client
                // starts the handshake. ProcessHandshakeAtClient handles it.
            }
        } else if (state < ESTABLISHED) {
            // During handshake: wake the handshake bthread parked in ReadFromFd.
            ep->_read_butex->fetch_add(1, butil::memory_order_release);
            bthread::butex_wake(ep->_read_butex);
        } else if (state == FALLBACK_TCP) {
            InputMessenger::OnNewMessages(m);
            return;
        } else if (state == ESTABLISHED) {
            TryReadOnTcpDuringUrmaEst(m);
            return;
        }
        if (!m->MoreReadEvents(&progress)) {
            break;
        }
    }
}

// Called by the handshake bthread once _state is FALLBACK_TCP or ESTABLISHED.
// Events that arrived during the handshake were released by OnNewDataFromTcp
// without reading the fd, so TCP data or a FIN may already be waiting with
// no further edge to come. Take the read side the way Socket::OnInputEvent
// does, so that at most one reader runs. If OnNewDataFromTcp still owns it,
// the increment makes it loop once more and see the final state.
inline void UrmaEndpoint::TryReadOnTcp() {
    if (_socket->_nevent.fetch_add(1, butil::memory_order_acq_rel) == 0) {
        const State state = _state.load(butil::memory_order_acquire);
        if (state == FALLBACK_TCP) {
            InputMessenger::OnNewMessages(_socket);
        } else if (state == ESTABLISHED) {
            TryReadOnTcpDuringUrmaEst(_socket);
        }
    }
}

static void TryReadOnTcpDuringUrmaEst(Socket* socket) {
    int progress = Socket::PROGRESS_INIT;
    while (true) {
        uint8_t byte = 0;
        const ssize_t nr = read(socket->fd(), &byte, 1);
        if (nr < 0) {
            if (errno != EAGAIN) {
                const int saved_errno = errno;
                socket->SetFailed(saved_errno, "Fail to read URMA TCP fd: %s",
                                  berror(saved_errno));
                return;
            }
            if (!socket->MoreReadEvents(&progress)) {
                return;
            }
        } else if (nr == 0) {
            socket->SetEOF();
            return;
        } else {
            socket->SetFailed(
                EPROTO, "Unexpected TCP data after URMA was established");
            return;
        }
    }
}

void UrmaEndpoint::FallbackToTcp(UrmaTransport* transport, bool process_tcp) {
    transport->_urma_state = UrmaTransport::URMA_OFF;
    _state.store(FALLBACK_TCP, butil::memory_order_release);
    DeallocateResources();
    if (process_tcp) {
        TryReadOnTcp();
    }
}

void UrmaEndpoint::FailHandshake(UrmaTransport* transport, int error,
                                 const char* reason) {
    LOG(ERROR) << "URMA handshake failed in state=" << GetStateStr()
               << " on " << _socket->description()
               << ": " << reason << ", error=" << error
               << " (" << berror(error) << ')';
    transport->_urma_state = UrmaTransport::URMA_OFF;
    _state.store(FAILED, butil::memory_order_release);
    DeallocateResources();
    auto* connect =
        static_cast<UrmaConnect*>(_socket->_app_connect.get());
    if (connect) {
        connect->_error = error;
    }
    _socket->SetFailed(error, "URMA handshake failed: %s", reason);
}

// ============================================================================
// Handshake state machines (client / server). Run in a background bthread.
// ============================================================================

void* UrmaEndpoint::ProcessHandshakeAtClient(void* arg) {
    auto* ep = static_cast<UrmaEndpoint*>(arg);
    SocketUniquePtr s(ep->_socket);
    auto* tp = static_cast<UrmaTransport*>(s->_transport.get());
    UrmaConnect::RunGuard guard(static_cast<UrmaConnect*>(s->_app_connect.get()));
    if (!IsUrmaAvailable()) {
        ep->FallbackToTcp(tp, true);
        return nullptr;
    }
    ep->_state = C_ALLOC_RES;
    if (ep->AllocateResources() < 0) {
        ep->FallbackToTcp(tp, true);
        return nullptr;
    }
    // Prepost the shared JFR before sending the client hello so the peer sees
    // a ready receive queue as soon as its import completes.
    if (ep->PostRecv(ep->_rq_size, FLAGS_urma_recv_zerocopy) < 0) {
        ep->FallbackToTcp(tp, true);
        return nullptr;
    }
    ep->_state = C_HELLO_SEND;
    std::unique_ptr<UrmaHandshake> hs(CreateClientHandshake(ep));
    ep->_handshake_version = hs->ProtocolVersion();
    if (hs->SendLocalHello() < 0) {
        const int saved_errno = errno ? errno : EIO;
        ep->FailHandshake(tp, saved_errno, "send client hello");
        return nullptr;
    }
    ep->_state = C_HELLO_WAIT;
    ParsedHello remote;
    bool negotiated = false;
    if (hs->ReceiveAndParseRemoteHello(&remote, &negotiated) < 0) {
        const int saved_errno = errno ? errno : EIO;
        ep->FailHandshake(tp, saved_errno, "read server hello");
        return nullptr;
    }
    if (!negotiated) {
        ep->FallbackToTcp(tp, true);
        return nullptr;
    }
    ep->ApplyRemoteHello(remote);
    ep->_state = C_IMPORT_PEER;
    if (ep->ImportPeer(remote) < 0) {
        const int saved_errno = errno ? errno : EIO;
        ep->FailHandshake(tp, saved_errno, "import server resources");
        return nullptr;
    }
    ep->_state = C_ACK_SEND;
    uint32_t flags = HELLO_ACK_URMA_OK;
    uint32_t flags_be = butil::HostToNet32(flags);
    if (ep->WriteToFd(&flags_be, HELLO_ACK_LEN) < 0) {
        const int saved_errno = errno ? errno : EIO;
        ep->FailHandshake(tp, saved_errno, "send client ack");
        return nullptr;
    }
    tp->_urma_state = UrmaTransport::URMA_ON;
    ep->_state = ESTABLISHED;
    ep->FlushCtrl();
    ep->DispatchReceivedBytes(s, 0);
    ep->TryReadOnTcp();
    return nullptr;
}

void* UrmaEndpoint::ProcessHandshakeAtServer(void* arg) {
    auto* ep = static_cast<UrmaEndpoint*>(arg);
    SocketUniquePtr s(ep->_socket);
    auto* tp = static_cast<UrmaTransport*>(s->_transport.get());
    UrmaConnect::RunGuard guard(static_cast<UrmaConnect*>(s->_app_connect.get()));
    ep->_state = S_HELLO_WAIT;
    uint8_t magic[v2_wire::MAGIC_STR_LEN];
    if (ep->ReadFromFd(magic, v2_wire::MAGIC_STR_LEN) < 0) {
        const int saved_errno = errno ? errno : EIO;
        ep->FailHandshake(tp, saved_errno, "read client magic");
        return nullptr;
    }
    std::unique_ptr<UrmaHandshake> hs(CreateServerHandshakeByMagic(ep, magic));
    if (!hs) {
        // Not an URMA peer: push the magic back and fall back to TCP.
        ep->PushBackToReadBuf(magic, v2_wire::MAGIC_STR_LEN);
        ep->FallbackToTcp(tp, true);
        return nullptr;
    }
    ep->_handshake_version = hs->ProtocolVersion();
    ParsedHello remote;
    bool negotiated = false;
    if (hs->ReceiveAndParseRemoteHello(&remote, &negotiated) < 0) {
        const int saved_errno = errno ? errno : EIO;
        ep->FailHandshake(tp, saved_errno, "read client hello");
        return nullptr;
    }
    if (!negotiated) {
        ep->FailHandshake(tp, EPROTO, "invalid client hello");
        return nullptr;
    }
    ep->_state = S_ALLOC_RES;
    if (ep->AllocateResources() < 0) {
        const int saved_errno = errno ? errno : EIO;
        ep->FailHandshake(tp, saved_errno, "allocate server resources");
        return nullptr;
    }
    const bool bonding = IsUrmaBondingDevice();
    if (!bonding &&
        ep->PostRecv(ep->_rq_size, FLAGS_urma_recv_zerocopy) < 0) {
        const int saved_errno = errno ? errno : EIO;
        ep->FailHandshake(tp, saved_errno, "post server receives");
        return nullptr;
    }
    ep->ApplyRemoteHello(remote);
    ep->_state = S_IMPORT_PEER;
    if (ep->ImportPeer(remote) < 0) {
        const int saved_errno = errno ? errno : EIO;
        ep->FailHandshake(tp, saved_errno, "import client resources");
        return nullptr;
    }
    if (bonding &&
        ep->PostRecv(ep->_rq_size, FLAGS_urma_recv_zerocopy) < 0) {
        const int saved_errno = errno ? errno : EIO;
        ep->FailHandshake(tp, saved_errno, "post server receives");
        return nullptr;
    }
    ep->_state = S_HELLO_SEND;
    if (hs->SendLocalHello() < 0) {
        const int saved_errno = errno ? errno : EIO;
        ep->FailHandshake(tp, saved_errno, "send server hello");
        return nullptr;
    }
    ep->_state = S_ACK_WAIT;
    uint32_t flags_be = 0;
    if (ep->ReadFromFd(&flags_be, HELLO_ACK_LEN) < 0) {
        const int saved_errno = errno ? errno : EIO;
        ep->FailHandshake(tp, saved_errno, "read client ack");
        return nullptr;
    }
    uint32_t flags = butil::NetToHost32(flags_be);
    bool client_ack_ok = (flags & HELLO_ACK_URMA_OK) != 0;
    if (client_ack_ok) {
        if (tp->_urma_state.load(butil::memory_order_acquire) ==
            UrmaTransport::URMA_OFF) {
            // Protocol breakdown: client wants URMA but we already fell back.
            ep->FailHandshake(tp, EPROTO, "client ack mismatch");
            return nullptr;
        }
        tp->_urma_state = UrmaTransport::URMA_ON;
        ep->_state = ESTABLISHED;
        ep->FlushCtrl();
        ep->DispatchReceivedBytes(s, 0);
        ep->TryReadOnTcp();
    } else {
        ep->FallbackToTcp(tp, true);
    }
    return nullptr;
}

// ============================================================================
// UrmaConnect: drives the client handshake bthread.
// ============================================================================

void UrmaConnect::StartConnect(const Socket* socket,
                               void (*done)(int, void*), void* data) {
    SocketUniquePtr s;
    if (Socket::Address(socket->id(), &s) != 0) {
        done(EFAILEDSOCKET, data);
        return;
    }
    _done = done;
    _data = data;
    _error = 0;
    auto* tp = static_cast<UrmaTransport*>(socket->_transport.get());
    if (!tp) {
        Run();
        return;
    }
    if (!tp->_urma_ep || !IsUrmaAvailable()) {
        // Fall back to TCP immediately.
        if (tp->_urma_ep) {
            tp->_urma_ep->_state = UrmaEndpoint::FALLBACK_TCP;
        }
        tp->_urma_state = UrmaTransport::URMA_OFF;
        Run();
        return;
    }
    bthread_t tid;
    bthread_attr_t attr = BTHREAD_ATTR_NORMAL;
    bthread_attr_set_name(&attr, "UrmaClientHandshake");
    if (bthread_start_background(&tid, &attr,
            UrmaEndpoint::ProcessHandshakeAtClient,
            tp->_urma_ep) != 0) {
        tp->_urma_ep->_state = UrmaEndpoint::FALLBACK_TCP;
        tp->_urma_state = UrmaTransport::URMA_OFF;
        Run();
    } else {
        // ProcessHandshakeAtClient adopts this reference in its
        // SocketUniquePtr constructor.
        s.release();
    }
}

void UrmaConnect::StopConnect(Socket*) {}

void UrmaConnect::Run() {
    if (_done) {
        auto cb = _done;
        _done = nullptr;
        cb(_error, _data);
    }
}

// ============================================================================
// One-sided bulk path (see urma_bulk.h).
// ============================================================================

bool UrmaEndpoint::TryAcquire(butil::atomic<uint16_t>* window, uint16_t n) {
    uint16_t cur = window->load(butil::memory_order_relaxed);
    while (cur >= n) {
        if (window->compare_exchange_weak(cur, static_cast<uint16_t>(cur - n),
                                          butil::memory_order_relaxed)) {
            return true;
        }
    }
    return false;
}

bool UrmaEndpoint::QualifiesForBulk(size_t len) const {
    return len >= BulkThreshold() && len <= _peer_bulk_max_msg;
}

void UrmaEndpoint::StopBulkScheduling() {
    if (!_bulk_inited) {
        return;
    }
    _framed.store(false, butil::memory_order_release);
    // Chunks still posted plus completed ones not reported yet.
    const int64_t reads =
        _bulk_read_inflight.exchange(0, butil::memory_order_relaxed) +
        _pending_read_done;
    const int64_t writes =
        _bulk_write_inflight.exchange(0, butil::memory_order_relaxed) +
        _pending_write_done;
    _pending_read_done = 0;
    _pending_write_done = 0;
    BulkReadScheduler().RemoveEndpoint(this, reads);
    BulkWriteScheduler().RemoveEndpoint(this, writes);
}

void UrmaEndpoint::ReleaseBulkMemory() {
    BulkArena* arena = GetBulkArena();
    _framed.store(false, butil::memory_order_release);
    if (_bulk_inited) {
        // PULL landing frames: only the local NIC wrote into them.
        if (_rx_ops) {
            for (uint32_t i = 0; i < MAX_INFLIGHT; ++i) {
                RxOp& rx = _rx_ops[i];
                char* frame = rx.frame.exchange(nullptr,
                                                butil::memory_order_relaxed);
                if (frame != nullptr && arena != nullptr) {
                    arena->Free(frame);
                }
                rx.in_use = false;
            }
        }
        _rx_ops.reset();
        _free_rx_ops.clear();
        _rx_queue.clear();

        std::unique_ptr<TxOp[]> tx_ops;
        {
            BAIDU_SCOPED_LOCK(_tx_mutex);
            tx_ops.swap(_tx_ops);
            _free_tx_ops.clear();
            _tx_pull_inflight = 0;
        }
        if (tx_ops) {
            for (uint32_t i = 0; i < MAX_INFLIGHT; ++i) {
                for (void* f : tx_ops[i].frames) {
                    FreeBulkFrame(f);
                }
                tx_ops[i].frames.clear();
            }
            // Zero-copy sources are released here, outside any lock.
            tx_ops.reset();
        }

        {
            BAIDU_SCOPED_LOCK(_slot_mutex);
            for (PushSlot& slot : _slots) {
                if (slot.frame == nullptr) {
                    continue;
                }
                if (slot.state == SLOT_GRANTED || slot.state == SLOT_LANDING) {
                    // The peer may still be writing into it, revoked or not.
                    if (arena != nullptr) {
                        arena->Quarantine(slot.frame, SLOT_QUARANTINE_US);
                    }
                    UnchargePushBytes(slot.cap);
                }
                // SLOT_DELIVERED frames are freed and uncharged by their
                // IOBuf deleter.
            }
            _slots.clear();
            _bulk_epoch = 0;
            _push_max_slots = 0;
            _push_max_cap = 0;
            _push_revocable = false;
        }
        {
            BAIDU_SCOPED_LOCK(_ctrl_mutex);
            _free_ctrl_bufs.clear();
            _pending_releases.clear();
            _pending_grants.clear();
            _pending_push_dones.clear();
            _pending_revokes.clear();
            _pending_returns.clear();
            _peer_slots.clear();
            _legacy_grants.clear();
            _early_revokes.clear();
            _peer_grant_gen.clear();
            _revoked_in_use.clear();
            _ctrl_pending.store(false, butil::memory_order_relaxed);
        }
        _bulk_inited = false;
    }
    if (_push_sid != INVALID_SOCKET_ID) {
        PushConnRegistry& reg = PushConns();
        BAIDU_SCOPED_LOCK(reg.mutex);
        if (reg.ids.erase(_push_sid) > 0) {
            g_push_conn_count.fetch_sub(1, butil::memory_order_relaxed);
        }
        _push_sid = INVALID_SOCKET_ID;
    }
    if (_ctrl_region != nullptr && arena != nullptr) {
        arena->Free(_ctrl_region);
    }
    _ctrl_region = nullptr;
    _stream_headers = nullptr;
    _stream_stage = nullptr;
    _stream_stage_size = 0;
    _local_bulk_flags = 0;
    _local_push_slots = 0;
    _push_tx = MODE_PULL;
    _push_rx = MODE_PULL;
    _legacy_push_peer = false;
    _peer_bulk_version = 0;
    _peer_bulk_max_msg = 0;
    _peer_max_inflight = 0;
    _pending_read_done = 0;
    _pending_write_done = 0;
    _bulk_sq_returned = false;
    _credit_returned = false;
    _bulk_sq_window.store(0, butil::memory_order_relaxed);
    _bulk_read_inflight.store(0, butil::memory_order_relaxed);
    _bulk_write_inflight.store(0, butil::memory_order_relaxed);
}

bool UrmaEndpoint::AcquireCtrlSlotLocked(uint16_t* buf) {
    if (_free_ctrl_bufs.empty()) {
        return false;
    }
    if (!TryAcquire(&_bulk_sq_window, 1)) {
        return false;
    }
    if (!TryAcquire(&_remote_rq_window_size, 1)) {
        _bulk_sq_window.fetch_add(1, butil::memory_order_relaxed);
        return false;
    }
    *buf = _free_ctrl_bufs.back();
    _free_ctrl_bufs.pop_back();
    return true;
}

void UrmaEndpoint::ReleaseCtrlSlotLocked(uint16_t buf) {
    _free_ctrl_bufs.push_back(buf);
    _bulk_sq_window.fetch_add(1, butil::memory_order_relaxed);
    _remote_rq_window_size.fetch_add(1, butil::memory_order_relaxed);
}

size_t UrmaEndpoint::PackPendingCtrlLocked(char* out, size_t avail) {
    size_t off = 0;
    size_t consumed = 0;
    if (!_pending_releases.empty()) {
        off += EncodeReleases(_pending_releases.data(), _pending_releases.size(),
                              avail - off, out + off, &consumed);
        _pending_releases.erase(_pending_releases.begin(),
                                _pending_releases.begin() + consumed);
    }
    if (!_pending_grants.empty()) {
        off += EncodeGrants(_pending_grants.data(), _pending_grants.size(),
                            avail - off, out + off, &consumed);
        _pending_grants.erase(_pending_grants.begin(),
                              _pending_grants.begin() + consumed);
    }
    if (!_pending_push_dones.empty()) {
        off += EncodePushDones(_pending_push_dones.data(),
                               _pending_push_dones.size(), avail - off,
                               out + off, &consumed);
        _pending_push_dones.erase(_pending_push_dones.begin(),
                                  _pending_push_dones.begin() + consumed);
    }
    // A REVOKE fits in 8 bytes, a GRANT needs 20. Do not let a
    // short frame tail send a revoke ahead of its still-queued grant.
    if (_pending_grants.empty() && !_pending_revokes.empty()) {
        off += EncodeSlotRefs(REC_REVOKE, _pending_revokes.data(),
                              _pending_revokes.size(), avail - off, out + off,
                              &consumed);
        _pending_revokes.erase(_pending_revokes.begin(),
                               _pending_revokes.begin() + consumed);
    }
    if (!_pending_returns.empty()) {
        off += EncodeSlotRefs(REC_RETURN, _pending_returns.data(),
                              _pending_returns.size(), avail - off, out + off,
                              &consumed);
        _pending_returns.erase(_pending_returns.begin(),
                               _pending_returns.begin() + consumed);
    }
    _ctrl_pending.store(HasPendingCtrlLocked(), butil::memory_order_relaxed);
    return off;
}

bool UrmaEndpoint::HasPendingCtrlLocked() const {
    return !_pending_releases.empty() || !_pending_grants.empty() ||
           !_pending_push_dones.empty() || !_pending_revokes.empty() ||
           !_pending_returns.empty();
}

int UrmaEndpoint::PostCtrlSend(uint16_t buf, size_t payload_len) {
    char* data = CtrlBuf(buf);
    urma_sge_t sge{};
    sge.addr = reinterpret_cast<uint64_t>(data);
    sge.len = static_cast<uint32_t>(FRAME_HEADER_LEN + payload_len);
    sge.tseg = GetPoolSegFor(data);
    urma_jfs_wr_t wr;
    std::memset(&wr, 0, sizeof(wr));
    wr.opcode = URMA_OPC_SEND;
    wr.flag.bs.complete_enable = 1;
    wr.tjetty = _resource->remote_jetty;
    wr.send.src.sge = &sge;
    wr.send.src.num_sge = 1;
    wr.user_ctx = MakeWrCtx(WR_CTRL, buf, 0, 0);
    urma_jfs_wr_t* bad = nullptr;
    const urma_status_t rc = urma_post_jetty_send_wr(_resource->jetty, &wr, &bad);
    if (rc != URMA_SUCCESS) {
        const int provider_errno = errno;
        LOG(WARNING) << "Fail to post URMA bulk control SEND: status=" << rc
                     << " provider_errno=" << provider_errno
                     << " len=" << sge.len << " on " << _socket->description();
        errno = rc > 0 ? rc : EIO;
        return -1;
    }
    return 0;
}

void UrmaEndpoint::FlushCtrl() {
    // A peer parses frames only after it applied our hello. ESTABLISHED
    // guarantees that on both sides: the client gets there after reading the
    // server hello, the server after reading the client's ACK. Records
    // queued earlier wait here.
    if (!_framed.load(butil::memory_order_acquire) ||
        _state.load(butil::memory_order_acquire) != ESTABLISHED) {
        return;
    }
    while (true) {
        std::unique_lock<butil::Mutex> lock(_ctrl_mutex);
        if (!HasPendingCtrlLocked()) {
            _ctrl_pending.store(false, butil::memory_order_relaxed);
            return;
        }
        if (!_resource || !_resource->jetty || !_resource->remote_jetty) {
            return;
        }
        uint16_t buf = 0;
        if (!AcquireCtrlSlotLocked(&buf)) {
            // Retried when completions return buffers, slots or credits.
            return;
        }
        char* data = CtrlBuf(buf);
        const size_t payload = PackPendingCtrlLocked(
            data + FRAME_HEADER_LEN, _ctrl_buf_size - FRAME_HEADER_LEN);
        EncodeFrameHeader(data, FRAME_CTRL, static_cast<uint32_t>(payload));
        if (PostCtrlSend(buf, payload) != 0) {
            const int saved_errno = errno;
            ReleaseCtrlSlotLocked(buf);
            lock.unlock();
            // Failing a socket may run RPC callbacks; never hold locks here.
            _socket->SetFailed(saved_errno, "Fail to post URMA control SEND: %s",
                               berror(saved_errno));
            return;
        }
    }
}

bool UrmaEndpoint::ReserveBulkSend(size_t len, uint16_t* op_index,
                                   uint16_t* ctrl_buf, bool* push,
                                   GrantRec* peer_slot) {
    *push = false;
    {
        BAIDU_SCOPED_LOCK(_ctrl_mutex);
        if (!AcquireCtrlSlotLocked(ctrl_buf)) {
            return false;
        }
        // Best fit, preferring room for the landing pad; the oldest grant
        // among equal sizes, so every slot keeps being used and none looks
        // idle to the peer's sweeper.
        const size_t none = _peer_slots.size();
        size_t best = none;
        for (int pass = 0; _push_tx != MODE_PULL && pass < 2 && best == none;
             ++pass) {
            const uint64_t want = pass == 0 ? len + LANDING_ALIGN : len;
            for (size_t i = 0; i < _peer_slots.size(); ++i) {
                const uint32_t cap = _peer_slots[i].cap;
                if (cap >= want &&
                    (best == none || cap < _peer_slots[best].cap)) {
                    best = i;
                }
            }
        }
        if (best != none) {
            *peer_slot = _peer_slots[best];
            _peer_slots.erase(_peer_slots.begin() + best);
            *push = true;
        }
    }
    bool ok = false;
    {
        BAIDU_SCOPED_LOCK(_tx_mutex);
        if (_tx_ops && !_free_tx_ops.empty() &&
            (*push || _tx_pull_inflight < _peer_max_inflight)) {
            *op_index = _free_tx_ops.back();
            _free_tx_ops.pop_back();
            TxOp& op = _tx_ops[*op_index];
            op.in_use = true;
            op.gen = static_cast<uint16_t>(op.gen + 1);
            if (!*push) {
                ++_tx_pull_inflight;
            }
            ok = true;
        }
    }
    if (!ok) {
        BAIDU_SCOPED_LOCK(_ctrl_mutex);
        ReleaseCtrlSlotLocked(*ctrl_buf);
        if (*push) {
            PutBackPeerSlotLocked(*peer_slot);
        }
    }
    return ok;
}

void UrmaEndpoint::PutBackPeerSlotLocked(const GrantRec& g) {
    for (auto it = _revoked_in_use.begin(); it != _revoked_in_use.end(); ++it) {
        if (it->slot == g.slot && it->gen == g.gen) {
            // Revoked while this side held it: give it back now.
            _revoked_in_use.erase(it);
            SlotRef r;
            r.slot = g.slot;
            r.gen = g.gen;
            _pending_returns.push_back(r);
            _ctrl_pending.store(true, butil::memory_order_relaxed);
            return;
        }
    }
    _peer_slots.push_back(g);
}

void UrmaEndpoint::UnreserveBulkSend(uint16_t op_index, uint16_t ctrl_buf,
                                     bool push, const GrantRec& peer_slot) {
    {
        BAIDU_SCOPED_LOCK(_tx_mutex);
        if (_tx_ops) {
            _tx_ops[op_index].in_use = false;
            _free_tx_ops.push_back(op_index);
            if (!push && _tx_pull_inflight > 0) {
                --_tx_pull_inflight;
            }
        }
    }
    BAIDU_SCOPED_LOCK(_ctrl_mutex);
    ReleaseCtrlSlotLocked(ctrl_buf);
    if (push) {
        PutBackPeerSlotLocked(peer_slot);
    }
}

bool UrmaEndpoint::BuildBulkSegments(const butil::IOBuf& data, Desc* d,
                                     char* inline_buf,
                                     std::vector<void*>* frames,
                                     bool* uses_source) {
    *uses_source = false;
    BulkArena* arena = GetBulkArena();
    if (arena == nullptr) {
        return false;
    }
    const size_t nblk = data.backing_block_num();
    uint32_t inline_used = 0;
    bool overflow = false;
    bool last_zero_copy = false;
    size_t run_begin = 0;
    size_t run_end = 0;
    uint64_t run_bytes = 0;
    d->nseg = 0;

    auto add_seg = [&](uint64_t len, bool is_inline, uint64_t addr) {
        if (d->nseg >= MAX_SEGS) {
            overflow = true;
            return;
        }
        Seg& s = d->segs[d->nseg++];
        s.len = static_cast<uint32_t>(len);
        s.is_inline = is_inline;
        s.addr = addr;
    };
    auto copy_blocks = [&](size_t begin, size_t end, char* out) {
        for (size_t i = begin; i < end; ++i) {
            const butil::StringPiece sp = data.backing_block(i);
            std::memcpy(out, sp.data(), sp.size());
            out += sp.size();
        }
    };
    auto release_frames = [&]() {
        for (void* f : *frames) {
            arena->Free(f);
        }
        frames->clear();
    };
    // Small or unregistered pieces between zero-copy ranges are carried
    // inline when they fit, gathered into one arena frame otherwise.
    auto flush_run = [&]() -> bool {
        if (run_bytes == 0) {
            return true;
        }
        if (inline_used + run_bytes <= MAX_INLINE) {
            copy_blocks(run_begin, run_end, inline_buf + inline_used);
            inline_used += static_cast<uint32_t>(run_bytes);
            add_seg(run_bytes, true, 0);
        } else {
            char* frame = static_cast<char*>(
                arena->AllocateWithReserve(run_bytes, BulkReceiveReserve()));
            if (frame == nullptr) {
                return false;
            }
            frames->push_back(frame);
            copy_blocks(run_begin, run_end, frame);
            add_seg(run_bytes, false, reinterpret_cast<uint64_t>(frame));
            g_bulk_gather_bytes << static_cast<int64_t>(run_bytes);
        }
        run_bytes = 0;
        last_zero_copy = false;
        return true;
    };

    for (size_t i = 0; i < nblk && !overflow; ++i) {
        const butil::StringPiece sp = data.backing_block(i);
        if (sp.empty()) {
            continue;
        }
        const bool zero_copy = sp.size() >= ZERO_COPY_MIN_REF &&
                               InRegisteredRegion(sp.data(), sp.size());
        if (!zero_copy) {
            if (run_bytes == 0) {
                run_begin = i;
            }
            run_end = i + 1;
            run_bytes += sp.size();
            continue;
        }
        if (!flush_run()) {
            release_frames();
            return false;
        }
        const uint64_t addr = reinterpret_cast<uint64_t>(sp.data());
        if (last_zero_copy && d->nseg > 0) {
            Seg& prev = d->segs[d->nseg - 1];
            if (prev.addr + prev.len == addr &&
                static_cast<uint64_t>(prev.len) + sp.size() <= 0xFFFFFFFFull) {
                prev.len += static_cast<uint32_t>(sp.size());
                continue;
            }
        }
        *uses_source = true;
        add_seg(sp.size(), false, addr);
        last_zero_copy = true;
    }
    if (!overflow && !flush_run()) {
        release_frames();
        return false;
    }
    if (overflow) {
        // Too many pieces for one DESC: copy the whole message into one frame.
        release_frames();
        const size_t len = data.size();
        char* frame = static_cast<char*>(
            arena->AllocateWithReserve(len, BulkReceiveReserve()));
        if (frame == nullptr) {
            return false;
        }
        data.copy_to(frame, len);
        *uses_source = false;
        frames->push_back(frame);
        d->nseg = 0;
        overflow = false;
        add_seg(len, false, reinterpret_cast<uint64_t>(frame));
        g_bulk_gather_bytes << static_cast<int64_t>(len);
    }
    for (uint16_t i = 0; i < d->nseg; ++i) {
        if (!d->segs[i].is_inline) {
            return true;
        }
    }
    // Every byte fit inline. Callers only pass messages much larger than
    // MAX_INLINE, so this does not happen; let the stream path take it.
    release_frames();
    return false;
}

ssize_t UrmaEndpoint::SendBulk(butil::IOBuf* data) {
    const size_t len = data->size();
    uint16_t op_index = 0;
    uint16_t ctrl_buf = 0;
    bool push = false;
    GrantRec peer_slot{};
    if (!ReserveBulkSend(len, &op_index, &ctrl_buf, &push, &peer_slot)) {
        // Publish the wait before checking again so that a completion
        // returning resources in between always wakes the writer.
        _tx_blocked.store(true, butil::memory_order_seq_cst);
        if (!ReserveBulkSend(len, &op_index, &ctrl_buf, &push, &peer_slot)) {
            errno = EAGAIN;
            return -1;
        }
        _tx_blocked.store(false, butil::memory_order_relaxed);
    }

    Desc d;
    char inline_buf[MAX_INLINE];
    std::vector<void*> frames;
    bool uses_source = false;
    if (!BuildBulkSegments(*data, &d, inline_buf, &frames, &uses_source)) {
        UnreserveBulkSend(op_index, ctrl_buf, push, peer_slot);
        g_bulk_stream_fallback << 1;
        return 0;
    }
    uint32_t remote_bytes = 0;
    for (uint16_t i = 0; i < d.nseg; ++i) {
        if (!d.segs[i].is_inline) {
            remote_bytes += d.segs[i].len;
        }
    }
    TxOp& op = _tx_ops[op_index];
    const uint16_t op_gen = op.gen;
    const uint8_t mode = push ? _push_tx : MODE_PULL;
    // Pushes to peers that know MODE_FLAG_ALIGNED land page aligned in the
    // slot when the padding fits.
    const bool aligned_push = push && _peer_bulk_version >= 2 &&
                              len + LandingPad(d) <= peer_slot.cap;
    const uint32_t push_pad = aligned_push ? LandingPad(d) : 0;
    d.mode = aligned_push ? (mode | MODE_FLAG_ALIGNED) : mode;
    d.msg_id = (static_cast<uint32_t>(op_index) << 16) | op_gen;
    d.total_len = static_cast<uint32_t>(len);
    d.slot = push ? peer_slot.slot : 0;
    d.slot_gen = push ? peer_slot.gen : 0;

    // WRITE chunks of a push, prepared before the DESC is posted.
    BulkWork* work = nullptr;
    if (push) {
        work = new BulkWork;
        work->ep = this;
        work->sid = _socket->id();
        work->kind = WR_WRITE;
        work->imm_mode = mode == MODE_PUSH_IMM        ? BulkWork::IMM_ALL
                         : mode == MODE_PUSH_LAST_IMM ? BulkWork::IMM_LAST
                                                      : BulkWork::IMM_NONE;
        work->op_index = op_index;
        work->op_gen = op_gen;
        work->slot = peer_slot.slot;
        work->slot_gen = peer_slot.gen;
        const uint32_t chunk = BulkChunkSize();
        uint64_t off = 0;
        for (uint16_t i = 0; i < d.nseg; ++i) {
            const Seg& s = d.segs[i];
            if (!s.is_inline) {
                for (uint32_t k = 0; k < s.len; k += chunk) {
                    BulkPiece p;
                    p.local = s.addr + k;
                    p.remote = peer_slot.addr + push_pad + off + k;
                    p.len = std::min(chunk, s.len - k);
                    work->pieces.push_back(p);
                }
            }
            off += s.len;
        }
    }

    {
        BAIDU_SCOPED_LOCK(_tx_mutex);
        op.mode = mode;
        op.slot = d.slot;
        op.slot_gen = d.slot_gen;
        op.remote_bytes = remote_bytes;
        op.done_bytes = 0;
        op.submit_us = butil::cpuwide_time_us();
        if (uses_source) {
            op.data.swap(*data);
        }
        op.frames.swap(frames);
    }

    char* buf = CtrlBuf(ctrl_buf);
    size_t off = FRAME_HEADER_LEN;
    off += EncodeDesc(d, inline_buf, buf + off);
    {
        // Pending control records ride along with the DESC.
        BAIDU_SCOPED_LOCK(_ctrl_mutex);
        if (push) {
            // If the peer revoked this slot meanwhile, the DESC answers it.
            for (auto it = _revoked_in_use.begin(); it != _revoked_in_use.end();
                 ++it) {
                if (it->slot == peer_slot.slot && it->gen == peer_slot.gen) {
                    _revoked_in_use.erase(it);
                    break;
                }
            }
        }
        off += PackPendingCtrlLocked(buf + off, _ctrl_buf_size - off);
    }
    EncodeFrameHeader(buf, FRAME_CTRL,
                      static_cast<uint32_t>(off - FRAME_HEADER_LEN));
    if (PostCtrlSend(ctrl_buf, off - FRAME_HEADER_LEN) != 0) {
        const int saved_errno = errno;
        delete work;
        {
            BAIDU_SCOPED_LOCK(_tx_mutex);
            if (uses_source) {
                data->swap(op.data);
            }
            frames.swap(op.frames);
        }
        for (void* f : frames) {
            FreeBulkFrame(f);
        }
        UnreserveBulkSend(op_index, ctrl_buf, push, peer_slot);
        errno = saved_errno;
        return -1;
    }
    // A fully gathered message needs its original blocks only for rollback.
    // Completion may already have recycled op, so only touch the caller's data.
    if (!uses_source) {
        data->clear();
    }
    if (push) {
        g_bulk_tx_push << 1;
        BulkWriteScheduler().Submit(work);
    } else {
        g_bulk_tx_pull << 1;
    }
    g_bulk_tx_bytes << static_cast<int64_t>(len);
    return static_cast<ssize_t>(len);
}

int64_t UrmaEndpoint::PostBulkWork(BulkWork* w, int64_t budget, int* error) {
    *error = 0;
    if (w->kind != WR_READ) {
        const bool allowed =
            (_push_tx == MODE_PUSH_SEND && w->imm_mode == BulkWork::IMM_NONE) ||
            (_push_tx == MODE_PUSH_IMM && w->imm_mode == BulkWork::IMM_ALL) ||
            (_push_tx == MODE_PUSH_LAST_IMM && w->imm_mode == BulkWork::IMM_LAST);
        if (w->kind != WR_WRITE || !allowed) {
            *error = EPROTO;
            return 0;
        }
    }
    if (!_resource || !_resource->jetty || !_resource->remote_jetty ||
        !_resource->remote_seg) {
        return 0;
    }
    urma_target_seg_t* local_seg = GetPoolSegFor(nullptr);
    if (local_seg == nullptr) {
        return 0;
    }
    static const int BATCH = 16;
    urma_jfs_wr_t wrs[BATCH];
    urma_sge_t local_sges[BATCH];
    urma_sge_t remote_sges[BATCH];
    int n = 0;
    int64_t posted = 0;
    while (w->next < w->pieces.size() && n < BATCH && posted < budget) {
        if (!TryAcquire(&_bulk_sq_window, 1)) {
            break;
        }
        const bool last_piece = (w->next + 1 == w->pieces.size());
        const bool piece_imm =
            w->kind == WR_WRITE &&
            (w->imm_mode == BulkWork::IMM_ALL ||
             (w->imm_mode == BulkWork::IMM_LAST && last_piece));
        if (piece_imm && !TryAcquire(&_remote_rq_window_size, 1)) {
            _bulk_sq_window.fetch_add(1, butil::memory_order_relaxed);
            break;
        }
        const BulkPiece& p = w->pieces[w->next];
        const uint64_t local =
            w->local_base != nullptr
                ? reinterpret_cast<uint64_t>(w->local_base) + p.local
                : p.local;
        urma_sge_t& lsge = local_sges[n];
        urma_sge_t& rsge = remote_sges[n];
        std::memset(&lsge, 0, sizeof(lsge));
        std::memset(&rsge, 0, sizeof(rsge));
        lsge.addr = local;
        lsge.len = p.len;
        lsge.tseg = local_seg;
        rsge.addr = p.remote;
        rsge.len = p.len;
        rsge.tseg = _resource->remote_seg;
        urma_jfs_wr_t& wr = wrs[n];
        std::memset(&wr, 0, sizeof(wr));
        wr.flag.bs.complete_enable = 1;
        wr.tjetty = _resource->remote_jetty;
        wr.user_ctx = MakeWrCtx(w->kind, w->op_index, w->op_gen, p.len);
        if (w->kind == WR_READ) {
            wr.opcode = URMA_OPC_READ;
            wr.rw.src.sge = &rsge;
            wr.rw.src.num_sge = 1;
            wr.rw.dst.sge = &lsge;
            wr.rw.dst.num_sge = 1;
        } else {
            wr.opcode = piece_imm ? URMA_OPC_WRITE_IMM : URMA_OPC_WRITE;
            wr.rw.src.sge = &lsge;
            wr.rw.src.num_sge = 1;
            wr.rw.dst.sge = &rsge;
            wr.rw.dst.num_sge = 1;
            if (piece_imm) {
                wr.rw.notify_data = MakePushImm(w->slot, w->slot_gen, p.len);
            }
            if (w->imm_mode == BulkWork::IMM_LAST && last_piece) {
                // The receiver treats this immediate as "all chunks landed".
                wr.flag.bs.place_order = URMA_STRONG_ORDER;
            }
        }
        if (n > 0) {
            wrs[n - 1].next = &wr;
        }
        ++n;
        ++w->next;
        posted += p.len;
    }
    if (n == 0) {
        return 0;
    }
    butil::atomic<int64_t>& inflight =
        (w->kind == WR_READ) ? _bulk_read_inflight : _bulk_write_inflight;
    inflight.fetch_add(posted, butil::memory_order_relaxed);
    urma_jfs_wr_t* bad = nullptr;
    const urma_status_t rc =
        urma_post_jetty_send_wr(_resource->jetty, &wrs[0], &bad);
    if (rc != URMA_SUCCESS) {
        // WRs before `bad' were accepted; nothing completes for the rest.
        int accepted = 0;
        if (bad >= &wrs[0] && bad < &wrs[n]) {
            accepted = static_cast<int>(bad - &wrs[0]);
        }
        int64_t unposted = 0;
        for (int i = accepted; i < n; ++i) {
            unposted += WrCtxLen(wrs[i].user_ctx);
            _bulk_sq_window.fetch_add(1, butil::memory_order_relaxed);
            if (wrs[i].opcode == URMA_OPC_WRITE_IMM) {
                _remote_rq_window_size.fetch_add(1, butil::memory_order_relaxed);
            }
        }
        inflight.fetch_sub(unposted, butil::memory_order_relaxed);
        posted -= unposted;
        LOG(WARNING) << "Fail to post URMA bulk "
                     << (w->kind == WR_READ ? "READ" : "WRITE")
                     << ": status=" << rc << " accepted=" << accepted << "/"
                     << n << " on " << _socket->description();
        // The rest of this work is never posted.
        w->next = w->pieces.size();
        *error = rc > 0 ? rc : EIO;
    }
    return posted;
}

void UrmaEndpoint::OnBulkFrameAllocated(BulkWork* w) {
    if (!_rx_ops || w->op_index >= MAX_INFLIGHT) {
        return;
    }
    RxOp& rx = _rx_ops[w->op_index];
    rx.admit_us.store(butil::cpuwide_time_us(), butil::memory_order_relaxed);
    rx.frame.store(w->local_base, butil::memory_order_release);
}

int UrmaEndpoint::AppendStreamBytes(butil::IOBuf* src_block,
                                     const char* copy_src, size_t len,
                                     ssize_t* delivered) {
    butil::IOBuf* dest = nullptr;
    if (_rx_queue.empty()) {
        dest = &_input_processor.read_buf();
    } else {
        // An earlier bulk message has not landed yet; keep the order.
        if (_rx_queue.back().kind != RX_STREAM) {
            _rx_queue.emplace_back();
            _rx_queue.back().kind = RX_STREAM;
        }
        dest = &_rx_queue.back().data;
    }
    if (src_block != nullptr) {
        if (src_block->cutn(dest, len) != len) {
            errno = EPROTO;
            return -1;
        }
    } else if (dest->append(copy_src, len) != 0) {
        errno = ENOMEM;
        return -1;
    }
    if (_rx_queue.empty()) {
        *delivered += static_cast<ssize_t>(len);
    }
    return 0;
}

ssize_t UrmaEndpoint::HandleRecvFramed(const urma_cr_t& cr, bool zerocopy) {
    const uint32_t len = cr.completion_len;
    const char* buf = static_cast<const char*>(_rbuf_data[_rq_received]);
    uint8_t type = 0;
    uint32_t payload_len = 0;
    if (len < FRAME_HEADER_LEN || buf == nullptr ||
        !DecodeFrameHeader(buf, &type, &payload_len) ||
        payload_len != len - FRAME_HEADER_LEN) {
        LOG(WARNING) << "Malformed URMA frame: completion_len=" << len
                     << " type=" << static_cast<int>(type)
                     << " payload_len=" << payload_len << " on "
                     << _socket->description();
        errno = EPROTO;
        return -1;
    }
    ssize_t delivered = 0;
    if (type == FRAME_CTRL) {
        if (HandleCtrlFrame(buf + FRAME_HEADER_LEN, payload_len) != 0) {
            LOG(WARNING) << "Invalid URMA bulk control frame on "
                         << _socket->description();
            errno = EPROTO;
            return -1;
        }
        // Parsed in place: post the same buffer again.
        if (PostRecv(1, false) < 0) {
            return -1;
        }
    } else {
        // Hand the current block to the parser only if its replacement is
        // registered. Otherwise copy the payload and repost the same block.
        butil::IOBuf replacement;
        void* next = nullptr;
        if (zerocopy &&
            payload_len >= static_cast<uint32_t>(FLAGS_urma_zerocopy_min_size)) {
            next = AllocateRecvBlock(&replacement, GetUrmaRecvBlockSize());
        }
        if (next && GetPoolSegFor(next)) {
            butil::IOBuf& current = _rbuf[_rq_received];
            current.pop_front(FRAME_HEADER_LEN);
            if (AppendStreamBytes(&current, nullptr, payload_len, &delivered) != 0) {
                return -1;
            }
            current.swap(replacement);
            _rbuf_data[_rq_received] = next;
        } else if (AppendStreamBytes(nullptr, buf + FRAME_HEADER_LEN,
                                     payload_len, &delivered) != 0) {
            return -1;
        }
        if (PostRecv(1, false) < 0) {
            return -1;
        }
    }
    SendAck(1);
    return delivered;
}

int UrmaEndpoint::HandleCtrlFrame(const char* data, size_t len) {
    RecordReader reader(data, len);
    std::vector<uint32_t> releases;
    std::vector<GrantRec> grants;
    std::vector<SlotRef> push_dones;
    std::vector<SlotRef> revokes;
    std::vector<SlotRef> returns;
    while (!reader.done()) {
        uint8_t type = 0;
        if (!reader.NextType(&type)) {
            return -1;
        }
        switch (type) {
        case REC_DESC: {
            Desc d;
            if (!reader.ReadDesc(&d) || OnDesc(d) != 0) {
                return -1;
            }
            break;
        }
        case REC_RELEASE:
            if (!reader.ReadReleases(&releases)) {
                return -1;
            }
            break;
        case REC_GRANT:
            if (!reader.ReadGrants(&grants)) {
                return -1;
            }
            break;
        case REC_PUSH_DONE:
            if (!reader.ReadPushDones(&push_dones)) {
                return -1;
            }
            break;
        case REC_REVOKE:
            if (!reader.ReadSlotRefs(REC_REVOKE, &revokes)) {
                return -1;
            }
            break;
        case REC_RETURN:
            if (!reader.ReadSlotRefs(REC_RETURN, &returns)) {
                return -1;
            }
            break;
        default:
            LOG(WARNING) << "Unknown URMA bulk record type "
                         << static_cast<int>(type);
            return -1;
        }
    }
    if (!releases.empty()) {
        OnReleases(releases);
    }
    if (!grants.empty() && OnGrants(grants) != 0) {
        return -1;
    }
    if (!push_dones.empty() && OnPushDones(push_dones) != 0) {
        return -1;
    }
    // After the grants: a revoke may name a slot granted in the same frame.
    if (!revokes.empty()) {
        OnRevokes(revokes);
    }
    if (!returns.empty()) {
        OnReturns(returns);
    }
    return 0;
}

int UrmaEndpoint::OnDesc(const Desc& d) {
    if (d.total_len == 0 || d.total_len > LocalBulkMaxMsg()) {
        LOG(WARNING) << "Bulk message of " << d.total_len
                     << " bytes exceeds the local limit";
        return -1;
    }
    uint32_t remote_bytes = 0;
    for (uint16_t i = 0; i < d.nseg; ++i) {
        if (!d.segs[i].is_inline) {
            remote_bytes += d.segs[i].len;
        }
    }
    if (remote_bytes == 0) {
        return -1;
    }

    const uint8_t mode = BaseMode(d.mode);
    if (mode == MODE_PULL) {
        if (!_rx_ops || _free_rx_ops.empty()) {
            LOG(WARNING) << "Peer exceeded the bulk in-flight limit on "
                         << _socket->description();
            return -1;
        }
        for (uint16_t i = 0; i < d.nseg; ++i) {
            const Seg& s = d.segs[i];
            if (s.is_inline) {
                continue;
            }
            if (s.addr < _peer_seg_va || s.len > _peer_seg_len ||
                s.addr - _peer_seg_va > _peer_seg_len - s.len) {
                LOG(WARNING) << "Bulk segment outside the peer segment on "
                             << _socket->description();
                return -1;
            }
        }
        const uint16_t idx = _free_rx_ops.back();
        _free_rx_ops.pop_back();
        RxOp& rx = _rx_ops[idx];
        rx.in_use = true;
        rx.gen = static_cast<uint16_t>(rx.gen + 1);
        rx.msg_id = d.msg_id;
        rx.total_len = d.total_len;
        rx.remote_bytes = remote_bytes;
        rx.done_bytes = 0;
        // Pad the front of the frame so the READ data lands page aligned.
        rx.pad = LandingPad(d);
        rx.desc_us = butil::cpuwide_time_us();
        rx.admit_us.store(0, butil::memory_order_relaxed);
        rx.frame.store(nullptr, butil::memory_order_relaxed);
        rx.inline_bytes.assign(d.inline_data, d.inline_len);
        rx.inline_segs.clear();

        BulkWork* w = new BulkWork;
        w->ep = this;
        w->sid = _socket->id();
        w->kind = WR_READ;
        w->op_index = idx;
        w->op_gen = rx.gen;
        w->alloc_size = rx.pad + d.total_len;
        const uint32_t chunk = BulkChunkSize();
        uint32_t off = rx.pad;
        for (uint16_t i = 0; i < d.nseg; ++i) {
            const Seg& s = d.segs[i];
            if (s.is_inline) {
                rx.inline_segs.push_back(std::make_pair(off, s.len));
            } else {
                for (uint32_t k = 0; k < s.len; k += chunk) {
                    BulkPiece p;
                    p.local = off + k;
                    p.remote = s.addr + k;
                    p.len = std::min(chunk, s.len - k);
                    w->pieces.push_back(p);
                }
            }
            off += s.len;
        }
        _rx_queue.emplace_back();
        _rx_queue.back().kind = RX_PULL;
        _rx_queue.back().index = idx;
        BulkReadScheduler().Submit(w);
        // The peer had no slot that fits: grant one for the next message.
        MaybeGrantForPull(d.total_len);
        return 0;
    }

    if (mode != _push_rx) {
        LOG(WARNING) << "Unnegotiated bulk mode " << static_cast<int>(d.mode);
        return -1;
    }
    const uint32_t pad =
        (d.mode & MODE_FLAG_ALIGNED) != 0 ? LandingPad(d) : 0;
    {
        BAIDU_SCOPED_LOCK(_slot_mutex);
        if (d.slot >= _slots.size()) {
            return -1;
        }
        PushSlot& slot = _slots[d.slot];
        if (slot.gen != d.slot_gen || slot.state != SLOT_GRANTED ||
            static_cast<uint64_t>(d.total_len) + pad > slot.cap ||
            slot.recv_bytes > remote_bytes) {
            LOG(WARNING) << "Bulk push into an invalid slot " << d.slot
                         << " gen=" << d.slot_gen << " on "
                         << _socket->description();
            return -1;
        }
        slot.state = SLOT_LANDING;
        slot.mode = mode;
        slot.desc_seen = true;
        slot.pad = pad;
        slot.total_len = d.total_len;
        slot.expect_bytes = remote_bytes;
        slot.desc_us = butil::cpuwide_time_us();
        const char* in = d.inline_data;
        uint32_t off = pad;
        for (uint16_t i = 0; i < d.nseg; ++i) {
            if (d.segs[i].is_inline) {
                std::memcpy(slot.frame + off, in, d.segs[i].len);
                in += d.segs[i].len;
            }
            off += d.segs[i].len;
        }
    }
    _rx_queue.emplace_back();
    _rx_queue.back().kind = RX_PUSH;
    _rx_queue.back().index = d.slot;
    return 0;
}

void UrmaEndpoint::OnReleases(const std::vector<uint32_t>& ids) {
    for (uint32_t id : ids) {
        const uint16_t idx = static_cast<uint16_t>(id >> 16);
        const uint16_t gen = static_cast<uint16_t>(id & 0xFFFF);
        butil::IOBuf data;
        std::vector<void*> frames;
        {
            BAIDU_SCOPED_LOCK(_tx_mutex);
            if (!_tx_ops || idx >= MAX_INFLIGHT) {
                continue;
            }
            TxOp& op = _tx_ops[idx];
            if (!op.in_use || op.gen != gen || op.mode != MODE_PULL) {
                LOG_EVERY_SECOND(WARNING) << "Unexpected bulk RELEASE " << id
                                          << " on " << _socket->description();
                continue;
            }
            data.swap(op.data);
            frames.swap(op.frames);
            op.in_use = false;
            _free_tx_ops.push_back(idx);
            if (_tx_pull_inflight > 0) {
                --_tx_pull_inflight;
            }
        }
        for (void* f : frames) {
            FreeBulkFrame(f);
        }
    }
}

int UrmaEndpoint::OnGrants(const std::vector<GrantRec>& grants) {
    BAIDU_SCOPED_LOCK(_ctrl_mutex);
    for (const GrantRec& g : grants) {
        if (g.cap < 4096 || g.addr < _peer_seg_va || g.cap > _peer_seg_len ||
            g.addr - _peer_seg_va > _peer_seg_len - g.cap) {
            LOG(WARNING) << "Invalid bulk slot grant on "
                         << _socket->description();
            return -1;
        }
        if (g.gen == 0 || g.slot >= MAX_PUSH_SLOTS ||
            _peer_slots.size() >= MAX_PUSH_SLOTS) {
            return -1;
        }
        if (_peer_grant_gen.size() <= g.slot) {
            _peer_grant_gen.resize(g.slot + 1, 0x10000u);
        }
        // Negotiated v4 grants arrive on ordered SENDs. Each reuse of
        // the same index advances its generation, including 65535 -> 1.
        const uint32_t previous = _peer_grant_gen[g.slot];
        if (previous == g.gen ||
            (_push_tx != MODE_PULL && previous <= UINT16_MAX &&
             g.gen != NextSlotGen(static_cast<uint16_t>(previous)))) {
            return -1;
        }
        if (_push_tx == MODE_PULL && !_legacy_push_peer) {
            return -1;
        }
        for (const auto& pending : _legacy_grants) {
            if (pending.slot == g.slot) {
                return -1;
            }
        }
        for (const auto& pending : _peer_slots) {
            if (pending.slot == g.slot) {
                return -1;
            }
        }
        _peer_grant_gen[g.slot] = g.gen;
        if (g.slot < _early_revokes.size()) {
            const bool revoked = _early_revokes[g.slot] == g.gen;
            _early_revokes[g.slot] = 0;
            if (revoked) {
                // Validated, but never published to the writer.
                _pending_returns.push_back({g.slot, g.gen});
                _ctrl_pending.store(true, butil::memory_order_relaxed);
                continue;
            }
        }
        if (_push_tx == MODE_PULL) {
            if (_peer_bulk_version >= 4) {
                _legacy_grants.push_back({g.slot, g.gen});
            }
            continue;
        }
        // The peer reuses a slot index only after it is done with every
        // older generation, so an older revoke of this index is stale.
        for (auto it = _revoked_in_use.begin(); it != _revoked_in_use.end();) {
            if (it->slot == g.slot) {
                it = _revoked_in_use.erase(it);
            } else {
                ++it;
            }
        }
        _peer_slots.push_back(g);
    }
    return 0;
}

void UrmaEndpoint::OnRevokes(const std::vector<SlotRef>& refs) {
    BAIDU_SCOPED_LOCK(_ctrl_mutex);
    bool returned = false;
    for (const SlotRef& r : refs) {
        if (_peer_bulk_version < 4 || r.slot >= MAX_PUSH_SLOTS || r.gen == 0) {
            continue;
        }
        const uint32_t previous = r.slot < _peer_grant_gen.size()
                                      ? _peer_grant_gen[r.slot] : 0x10000u;
        if (previous != r.gen) {
            // Older peers may split the records across frames. Before the
            // first grant we have no baseline. Otherwise only the immediate
            // successor can be outstanding, including wraparound.
            if (previous <= UINT16_MAX &&
                r.gen != NextSlotGen(static_cast<uint16_t>(previous))) {
                continue;
            }
            // An unconsumed grant cannot have a successor yet.
            const auto same_slot = [&r](const auto& g) { return g.slot == r.slot; };
            if (std::any_of(_peer_slots.begin(), _peer_slots.end(), same_slot) ||
                std::any_of(_legacy_grants.begin(), _legacy_grants.end(), same_slot)) {
                continue;
            }
            if (_early_revokes.size() <= r.slot) {
                _early_revokes.resize(r.slot + 1, 0);
            }
            _early_revokes[r.slot] = r.gen;
            continue;
        }
        if (_push_tx == MODE_PULL) {
            for (auto it = _legacy_grants.begin(); it != _legacy_grants.end(); ++it) {
                if (it->slot == r.slot && it->gen == r.gen) {
                    _legacy_grants.erase(it);
                    _pending_returns.push_back(r);
                    returned = true;
                    break;
                }
            }
            continue;
        }
        bool found = false;
        for (size_t i = 0; i < _peer_slots.size(); ++i) {
            if (_peer_slots[i].slot == r.slot && _peer_slots[i].gen == r.gen) {
                _peer_slots.erase(_peer_slots.begin() + i);
                found = true;
                break;
            }
        }
        if (found) {
            _pending_returns.push_back(r);
            returned = true;
            continue;
        }
        // A send holds the slot or already pushed into it; in the latter
        // case its DESC answers the revoke. At most one entry per index.
        bool replaced = false;
        for (SlotRef& u : _revoked_in_use) {
            if (u.slot == r.slot) {
                u.gen = r.gen;
                replaced = true;
                break;
            }
        }
        if (!replaced) {
            _revoked_in_use.push_back(r);
        }
    }
    if (returned) {
        _ctrl_pending.store(true, butil::memory_order_relaxed);
    }
}

void UrmaEndpoint::OnReturns(const std::vector<SlotRef>& refs) {
    BAIDU_SCOPED_LOCK(_slot_mutex);
    for (const SlotRef& r : refs) {
        if (r.slot >= _slots.size()) {
            continue;
        }
        PushSlot& slot = _slots[r.slot];
        // The peer never wrote into this generation, so the memory can be
        // reused right away.
        if (slot.frame == nullptr || slot.gen != r.gen ||
            slot.state != SLOT_GRANTED || !slot.revoking || slot.imm_seen ||
            slot.recv_bytes != 0) {
            LOG_EVERY_SECOND(WARNING)
                << "Unexpected bulk slot RETURN " << r.slot << " gen=" << r.gen
                << " on " << _socket->description();
            continue;
        }
        FreeSlotLocked(&slot);
        g_push_returns << 1;
    }
}

int UrmaEndpoint::OnPushDones(const std::vector<SlotRef>& refs) {
    if (_push_rx != MODE_PUSH_SEND) {
        return -1;
    }
    BAIDU_SCOPED_LOCK(_slot_mutex);
    for (const SlotRef& r : refs) {
        // DESC and PUSH_DONE use the same ordered SEND path.
        if (r.slot >= _slots.size()) {
            return -1;
        }
        PushSlot& slot = _slots[r.slot];
        if (slot.gen != r.gen || slot.state != SLOT_LANDING ||
            slot.mode != MODE_PUSH_SEND || slot.done_seen) {
            return -1;
        }
        slot.done_seen = true;
    }
    return 0;
}

int UrmaEndpoint::OnPushImm(uint64_t imm) {
    if ((_push_rx != MODE_PUSH_IMM && _push_rx != MODE_PUSH_LAST_IMM) ||
        !IsPushImm(imm)) {
        return -1;
    }
    const uint32_t idx = PushImmSlot(imm);
    const uint32_t gen = PushImmGen(imm);
    const uint32_t len = PushImmLen(imm);
    BAIDU_SCOPED_LOCK(_slot_mutex);
    if (idx >= _slots.size()) {
        return -1;
    }
    PushSlot& slot = _slots[idx];
    // Chunks may complete before their DESC is processed.
    if (slot.gen != gen ||
        (slot.state != SLOT_GRANTED && slot.state != SLOT_LANDING)) {
        return -1;
    }
    const uint32_t limit = slot.desc_seen ? slot.expect_bytes : slot.cap;
    if (len == 0 || slot.recv_bytes > limit || len > limit - slot.recv_bytes ||
        (_push_rx == MODE_PUSH_LAST_IMM && slot.imm_seen)) {
        return -1;
    }
    slot.recv_bytes += len;
    slot.imm_seen = true;
    return 0;
}

int UrmaEndpoint::OnReadChunkDone(uint64_t ctx) {
    const uint32_t idx = WrCtxIndex(ctx);
    const uint32_t gen = WrCtxGen(ctx);
    const uint32_t len = WrCtxLen(ctx);
    _bulk_read_inflight.fetch_sub(len, butil::memory_order_relaxed);
    _pending_read_done += len;
    if (!_rx_ops || idx >= MAX_INFLIGHT) {
        return -1;
    }
    RxOp& rx = _rx_ops[idx];
    if (!rx.in_use || rx.gen != gen) {
        LOG(WARNING) << "Unexpected bulk READ completion on "
                     << _socket->description();
        return -1;
    }
    rx.done_bytes += len;
    if (rx.done_bytes > rx.remote_bytes) {
        return -1;
    }
    if (rx.done_bytes == rx.remote_bytes) {
        const int64_t now = butil::cpuwide_time_us();
        const int64_t admit = rx.admit_us.load(butil::memory_order_relaxed);
        g_bulk_pull_wait_us << admit - rx.desc_us;
        g_bulk_pull_read_us << now - admit;
    }
    return 0;
}

int UrmaEndpoint::OnWriteChunkDone(uint64_t ctx) {
    const uint32_t idx = WrCtxIndex(ctx);
    const uint32_t gen = WrCtxGen(ctx);
    const uint32_t len = WrCtxLen(ctx);
    _bulk_write_inflight.fetch_sub(len, butil::memory_order_relaxed);
    _pending_write_done += len;
    butil::IOBuf data;
    std::vector<void*> frames;
    bool report_done = false;
    SlotRef ref{};
    {
        BAIDU_SCOPED_LOCK(_tx_mutex);
        if (!_tx_ops || idx >= MAX_INFLIGHT) {
            return -1;
        }
        TxOp& op = _tx_ops[idx];
        if (!op.in_use || op.gen != gen || op.mode == MODE_PULL) {
            LOG(WARNING) << "Unexpected bulk WRITE completion on "
                         << _socket->description();
            return -1;
        }
        op.done_bytes += len;
        if (op.done_bytes > op.remote_bytes) {
            return -1;
        }
        if (op.done_bytes < op.remote_bytes) {
            return 0;
        }
        // Every chunk is placed at the peer; the sources can go.
        const int64_t now = butil::cpuwide_time_us();
        g_bulk_push_write_us << now - op.submit_us;
        if (op.mode == MODE_PUSH_SEND) {
            report_done = true;
            ref.slot = op.slot;
            ref.gen = op.slot_gen;
        }
        data.swap(op.data);
        frames.swap(op.frames);
        op.in_use = false;
        _free_tx_ops.push_back(static_cast<uint16_t>(idx));
    }
    if (report_done) {
        BAIDU_SCOPED_LOCK(_ctrl_mutex);
        _pending_push_dones.push_back(ref);
        _ctrl_pending.store(true, butil::memory_order_relaxed);
    }
    for (void* f : frames) {
        FreeBulkFrame(f);
    }
    return 0;
}

void UrmaEndpoint::OnCtrlSendDone(uint64_t ctx) {
    const uint32_t idx = WrCtxIndex(ctx);
    if (idx >= CTRL_BUF_NUM) {
        return;
    }
    BAIDU_SCOPED_LOCK(_ctrl_mutex);
    _free_ctrl_bufs.push_back(static_cast<uint16_t>(idx));
}

ssize_t UrmaEndpoint::FlushRxQueue() {
    ssize_t bytes = 0;
    while (!_rx_queue.empty()) {
        RxItem& item = _rx_queue.front();
        if (item.kind == RX_STREAM) {
            bytes += static_cast<ssize_t>(item.data.size());
            _input_processor.read_buf().append(item.data.movable());
            _rx_queue.pop_front();
            continue;
        }
        if (item.kind == RX_PULL) {
            RxOp& rx = _rx_ops[item.index];
            char* frame = rx.frame.load(butil::memory_order_acquire);
            if (frame == nullptr || rx.done_bytes != rx.remote_bytes) {
                break;
            }
            const char* in = rx.inline_bytes.data();
            for (const auto& seg : rx.inline_segs) {
                std::memcpy(frame + seg.first, in, seg.second);
                in += seg.second;
            }
            // Keep ownership in rx until IOBuf has installed its deleter.
            if (_input_processor.read_buf().append_user_data(
                    frame + rx.pad, rx.total_len, FreeBulkFrame) != 0) {
                return -1;
            }
            rx.frame.store(nullptr, butil::memory_order_relaxed);
            bytes += rx.total_len;
            g_bulk_rx_bytes << static_cast<int64_t>(rx.total_len);
            {
                BAIDU_SCOPED_LOCK(_ctrl_mutex);
                _pending_releases.push_back(rx.msg_id);
                _ctrl_pending.store(true, butil::memory_order_relaxed);
            }
            rx.in_use = false;
            rx.inline_bytes.clear();
            rx.inline_segs.clear();
            _free_rx_ops.push_back(item.index);
            _rx_queue.pop_front();
            continue;
        }
        // RX_PUSH
        {
            BAIDU_SCOPED_LOCK(_slot_mutex);
            PushSlot& slot = _slots[item.index];
            bool landed = false;
            if (slot.desc_seen) {
                if (slot.mode == MODE_PUSH_IMM) {
                    landed = slot.recv_bytes == slot.expect_bytes;
                } else if (slot.mode == MODE_PUSH_LAST_IMM) {
                    // Strong order: the last chunk lands after the others.
                    landed = slot.imm_seen;
                } else {
                    landed = slot.done_seen;
                }
            }
            if (!landed) {
                break;
            }
            const SocketId sid = _socket->id();
            const uint64_t epoch = _bulk_epoch;
            const uint16_t idx = item.index;
            const uint16_t gen = slot.gen;
            const uint32_t cap = slot.cap;
            if (_input_processor.read_buf().append_user_data(
                    slot.frame + slot.pad, slot.total_len,
                    [sid, epoch, idx, gen, cap](void* p) {
                        UrmaEndpoint::OnPushSlotReleased(
                            sid, epoch, idx, gen, cap, p);
                    }) != 0) {
                return -1;
            }
            slot.state = SLOT_DELIVERED;
            const int64_t now = butil::cpuwide_time_us();
            g_bulk_push_land_us << now - slot.desc_us;
            bytes += slot.total_len;
            g_bulk_rx_bytes << static_cast<int64_t>(slot.total_len);
        }
        _rx_queue.pop_front();
    }
    return bytes;
}

void UrmaEndpoint::OnPushSlotReleased(SocketId sid, uint64_t epoch,
                                      uint16_t slot, uint16_t gen,
                                      uint32_t cap, void* frame) {
    SocketUniquePtr s;
    if (Socket::Address(sid, &s) == 0) {
        UrmaTransport* tp =
            s->_socket_mode == SOCKET_MODE_URMA
                ? static_cast<UrmaTransport*>(s->_transport.get())
                : nullptr;
        UrmaEndpoint* ep = tp ? tp->_urma_ep : nullptr;
        if (ep != nullptr && ep->RegrantSlot(epoch, slot, gen, frame)) {
            return;
        }
    }
    // The connection is gone (its teardown left delivered slots to us).
    FreeBulkFrame(frame);
    UnchargePushBytes(cap);
}

bool UrmaEndpoint::RegrantSlot(uint64_t epoch, uint16_t slot_idx, uint16_t gen,
                               void* frame) {
    GrantRec g;
    {
        BAIDU_SCOPED_LOCK(_slot_mutex);
        if (_push_rx == MODE_PULL || epoch == 0 || epoch != _bulk_epoch ||
            slot_idx >= _slots.size()) {
            return false;
        }
        PushSlot& slot = _slots[slot_idx];
        if (slot.gen != gen || slot.state != SLOT_DELIVERED ||
            static_cast<char*>(frame) != slot.frame + slot.pad) {
            return false;
        }
        if (slot.revoking || ShouldShrinkLocked(slot)) {
            if (!slot.revoking) {
                g_push_shrinks << 1;
            }
            // The peer used up this generation; nothing writes here now.
            FreeSlotLocked(&slot);
            return true;
        }
        slot.gen = NextSlotGen(slot.gen);
        slot.granted_us = butil::monotonic_time_us();
        slot.state = SLOT_GRANTED;
        slot.mode = 0;
        slot.desc_seen = false;
        slot.done_seen = false;
        slot.imm_seen = false;
        slot.pad = 0;
        slot.total_len = 0;
        slot.expect_bytes = 0;
        slot.recv_bytes = 0;
        g.slot = slot_idx;
        g.gen = slot.gen;
        g.cap = slot.cap;
        g.addr = reinterpret_cast<uint64_t>(slot.frame);
    }
    {
        BAIDU_SCOPED_LOCK(_ctrl_mutex);
        _pending_grants.push_back(g);
        _ctrl_pending.store(true, butil::memory_order_relaxed);
    }
    FlushCtrl();
    return true;
}

// ---- Push slot memory ----

uint64_t UrmaEndpoint::PushBytesLocked() const {
    uint64_t bytes = 0;
    for (const PushSlot& slot : _slots) {
        if (slot.frame != nullptr) {
            bytes += slot.cap;
        }
    }
    return bytes;
}

UrmaEndpoint::GrowVerdict UrmaEndpoint::PushGrowVerdictLocked(
    uint32_t cap) const {
    uint32_t live = 0;
    for (const PushSlot& slot : _slots) {
        if (slot.frame != nullptr && !slot.revoking) {
            ++live;
        }
    }
    if (live >= _push_max_slots) {
        return GROW_SLOT_LIMIT;
    }
    if (BulkArenaStalled()) {
        return GROW_NO_MEMORY;
    }
    // Below half the budget any connection grows up to its slot limit; past
    // it, or when memory is short, only up to its fair share. The budget
    // itself is enforced when the slot is charged.
    if (BulkMemoryPressure() ||
        PushChargedBytes() + cap > PushBudgetBytes() / 2) {
        if (PushBytesLocked() + cap > PushFairShare(cap)) {
            return GROW_NO_MEMORY;
        }
    }
    return GROW_OK;
}

bool UrmaEndpoint::ShouldShrinkLocked(const PushSlot& slot) const {
    return BulkMemoryPressure() && PushBytesLocked() > PushFairShare(slot.cap);
}

bool UrmaEndpoint::AddGrantLocked(uint32_t cap, int64_t now_us, GrantRec* g) {
    BulkArena* arena = GetBulkArena();
    if (_push_rx == MODE_PULL || arena == nullptr || !TryChargePushBytes(cap)) {
        return false;
    }
    size_t idx = 0;
    while (idx < _slots.size() && _slots[idx].state != SLOT_FREE) {
        ++idx;
    }
    char* frame = idx < MAX_PUSH_SLOTS
                      ? static_cast<char*>(arena->Allocate(cap))
                      : nullptr;
    if (frame == nullptr) {
        UnchargePushBytes(cap);
        return false;
    }
    if (idx == _slots.size()) {
        _slots.emplace_back();
    }
    PushSlot& slot = _slots[idx];
    // A reused index continues its generations, so stale references to an
    // earlier grant of it are rejected.
    const uint16_t gen = NextSlotGen(slot.gen);
    slot = PushSlot();
    slot.frame = frame;
    slot.cap = cap;
    slot.gen = gen;
    slot.state = SLOT_GRANTED;
    slot.granted_us = now_us;
    g->slot = static_cast<uint16_t>(idx);
    g->gen = gen;
    g->cap = cap;
    g->addr = reinterpret_cast<uint64_t>(frame);
    return true;
}

void UrmaEndpoint::FreeSlotLocked(PushSlot* slot) {
    if (slot->frame != nullptr) {
        BulkArena* arena = GetBulkArena();
        if (arena != nullptr) {
            arena->Free(slot->frame);
        }
        UnchargePushBytes(slot->cap);
    }
    const uint16_t gen = slot->gen;
    *slot = PushSlot();
    slot->gen = gen;
}

void UrmaEndpoint::MaybeGrantForPull(uint32_t total_len) {
    GrantRec g{};
    SlotRef revoke{};
    bool granted = false;
    bool revoked = false;
    {
        BAIDU_SCOPED_LOCK(_slot_mutex);
        if (_push_rx == MODE_PULL || _bulk_epoch == 0 || _push_max_slots == 0) {
            return;
        }
        const uint32_t cap = SlotCapFor(total_len, _push_max_cap);
        if (cap == 0) {
            return;  // larger than any slot; stays on PULL
        }
        const int64_t now = butil::monotonic_time_us();
        const GrowVerdict v = PushGrowVerdictLocked(cap);
        if (v == GROW_OK) {
            granted = AddGrantLocked(cap, now, &g);
            if (!granted) {
                g_push_grant_refused << 1;
            }
        } else if (v == GROW_NO_MEMORY) {
            g_push_grant_refused << 1;
        } else if (_push_revocable && FLAGS_urma_bulk_push_idle_ms > 0) {
            // At the slot limit: revoke the smallest slot that cannot hold
            // such messages and has sat unused for a while, so that a later
            // PULL can take its place.
            const int64_t min_idle_us =
                static_cast<int64_t>(FLAGS_urma_bulk_push_idle_ms) * 1000 / 8;
            size_t victim = _slots.size();
            for (size_t i = 0; i < _slots.size(); ++i) {
                const PushSlot& slot = _slots[i];
                if (slot.frame != nullptr && slot.state == SLOT_GRANTED &&
                    !slot.revoking && !slot.imm_seen && slot.cap < cap &&
                    now - slot.granted_us >= min_idle_us &&
                    (victim == _slots.size() ||
                     slot.cap < _slots[victim].cap)) {
                    victim = i;
                }
            }
            if (victim != _slots.size()) {
                _slots[victim].revoking = true;
                revoke.slot = static_cast<uint16_t>(victim);
                revoke.gen = _slots[victim].gen;
                revoked = true;
            }
        }
    }
    if (!granted && !revoked) {
        return;
    }
    {
        // Sent by AfterCompletionBatch() (this runs on the poller).
        BAIDU_SCOPED_LOCK(_ctrl_mutex);
        if (granted) {
            _pending_grants.push_back(g);
        }
        if (revoked) {
            _pending_revokes.push_back(revoke);
        }
        _ctrl_pending.store(true, butil::memory_order_relaxed);
    }
    if (granted) {
        g_push_grants << 1;
    }
    if (revoked) {
        g_push_revokes << 1;
    }
}

void UrmaEndpoint::TrimIdleGrants(int64_t now_us) {
    if (FLAGS_urma_bulk_push_idle_ms <= 0) {
        return;
    }
    const bool pressure = BulkMemoryPressure();
    int64_t idle_us = static_cast<int64_t>(FLAGS_urma_bulk_push_idle_ms) * 1000;
    uint32_t keep = static_cast<uint32_t>(
        std::max(0, static_cast<int>(FLAGS_urma_bulk_push_keep_slots)));
    if (pressure) {
        idle_us /= 8;
        keep = 0;
    }
    std::vector<SlotRef> revokes;
    {
        BAIDU_SCOPED_LOCK(_slot_mutex);
        if (_bulk_epoch == 0 || !_push_revocable) {
            return;
        }
        uint32_t live = 0;
        std::vector<std::pair<int64_t, uint16_t> > idle;
        for (size_t i = 0; i < _slots.size(); ++i) {
            const PushSlot& slot = _slots[i];
            if (slot.frame == nullptr || slot.revoking) {
                continue;
            }
            ++live;
            if (slot.state == SLOT_GRANTED && !slot.imm_seen &&
                slot.recv_bytes == 0 && now_us - slot.granted_us > idle_us) {
                idle.push_back(std::make_pair(slot.granted_us,
                                              static_cast<uint16_t>(i)));
            }
        }
        // Oldest grants first.
        std::sort(idle.begin(), idle.end());
        for (const auto& e : idle) {
            if (live <= keep) {
                break;
            }
            PushSlot& slot = _slots[e.second];
            slot.revoking = true;
            SlotRef r;
            r.slot = e.second;
            r.gen = slot.gen;
            revokes.push_back(r);
            --live;
        }
    }
    if (revokes.empty()) {
        return;
    }
    {
        BAIDU_SCOPED_LOCK(_ctrl_mutex);
        _pending_revokes.insert(_pending_revokes.end(), revokes.begin(),
                                revokes.end());
        _ctrl_pending.store(true, butil::memory_order_relaxed);
    }
    g_push_revokes << static_cast<int64_t>(revokes.size());
    FlushCtrl();
}

void* UrmaEndpoint::RunGrantSweeper(void*) {
    std::vector<SocketId> ids;
    while (true) {
        bthread_usleep(GRANT_SWEEP_INTERVAL_US);
        if (FLAGS_urma_bulk_push_idle_ms <= 0) {
            continue;
        }
        {
            PushConnRegistry& reg = PushConns();
            BAIDU_SCOPED_LOCK(reg.mutex);
            ids.assign(reg.ids.begin(), reg.ids.end());
        }
        const int64_t now = butil::monotonic_time_us();
        for (SocketId id : ids) {
            SocketUniquePtr s;
            if (Socket::Address(id, &s) != 0) {
                continue;
            }
            UrmaTransport* tp =
                s->_socket_mode == SOCKET_MODE_URMA
                    ? static_cast<UrmaTransport*>(s->_transport.get())
                    : nullptr;
            UrmaEndpoint* ep = tp ? tp->_urma_ep : nullptr;
            if (ep != nullptr) {
                ep->TrimIdleGrants(now);
            }
        }
    }
    return nullptr;
}

void UrmaEndpoint::MaybeWakeWriter() {
    if (_tx_blocked.load(butil::memory_order_relaxed) &&
        _tx_blocked.exchange(false, butil::memory_order_seq_cst)) {
        _socket->WakeAsEpollOut();
    }
}

void UrmaEndpoint::ReportChunksDone() {
    if (_pending_read_done > 0) {
        const int64_t done = _pending_read_done;
        _pending_read_done = 0;
        BulkReadScheduler().OnChunksDone(done);
    }
    if (_pending_write_done > 0) {
        const int64_t done = _pending_write_done;
        _pending_write_done = 0;
        BulkWriteScheduler().OnChunksDone(done);
    }
}

ssize_t UrmaEndpoint::AfterCompletionBatch() {
    const ssize_t delivered = FlushRxQueue();
    if (delivered < 0) {
        return -1;
    }
    // OnChunksDone() pumps; otherwise pump when this batch returned send
    // queue slots or credits that queued work may be waiting for.
    const bool reads_done = _pending_read_done > 0;
    const bool writes_done = _pending_write_done > 0;
    ReportChunksDone();
    if (!reads_done && _bulk_sq_returned &&
        BulkReadScheduler().queued() > 0) {
        BulkReadScheduler().Pump();
    }
    if (!writes_done && (_bulk_sq_returned || _credit_returned) &&
        BulkWriteScheduler().queued() > 0) {
        BulkWriteScheduler().Pump();
    }
    _bulk_sq_returned = false;
    _credit_returned = false;
    if (_ctrl_pending.load(butil::memory_order_relaxed)) {
        FlushCtrl();
    }
    MaybeWakeWriter();
    return delivered;
}

// ============================================================================
// Debug / polling-mode stubs.
// ============================================================================

std::string UrmaEndpoint::GetStateStr() const {
    switch (_state.load(butil::memory_order_acquire)) {
    case UNINIT:        return "UNINIT";
    case C_ALLOC_RES:   return "C_ALLOC_RES";
    case C_HELLO_SEND:  return "C_HELLO_SEND";
    case C_HELLO_WAIT:  return "C_HELLO_WAIT";
    case C_IMPORT_PEER: return "C_IMPORT_PEER";
    case C_ACK_SEND:    return "C_ACK_SEND";
    case S_HELLO_WAIT:  return "S_HELLO_WAIT";
    case S_ALLOC_RES:   return "S_ALLOC_RES";
    case S_IMPORT_PEER: return "S_IMPORT_PEER";
    case S_HELLO_SEND:  return "S_HELLO_SEND";
    case S_ACK_WAIT:    return "S_ACK_WAIT";
    case ESTABLISHED:   return "ESTABLISHED";
    case FALLBACK_TCP:  return "FALLBACK_TCP";
    case FAILED:        return "FAILED";
    }
    return "UNKNOWN";
}

void UrmaEndpoint::DebugInfo(std::ostream& os, butil::StringPiece) const {
    os << "state=" << GetStateStr()
       << " sq_size=" << _sq_size << " rq_size=" << _rq_size
       << " remote_recv_block_size=" << _remote_recv_block_size
       << " sq_window=" << _sq_window_size.load(butil::memory_order_relaxed)
       << " remote_rq_window=" << _remote_rq_window_size.load(butil::memory_order_relaxed)
       << " handshake_version=" << _handshake_version
       << " read_buf=" << _input_processor.read_buf().size()
       << " bulk=" << _framed.load(butil::memory_order_relaxed);
    if (_framed.load(butil::memory_order_relaxed)) {
        os << " bulk_sq_window="
           << _bulk_sq_window.load(butil::memory_order_relaxed)
           << " bulk_read_inflight="
           << _bulk_read_inflight.load(butil::memory_order_relaxed)
           << " bulk_write_inflight="
           << _bulk_write_inflight.load(butil::memory_order_relaxed)
           << " peer_bulk_max_msg=" << _peer_bulk_max_msg
           << " tx_blocked=" << _tx_blocked.load(butil::memory_order_relaxed);
    }
}

int UrmaEndpoint::WaitCqEvent(SocketUniquePtr& s,
                              urma_jfc_t** event_jfc) {
    if (!_resource || !_resource->jfce || !_resource->jfc) {
        errno = ENODEV;
        return -1;
    }
    *event_jfc = nullptr;
    int count = urma_wait_jfc(_resource->jfce, 1, 0, event_jfc);
    if (count < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR) {
            return 0;
        }
        const int saved_errno = errno;
        PLOG(ERROR) << "Fail to wait URMA JFC event from "
                    << s->description();
        s->SetFailed(saved_errno, "Fail to wait URMA JFC event: %s",
                     berror(saved_errno));
        return -1;
    }
    if (count == 0) {
        return 0;
    }
    if (*event_jfc != _resource->jfc) {
        LOG(ERROR) << "Unexpected URMA JFC event on " << s->description();
        errno = EPROTO;
        s->SetFailed(EPROTO, "Unexpected URMA JFC event");
        return -1;
    }
    return 1;
}

int UrmaEndpoint::ReqNotifyCq() {
    if (!_resource || !_resource->jfc) {
        errno = ENODEV;
        return -1;
    }
    const int rc = urma_rearm_jfc(_resource->jfc, false);
    if (rc != URMA_SUCCESS) {
        errno = rc;
        PLOG(WARNING) << "Fail to rearm URMA JFC";
        _socket->SetFailed(rc, "Fail to rearm URMA JFC: %s", berror(rc));
        return -1;
    }
    return 0;
}

int UrmaEndpoint::PollingModeInitialize(
        bthread_tag_t tag, std::function<void()> callback,
        std::function<void()> init_fn, std::function<void()> release_fn) {
    if (!FLAGS_urma_use_polling) {
        return 0;
    }
    if (tag >= _poller_groups.size() ||
        _poller_groups[tag].pollers.empty()) {
        errno = EINVAL;
        return -1;
    }
    auto& group = _poller_groups[tag];
    bool expected = false;
    if (!group.running.compare_exchange_strong(expected, true)) {
        return 0;
    }
    struct FnArgs {
        Poller* poller;
        butil::atomic<bool>* running;
    };
    auto fn = [](void* p) -> void* {
        std::unique_ptr<FnArgs> args(static_cast<FnArgs*>(p));
        Poller* poller = args->poller;
        butil::atomic<bool>* running = args->running;
        std::unordered_set<SocketId> cq_sids;
        CqSidOp op;

        if (poller->init_fn) {
            poller->init_fn();
        }
        while (running->load(butil::memory_order_relaxed)) {
            while (poller->op_queue.Dequeue(op)) {
                if (op.type == CqSidOp::ADD) {
                    cq_sids.emplace(op.sid);
                } else {
                    cq_sids.erase(op.sid);
                }
            }
            for (SocketId sid : cq_sids) {
                SocketUniquePtr s;
                if (Socket::Address(sid, &s) == 0) {
                    PollCq(s.get());
                }
            }
            if (poller->callback) {
                poller->callback();
            }
            if (FLAGS_urma_poller_yield || cq_sids.empty()) {
                bthread_yield();
            }
        }
        if (poller->release_fn) {
            poller->release_fn();
        }
        return nullptr;
    };

    auto& pollers = group.pollers;
    for (size_t i = 0; i < pollers.size(); ++i) {
        pollers[i].callback = callback;
        pollers[i].init_fn = init_fn;
        pollers[i].release_fn = release_fn;
        std::unique_ptr<FnArgs> args(new (std::nothrow)
                                        FnArgs{&pollers[i], &group.running});
        if (!args) {
            group.running.store(false, butil::memory_order_relaxed);
            for (size_t j = 0; j < i; ++j) {
                bthread_join(pollers[j].tid, nullptr);
                pollers[j].tid = INVALID_BTHREAD;
            }
            errno = ENOMEM;
            return -1;
        }
        bthread_attr_t attr = FLAGS_urma_disable_bthread
                                  ? BTHREAD_ATTR_PTHREAD
                                  : BTHREAD_ATTR_NORMAL;
        attr.tag = tag;
        bthread_attr_set_name(&attr, "UrmaPolling");
        const int rc = bthread_start_background(
            &pollers[i].tid, &attr, fn, args.get());
        if (rc != 0) {
            group.running.store(false, butil::memory_order_relaxed);
            for (size_t j = 0; j < i; ++j) {
                bthread_join(pollers[j].tid, nullptr);
                pollers[j].tid = INVALID_BTHREAD;
            }
            errno = rc;
            return -1;
        }
        args.release();
    }
    return 0;
}

void UrmaEndpoint::PollingModeRelease(bthread_tag_t tag) {
    if (!FLAGS_urma_use_polling || tag >= _poller_groups.size()) {
        return;
    }
    auto& group = _poller_groups[tag];
    group.running.store(false, butil::memory_order_relaxed);
    for (auto& poller : group.pollers) {
        if (poller.tid != INVALID_BTHREAD) {
            bthread_join(poller.tid, nullptr);
            poller.tid = INVALID_BTHREAD;
        }
    }
}

void UrmaEndpoint::PollerAddCqSid() {
    if (_cq_sid == INVALID_SOCKET_ID || _poller_groups.empty()) {
        return;
    }
    _poller_tag = bthread_self_tag();
    if (_poller_tag >= _poller_groups.size()) {
        return;
    }
    auto& pollers = _poller_groups[_poller_tag].pollers;
    if (pollers.empty()) {
        return;
    }
    const size_t index =
        butil::fmix32(_cq_sid) % pollers.size();
    pollers[index].op_queue.Enqueue(
        CqSidOp{CqSidOp::ADD, _cq_sid});
}

void UrmaEndpoint::PollerRemoveCqSid() {
    if (_cq_sid == INVALID_SOCKET_ID || _poller_groups.empty() ||
        _poller_tag >= _poller_groups.size()) {
        return;
    }
    auto& pollers = _poller_groups[_poller_tag].pollers;
    if (pollers.empty()) {
        return;
    }
    const size_t index =
        butil::fmix32(_cq_sid) % pollers.size();
    pollers[index].op_queue.Enqueue(
        CqSidOp{CqSidOp::REMOVE, _cq_sid});
}

int UrmaEndpoint::GlobalInitialize() {
    if (FLAGS_urma_bulk_enable && GetUrmaContext() != nullptr) {
        const char* reason = LocalBulkDisabledReason();
        if (reason == nullptr) {
            LOG(INFO) << "URMA bulk path available: threshold="
                      << BulkThreshold() << " chunk=" << BulkChunkSize()
                      << " max_msg=" << LocalBulkMaxMsg()
                      << " single_sge_framing=" << (GetUrmaMaxSge() < 2);
        } else {
            LOG(WARNING) << "URMA bulk path disabled: " << reason;
        }
    }
    // Pre-allocate the prepared jetty pool. Skipped if URMA init is skipped
    // (unit-test mode).
    if (FLAGS_urma_use_polling && _poller_groups.empty()) {
        if (FLAGS_urma_poller_num <= 0) {
            LOG(ERROR) << "urma_poller_num must be positive";
            errno = EINVAL;
            return -1;
        }
        size_t ntags = static_cast<size_t>(FLAGS_task_group_ntags);
        if (ntags == 0) {
            ntags = 1;
        }
        _poller_groups = std::vector<PollerGroup>(ntags);
    }
    if (g_prepared_cnt > 0) {
        return 0;
    }
    urma_context_t* ctx = GetUrmaContext();
    if (!ctx) {
        return 0;
    }
    const int prepared_jetty_count = PreparedJettyCount();
    for (int i = 0; i < prepared_jetty_count; ++i) {
        auto* r = new (std::nothrow) UrmaResource();
        if (!r) {
            break;
        }
        r->jfce = urma_create_jfce(ctx);
        if (!r->jfce ||
            (!FLAGS_urma_use_polling && r->jfce->fd < 0)) {
            delete r;
            break;
        }
        const uint32_t bulk_sq = LocalBulkSqCapacity();
        urma_jfc_cfg_t jfc_cfg{};
        jfc_cfg.depth = static_cast<uint32_t>(
            FLAGS_urma_sq_size + bulk_sq + FLAGS_urma_rq_size);
        jfc_cfg.jfce = r->jfce;
        r->jfc = urma_create_jfc(ctx, &jfc_cfg);
        if (!r->jfc) {
            delete r;
            break;
        }
        urma_jfr_cfg_t jfr_cfg{};
        jfr_cfg.depth = static_cast<uint32_t>(FLAGS_urma_rq_size);
        jfr_cfg.trans_mode = URMA_TM_RM;
        jfr_cfg.max_sge = 1;
        jfr_cfg.min_rnr_timer = URMA_TYPICAL_MIN_RNR_TIMER;
        jfr_cfg.jfc = r->jfc;
        r->jfr = urma_create_jfr(ctx, &jfr_cfg);
        if (!r->jfr) {
            delete r;
            break;
        }
        urma_jetty_cfg_t jetty_cfg{};
        jetty_cfg.flag.bs.share_jfr = 1;
        jetty_cfg.jfs_cfg.depth =
            static_cast<uint32_t>(FLAGS_urma_sq_size + bulk_sq);
        jetty_cfg.jfs_cfg.trans_mode = URMA_TM_RM;
        jetty_cfg.jfs_cfg.priority = GetUrmaJettyPriority();
        jetty_cfg.jfs_cfg.max_sge =
            static_cast<uint8_t>(GetUrmaMaxSge());
        jetty_cfg.jfs_cfg.rnr_retry = URMA_TYPICAL_RNR_RETRY;
        jetty_cfg.jfs_cfg.err_timeout = URMA_TYPICAL_ERR_TIMEOUT;
        jetty_cfg.jfs_cfg.jfc = r->jfc;
        jetty_cfg.shared.jfr = r->jfr;
        jetty_cfg.shared.jfc = r->jfc;
        r->jetty = urma_create_jetty(ctx, &jetty_cfg);
        if (!r->jetty) {
            delete r;
            break;
        }
        r->next = g_prepared_list;
        g_prepared_list = r;
        ++g_prepared_cnt;
    }
    return 0;
}

void UrmaEndpoint::GlobalRelease() {
    {
        BAIDU_SCOPED_LOCK(g_prepared_mutex);
        while (g_prepared_list) {
            UrmaResource* next = g_prepared_list->next;
            delete g_prepared_list;
            g_prepared_list = next;
        }
        g_prepared_cnt = 0;
    }
    for (size_t tag = 0; tag < _poller_groups.size(); ++tag) {
        PollingModeRelease(static_cast<bthread_tag_t>(tag));
    }
}

}  // namespace urma
}  // namespace brpc

#endif  // BRPC_WITH_URMA
