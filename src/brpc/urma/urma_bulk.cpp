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

#include "brpc/urma/urma_bulk.h"

#if BRPC_WITH_URMA

#include <errno.h>
#include <algorithm>
#include <cstring>

#include "butil/errno.h"
#include "butil/logging.h"
#include "butil/sys_byteorder.h"
#include "butil/time.h"
#include "bthread/unstable.h"

#include "bvar/passive_status.h"
#include "bvar/reducer.h"

#include "brpc/socket.h"
#include "brpc/urma/urma_endpoint.h"

namespace brpc {
namespace urma {

DEFINE_bool(urma_bulk_enable, false,
            "Move large messages with one-sided READ/WRITE instead of "
            "receive-buffer sized SENDs. Negotiated per connection.");
DEFINE_int32(urma_bulk_arena_mb, 1024,
             "Size of the registered arena that backs bulk landing frames, "
             "push slots and gather buffers. 0 disables "
             "the bulk path.");
DEFINE_int32(urma_bulk_threshold, 32 * 1024,
             "Minimum message size in bytes for bulk transfer. [4096, 1GiB]");
DEFINE_int32(urma_bulk_chunk_kb, 512,
             "Size of one READ/WRITE chunk in KiB. [64, 8192]");
DEFINE_int32(urma_bulk_read_window_kb, 4096,
             "Bytes of READ chunks in flight for the whole process, in KiB");
DEFINE_int32(urma_bulk_write_window_kb, 1024,
             "Bytes of WRITE chunks in flight for the whole process, in KiB. "
             "Two default chunks keep the link busy; a larger window lets "
             "several messages share the link and all of them finish later.");
DEFINE_int32(urma_bulk_push_slots, 0,
             "Most landing slots a client connection grants to its server "
             "for pushed responses. Slots are granted on demand and sized to "
             "the messages seen. 0 keeps responses on PULL, which reserves "
             "no push slots. Only the mock grants slots.");
DEFINE_int32(urma_bulk_server_push_slots, 0,
             "Most landing slots a server connection grants to its client, "
             "so that requests are pushed instead of being READ by the "
             "server. 0 keeps requests on PULL.");
DEFINE_int32(urma_bulk_push_slot_kb, 8 * 1024 + 64,
             "Largest capacity of one push landing slot in KiB. Slots are "
             "sized to the message; larger messages fall back to PULL.");
DEFINE_int32(urma_bulk_push_budget_mb, 0,
             "Push landing slot memory of all connections of the process, in "
             "MiB. When it is used up, messages fall back to PULL. 0 means "
             "half of --urma_bulk_arena_mb.");
DEFINE_int32(urma_bulk_push_idle_ms, 1000,
             "Revoke push slots the peer has not used for this long (an "
             "eighth of it under memory pressure). Needs peers of bulk "
             "version >= 4. 0 never revokes.");
DEFINE_int32(urma_bulk_push_keep_slots, 1,
             "Idle push slots a connection keeps when memory is not short.");
DEFINE_bool(urma_bulk_push_imm, false,
            "Signal every pushed chunk with WRITE_IMM. When false (default), "
            "pushes use plain WRITEs followed by one PUSH_DONE control "
            "record.");
DEFINE_bool(urma_bulk_push_last_imm, false,
            "Push with plain WRITEs and make only the last chunk a WRITE_IMM "
            "in strong placement order: one notification per message and no "
            "wait for WRITE completions. Correct only if the device places "
            "URMA_STRONG_ORDER WRs after all earlier WRs of the jetty; "
            "mock tests cannot verify device ordering. Overrides "
            "--urma_bulk_push_imm toward peers that support it.");
DEFINE_int32(urma_bulk_sq_size, 128,
             "Extra send-queue depth reserved for bulk READ/WRITE and control "
             "WRs per connection. [16, 4096]");
DEFINE_int32(urma_bulk_max_msg_mb, 64,
             "Largest message this process accepts through the bulk path");

// ============================================================================
// BulkArena
// ============================================================================

const size_t BulkArena::ARENA_PAGE_SIZE;

int BulkArena::Init(void* base, size_t size) {
    if (base == nullptr ||
        reinterpret_cast<uintptr_t>(base) % ARENA_PAGE_SIZE != 0 ||
        size < ARENA_PAGE_SIZE) {
        errno = EINVAL;
        return -1;
    }
    _base = static_cast<char*>(base);
    _npages = static_cast<uint32_t>(size / ARENA_PAGE_SIZE);
    _size = static_cast<size_t>(_npages) * ARENA_PAGE_SIZE;
    _alloc_pages.assign(_npages, 0);
    _free_by_start.clear();
    _free_by_size.clear();
    _free_by_start[0] = _npages;
    _free_by_size.insert(std::make_pair(_npages, 0u));
    return 0;
}

void BulkArena::ReclaimQuarantineLocked(int64_t now_us) {
    while (!_quarantine.empty() && _quarantine.front().first <= now_us) {
        const uint32_t start = _quarantine.front().second;
        _quarantine.pop_front();
        _quarantined_pages.fetch_sub(_alloc_pages[start],
                                     butil::memory_order_relaxed);
        FreeLocked(start);
    }
}

void* BulkArena::Allocate(size_t size) {
    return AllocateWithReserve(size, 0);
}

void* BulkArena::AllocateWithReserve(size_t size, size_t reserve) {
    if (size == 0 || size > _size) {
        return nullptr;
    }
    const uint32_t n = static_cast<uint32_t>((size + ARENA_PAGE_SIZE - 1) / ARENA_PAGE_SIZE);
    BAIDU_SCOPED_LOCK(_mutex);
    if (!_quarantine.empty()) {
        ReclaimQuarantineLocked(butil::monotonic_time_us());
    }
    auto it = _free_by_size.lower_bound(std::make_pair(n, 0u));
    if (it == _free_by_size.end()) {
        return nullptr;
    }
    if (reserve != 0) {
        // Best fit leaves the largest extent untouched unless it is the
        // only candidate. Include quarantined and granted pages as in use.
        auto largest = _free_by_size.rbegin();
        const size_t remaining = largest->first - (*largest == *it ? n : 0);
        if (remaining * ARENA_PAGE_SIZE < reserve) {
            return nullptr;
        }
    }
    const uint32_t len = it->first;
    const uint32_t start = it->second;
    _free_by_size.erase(it);
    _free_by_start.erase(start);
    if (len > n) {
        _free_by_start[start + n] = len - n;
        _free_by_size.insert(std::make_pair(len - n, start + n));
    }
    _alloc_pages[start] = n;
    _used_pages.fetch_add(n, butil::memory_order_relaxed);
    return _base + static_cast<size_t>(start) * ARENA_PAGE_SIZE;
}

void BulkArena::FreeLocked(uint32_t start) {
    uint32_t n = _alloc_pages[start];
    _alloc_pages[start] = 0;
    _used_pages.fetch_sub(n, butil::memory_order_relaxed);
    // Merge with the following free range.
    auto next = _free_by_start.find(start + n);
    if (next != _free_by_start.end()) {
        _free_by_size.erase(std::make_pair(next->second, next->first));
        n += next->second;
        _free_by_start.erase(next);
    }
    // Merge with the preceding free range.
    auto prev = _free_by_start.lower_bound(start);
    if (prev != _free_by_start.begin()) {
        --prev;
        if (prev->first + prev->second == start) {
            _free_by_size.erase(std::make_pair(prev->second, prev->first));
            start = prev->first;
            n += prev->second;
            _free_by_start.erase(prev);
        }
    }
    _free_by_start[start] = n;
    _free_by_size.insert(std::make_pair(n, start));
}

// The page holding @p. Allocations start on a page, so a pointer into the
// first page of an allocation maps to its start page.
static bool ArenaPageOf(const char* base, uint32_t npages, const void* p,
                        uint32_t* page) {
    const char* c = static_cast<const char*>(p);
    if (c < base) {
        return false;
    }
    const size_t off = static_cast<size_t>(c - base);
    if (off / BulkArena::ARENA_PAGE_SIZE >= npages) {
        return false;
    }
    *page = static_cast<uint32_t>(off / BulkArena::ARENA_PAGE_SIZE);
    return true;
}

void BulkArena::Free(void* p) {
    uint32_t start = 0;
    if (!ArenaPageOf(_base, _npages, p, &start)) {
        LOG(ERROR) << "Free a pointer not allocated by the URMA bulk arena: "
                   << p;
        return;
    }
    BAIDU_SCOPED_LOCK(_mutex);
    if (_alloc_pages[start] == 0) {
        LOG(ERROR) << "Double free in the URMA bulk arena: " << p;
        return;
    }
    FreeLocked(start);
}

void BulkArena::Quarantine(void* p, int64_t delay_us) {
    uint32_t start = 0;
    if (!ArenaPageOf(_base, _npages, p, &start)) {
        LOG(ERROR) << "Quarantine a pointer not allocated by the URMA bulk "
                      "arena: " << p;
        return;
    }
    BAIDU_SCOPED_LOCK(_mutex);
    if (_alloc_pages[start] == 0) {
        LOG(ERROR) << "Quarantine a free URMA bulk frame: " << p;
        return;
    }
    // Entries are appended in due order because the delay is constant.
    _quarantine.push_back(
        std::make_pair(butil::monotonic_time_us() + delay_us, start));
    _quarantined_pages.fetch_add(_alloc_pages[start],
                                 butil::memory_order_relaxed);
}

size_t BulkArena::AllocationSize(const void* p) {
    uint32_t start = 0;
    if (!ArenaPageOf(_base, _npages, p, &start)) {
        return 0;
    }
    BAIDU_SCOPED_LOCK(_mutex);
    return static_cast<size_t>(_alloc_pages[start]) * ARENA_PAGE_SIZE;
}

size_t BulkArena::largest_free() {
    BAIDU_SCOPED_LOCK(_mutex);
    if (_free_by_size.empty()) {
        return 0;
    }
    return static_cast<size_t>(_free_by_size.rbegin()->first) * ARENA_PAGE_SIZE;
}

static BulkArena* g_bulk_arena = nullptr;

BulkArena* GetBulkArena() { return g_bulk_arena; }

static size_t ArenaUsedBytes(void*) {
    return g_bulk_arena ? g_bulk_arena->used_bytes() : 0;
}
static size_t ArenaQuarantinedBytes(void*) {
    return g_bulk_arena ? g_bulk_arena->quarantined_bytes() : 0;
}
// Includes quarantined memory, which is reused after the delay.
static bvar::PassiveStatus<size_t> g_arena_used_var(
    "urma_bulk_arena_used_bytes", ArenaUsedBytes, nullptr);
static bvar::PassiveStatus<size_t> g_arena_quarantined_var(
    "urma_bulk_arena_quarantined_bytes", ArenaQuarantinedBytes, nullptr);

void SetBulkArena(BulkArena* arena) { g_bulk_arena = arena; }

// ---- Push slot budget and memory pressure ----

static butil::atomic<int64_t> g_push_charged(0);
static butil::atomic<int64_t> g_last_arena_stall_us(0);
static bvar::Adder<int64_t> g_arena_stalls("urma_bulk_arena_stall_count");
// How long one exhausted PULL admission counts as memory pressure.
static const int64_t ARENA_STALL_PRESSURE_US = 100 * 1000;

size_t PushBudgetBytes() {
    if (g_bulk_arena == nullptr) {
        return 0;
    }
    const size_t cap = g_bulk_arena->capacity();
    if (FLAGS_urma_bulk_push_budget_mb <= 0) {
        return cap / 2;
    }
    return std::min(cap,
                    static_cast<size_t>(FLAGS_urma_bulk_push_budget_mb) << 20);
}

size_t PushChargedBytes() {
    return static_cast<size_t>(
        std::max<int64_t>(0, g_push_charged.load(butil::memory_order_relaxed)));
}

bool TryChargePushBytes(size_t n) {
    const int64_t budget = static_cast<int64_t>(PushBudgetBytes());
    int64_t cur = g_push_charged.load(butil::memory_order_relaxed);
    do {
        if (cur + static_cast<int64_t>(n) > budget) {
            return false;
        }
    } while (!g_push_charged.compare_exchange_weak(
        cur, cur + static_cast<int64_t>(n), butil::memory_order_relaxed));
    return true;
}

void UnchargePushBytes(size_t n) {
    g_push_charged.fetch_sub(static_cast<int64_t>(n),
                             butil::memory_order_relaxed);
}

void NoteArenaStall() {
    g_last_arena_stall_us.store(butil::monotonic_time_us(),
                                butil::memory_order_relaxed);
    g_arena_stalls << 1;
}

bool BulkMemoryPressure() {
    if (g_bulk_arena == nullptr) {
        return false;
    }
    const size_t budget = PushBudgetBytes();
    if (PushChargedBytes() > budget / 4 * 3) {
        return true;
    }
    const size_t cap = g_bulk_arena->capacity();
    const size_t used = g_bulk_arena->used_bytes();
    if (used > cap || cap - used < cap / 8) {
        return true;
    }
    return BulkArenaStalled();
}

bool BulkArenaStalled() {
    const int64_t stall =
        g_last_arena_stall_us.load(butil::memory_order_relaxed);
    return stall != 0 &&
           butil::monotonic_time_us() - stall < ARENA_STALL_PRESSURE_US;
}

static size_t PushChargedForVar(void*) { return PushChargedBytes(); }
static size_t PushBudgetForVar(void*) { return PushBudgetBytes(); }
static bvar::PassiveStatus<size_t> g_push_charged_var(
    "urma_bulk_push_reserved_bytes", PushChargedForVar, nullptr);
static bvar::PassiveStatus<size_t> g_push_budget_var(
    "urma_bulk_push_budget_bytes", PushBudgetForVar, nullptr);

void FreeBulkFrame(void* frame) {
    if (g_bulk_arena) {
        g_bulk_arena->Free(frame);
    }
}

uint32_t BulkChunkSize() {
    int64_t kb = FLAGS_urma_bulk_chunk_kb;
    kb = std::max<int64_t>(64, std::min<int64_t>(kb, 8192));
    return std::min<uint32_t>(static_cast<uint32_t>(kb * 1024),
                              bulk_wire::MAX_CHUNK);
}

size_t BulkThreshold() {
    int64_t t = FLAGS_urma_bulk_threshold;
    t = std::max<int64_t>(4096, std::min<int64_t>(t, 1LL << 30));
    return static_cast<size_t>(t);
}

// ============================================================================
// Wire format.
// ============================================================================

namespace bulk_wire {

uint32_t LocalPushFlags(bool mock, bool grant, bool imm, bool last_imm) {
    // Real providers need a verified remote-write teardown guarantee first.
    if (!mock) {
        return 0;
    }
    uint32_t flags = PUSH_SEND_TX;
    if (imm) {
        flags |= PUSH_IMM_TX;
    }
    if (last_imm) {
        flags |= PUSH_LAST_IMM_TX;
    }
    if (grant) {
        flags |= PUSH_SEND_RX | PUSH_IMM_RX | PUSH_LAST_IMM_RX;
    }
    return flags;
}

Mode NegotiatePush(uint32_t sender, uint32_t receiver, uint32_t peer_version) {
    if (peer_version < 4) {
        return MODE_PULL;
    }
    const uint32_t common = sender & (receiver >> 1);
    if (common & PUSH_LAST_IMM_TX) {
        return MODE_PUSH_LAST_IMM;
    }
    if (common & PUSH_IMM_TX) {
        return MODE_PUSH_IMM;
    }
    return (common & PUSH_SEND_TX) ? MODE_PUSH_SEND : MODE_PULL;
}

namespace {

class Writer {
public:
    explicit Writer(char* p) : _p(p) {}
    void u8(uint8_t v) { *_p++ = static_cast<char>(v); }
    void u16(uint16_t v) {
        v = butil::HostToNet16(v);
        memcpy(_p, &v, sizeof(v));
        _p += sizeof(v);
    }
    void u32(uint32_t v) {
        v = butil::HostToNet32(v);
        memcpy(_p, &v, sizeof(v));
        _p += sizeof(v);
    }
    void u64(uint64_t v) {
        v = butil::HostToNet64(v);
        memcpy(_p, &v, sizeof(v));
        _p += sizeof(v);
    }
    void bytes(const char* d, size_t n) {
        memcpy(_p, d, n);
        _p += n;
    }
    char* pos() const { return _p; }

private:
    char* _p;
};

inline uint16_t Get16(const char* p) {
    uint16_t v;
    memcpy(&v, p, sizeof(v));
    return butil::NetToHost16(v);
}
inline uint32_t Get32(const char* p) {
    uint32_t v;
    memcpy(&v, p, sizeof(v));
    return butil::NetToHost32(v);
}
inline uint64_t Get64(const char* p) {
    uint64_t v;
    memcpy(&v, p, sizeof(v));
    return butil::NetToHost64(v);
}

const uint32_t SEG_FLAG_INLINE = 0x1;

}  // namespace

void EncodeFrameHeader(void* out, FrameType type, uint32_t payload_len) {
    Writer w(static_cast<char*>(out));
    w.u8(type);
    w.u8(0);
    w.u16(0);
    w.u32(payload_len);
}

bool DecodeFrameHeader(const void* in, uint8_t* type, uint32_t* payload_len) {
    const char* p = static_cast<const char*>(in);
    *type = static_cast<uint8_t>(p[0]);
    *payload_len = Get32(p + 4);
    return *type == FRAME_STREAM || *type == FRAME_CTRL;
}

size_t DescSize(const Desc& d) {
    size_t inline_len = 0;
    for (uint16_t i = 0; i < d.nseg; ++i) {
        if (d.segs[i].is_inline) {
            inline_len += d.segs[i].len;
        }
    }
    return DESC_HEADER_LEN + d.nseg * DESC_SEG_LEN + inline_len;
}

uint32_t LandingPad(const Desc& d) {
    uint64_t off = 0;
    for (uint16_t i = 0; i < d.nseg; ++i) {
        if (!d.segs[i].is_inline) {
            break;
        }
        off += d.segs[i].len;
    }
    return static_cast<uint32_t>((LANDING_ALIGN - off % LANDING_ALIGN) %
                                 LANDING_ALIGN);
}

size_t EncodeDesc(const Desc& d, const char* inline_bytes, char* out) {
    Writer w(out);
    w.u8(REC_DESC);
    w.u8(d.mode);
    w.u16(d.nseg);
    w.u32(d.msg_id);
    w.u32(d.total_len);
    w.u16(d.slot);
    w.u16(d.slot_gen);
    size_t inline_len = 0;
    for (uint16_t i = 0; i < d.nseg; ++i) {
        w.u32(d.segs[i].len);
        w.u32(d.segs[i].is_inline ? SEG_FLAG_INLINE : 0);
        w.u64(d.segs[i].is_inline ? 0 : d.segs[i].addr);
        if (d.segs[i].is_inline) {
            inline_len += d.segs[i].len;
        }
    }
    if (inline_len > 0) {
        w.bytes(inline_bytes, inline_len);
    }
    return static_cast<size_t>(w.pos() - out);
}

bool RecordReader::NextType(uint8_t* type) const {
    if (_p >= _end) {
        return false;
    }
    *type = static_cast<uint8_t>(_p[0]);
    return true;
}

bool RecordReader::ReadDesc(Desc* d) {
    if (static_cast<size_t>(_end - _p) < DESC_HEADER_LEN ||
        static_cast<uint8_t>(_p[0]) != REC_DESC) {
        return false;
    }
    d->mode = static_cast<uint8_t>(_p[1]);
    d->nseg = Get16(_p + 2);
    d->msg_id = Get32(_p + 4);
    d->total_len = Get32(_p + 8);
    d->slot = Get16(_p + 12);
    d->slot_gen = Get16(_p + 14);
    _p += DESC_HEADER_LEN;
    if (d->nseg == 0 || d->nseg > MAX_SEGS ||
        static_cast<size_t>(_end - _p) < d->nseg * DESC_SEG_LEN) {
        return false;
    }
    uint64_t total = 0;
    uint32_t inline_len = 0;
    for (uint16_t i = 0; i < d->nseg; ++i) {
        Seg& s = d->segs[i];
        s.len = Get32(_p);
        const uint32_t flags = Get32(_p + 4);
        s.is_inline = (flags & SEG_FLAG_INLINE) != 0;
        s.addr = Get64(_p + 8);
        _p += DESC_SEG_LEN;
        if (s.len == 0) {
            return false;
        }
        total += s.len;
        if (s.is_inline) {
            inline_len += s.len;
        }
    }
    if (total != d->total_len || inline_len > MAX_INLINE ||
        static_cast<size_t>(_end - _p) < inline_len) {
        return false;
    }
    d->inline_data = _p;
    d->inline_len = inline_len;
    _p += inline_len;
    return true;
}

bool RecordReader::ReadCountedHeader(uint8_t type, size_t item_len,
                                     uint16_t* count) {
    if (static_cast<size_t>(_end - _p) < RECORD_HEADER_LEN ||
        static_cast<uint8_t>(_p[0]) != type) {
        return false;
    }
    *count = Get16(_p + 2);
    _p += RECORD_HEADER_LEN;
    return *count > 0 &&
           static_cast<size_t>(_end - _p) >= *count * item_len;
}

bool RecordReader::ReadReleases(std::vector<uint32_t>* out) {
    uint16_t count = 0;
    if (!ReadCountedHeader(REC_RELEASE, RELEASE_ITEM_LEN, &count)) {
        return false;
    }
    for (uint16_t i = 0; i < count; ++i) {
        out->push_back(Get32(_p));
        _p += RELEASE_ITEM_LEN;
    }
    return true;
}

bool RecordReader::ReadGrants(std::vector<GrantRec>* out) {
    uint16_t count = 0;
    if (!ReadCountedHeader(REC_GRANT, GRANT_ITEM_LEN, &count)) {
        return false;
    }
    for (uint16_t i = 0; i < count; ++i) {
        GrantRec g;
        g.slot = Get16(_p);
        g.gen = Get16(_p + 2);
        g.cap = Get32(_p + 4);
        g.addr = Get64(_p + 8);
        out->push_back(g);
        _p += GRANT_ITEM_LEN;
    }
    return true;
}

bool RecordReader::ReadPushDones(std::vector<SlotRef>* out) {
    return ReadSlotRefs(REC_PUSH_DONE, out);
}

bool RecordReader::ReadSlotRefs(uint8_t type, std::vector<SlotRef>* out) {
    uint16_t count = 0;
    if (!ReadCountedHeader(type, SLOT_REF_ITEM_LEN, &count)) {
        return false;
    }
    for (uint16_t i = 0; i < count; ++i) {
        SlotRef r;
        r.slot = Get16(_p);
        r.gen = Get16(_p + 2);
        out->push_back(r);
        _p += SLOT_REF_ITEM_LEN;
    }
    return true;
}

static size_t CountFitting(size_t n, size_t avail, size_t item_len) {
    if (avail < RECORD_HEADER_LEN + item_len) {
        return 0;
    }
    return std::min<size_t>(std::min<size_t>(n, 0xFFFF),
                            (avail - RECORD_HEADER_LEN) / item_len);
}

size_t EncodeReleases(const uint32_t* ids, size_t n, size_t avail, char* out,
                      size_t* consumed) {
    const size_t k = CountFitting(n, avail, RELEASE_ITEM_LEN);
    *consumed = k;
    if (k == 0) {
        return 0;
    }
    Writer w(out);
    w.u8(REC_RELEASE);
    w.u8(0);
    w.u16(static_cast<uint16_t>(k));
    for (size_t i = 0; i < k; ++i) {
        w.u32(ids[i]);
    }
    return static_cast<size_t>(w.pos() - out);
}

size_t EncodeGrants(const GrantRec* grants, size_t n, size_t avail, char* out,
                    size_t* consumed) {
    const size_t k = CountFitting(n, avail, GRANT_ITEM_LEN);
    *consumed = k;
    if (k == 0) {
        return 0;
    }
    Writer w(out);
    w.u8(REC_GRANT);
    w.u8(0);
    w.u16(static_cast<uint16_t>(k));
    for (size_t i = 0; i < k; ++i) {
        w.u16(grants[i].slot);
        w.u16(grants[i].gen);
        w.u32(grants[i].cap);
        w.u64(grants[i].addr);
    }
    return static_cast<size_t>(w.pos() - out);
}

size_t EncodePushDones(const SlotRef* refs, size_t n, size_t avail, char* out,
                       size_t* consumed) {
    return EncodeSlotRefs(REC_PUSH_DONE, refs, n, avail, out, consumed);
}

size_t EncodeSlotRefs(RecordType type, const SlotRef* refs, size_t n,
                      size_t avail, char* out, size_t* consumed) {
    const size_t k = CountFitting(n, avail, SLOT_REF_ITEM_LEN);
    *consumed = k;
    if (k == 0) {
        return 0;
    }
    Writer w(out);
    w.u8(type);
    w.u8(0);
    w.u16(static_cast<uint16_t>(k));
    for (size_t i = 0; i < k; ++i) {
        w.u16(refs[i].slot);
        w.u16(refs[i].gen);
    }
    return static_cast<size_t>(w.pos() - out);
}

}  // namespace bulk_wire

// ============================================================================
// BulkScheduler
// ============================================================================

int64_t BulkScheduler::window() const {
    return std::max<int64_t>(BulkChunkSize(),
                             static_cast<int64_t>(*_window_kb_flag) * 1024);
}

void BulkScheduler::Submit(BulkWork* w) {
    {
        BAIDU_SCOPED_LOCK(_mutex);
        _queue.push_back(w);
        _queued_view.store(_queue.size(), butil::memory_order_relaxed);
    }
    Pump();
}

void BulkScheduler::OnChunksDone(int64_t bytes) {
    if (bytes <= 0) {
        return;
    }
    {
        BAIDU_SCOPED_LOCK(_mutex);
        _inflight -= bytes;
        if (_inflight < 0) {
            _inflight = 0;
        }
        _inflight_view.store(_inflight, butil::memory_order_relaxed);
    }
    Pump();
}

void BulkScheduler::RemoveEndpoint(UrmaEndpoint* ep, int64_t inflight) {
    std::vector<BulkWork*> removed;
    {
        BAIDU_SCOPED_LOCK(_mutex);
        for (auto it = _queue.begin(); it != _queue.end();) {
            if ((*it)->ep == ep) {
                removed.push_back(*it);
                it = _queue.erase(it);
            } else {
                ++it;
            }
        }
        _inflight -= std::max<int64_t>(inflight, 0);
        if (_inflight < 0) {
            _inflight = 0;
        }
        _inflight_view.store(_inflight, butil::memory_order_relaxed);
        _queued_view.store(_queue.size(), butil::memory_order_relaxed);
    }
    for (BulkWork* w : removed) {
        delete w;
    }
    Pump();
}

void BulkScheduler::RetryTimer(void* arg) {
    BulkScheduler* sched = static_cast<BulkScheduler*>(arg);
    {
        BAIDU_SCOPED_LOCK(sched->_mutex);
        sched->_timer_armed = false;
    }
    sched->Pump();
}

void BulkScheduler::Pump() {
    // References are dropped after unlocking: the last reference of a socket
    // may recycle it, and recycling calls RemoveEndpoint(). Sockets whose
    // posts failed are also failed after unlocking because SetFailed() may
    // run RPC callbacks that write and pump again.
    std::vector<SocketUniquePtr> holds;
    std::vector<std::pair<SocketId, int> > failed;
    std::vector<BulkWork*> finished;
    {
        BAIDU_SCOPED_LOCK(_mutex);
        const int64_t win = window();
        for (auto it = _queue.begin();
             it != _queue.end() && _inflight < win;) {
            BulkWork* w = *it;
            SocketUniquePtr s;
            if (Socket::Address(w->sid, &s) != 0) {
                // The connection failed. Chunks it already posted are given
                // back when it releases its resources.
                finished.push_back(w);
                it = _queue.erase(it);
                continue;
            }
            if (w->alloc_size > 0 && w->local_base == nullptr) {
                BulkArena* arena = GetBulkArena();
                void* frame = arena ? arena->Allocate(w->alloc_size) : nullptr;
                if (frame == nullptr) {
                    // Keep the order of admission: retry the oldest message
                    // when memory comes back. Push slots shrink meanwhile
                    // (see BulkMemoryPressure()).
                    NoteArenaStall();
                    LOG_EVERY_SECOND(WARNING)
                        << "URMA bulk arena exhausted: need " << w->alloc_size
                        << " bytes, used=" << (arena ? arena->used_bytes() : 0)
                        << "/" << (arena ? arena->capacity() : 0)
                        << ". Increase --urma_bulk_arena_mb";
                    if (!_timer_armed) {
                        bthread_timer_t timer;
                        if (bthread_timer_add(&timer,
                                              butil::microseconds_from_now(1000),
                                              RetryTimer, this) == 0) {
                            _timer_armed = true;
                        }
                    }
                    holds.push_back(std::move(s));
                    break;
                }
                w->local_base = static_cast<char*>(frame);
                w->ep->OnBulkFrameAllocated(w);
            }
            int error = 0;
            const int64_t posted =
                w->ep->PostBulkWork(w, win - _inflight, &error);
            _inflight += posted;
            if (error != 0) {
                failed.push_back(std::make_pair(w->sid, error));
            }
            holds.push_back(std::move(s));
            if (w->next >= w->pieces.size()) {
                finished.push_back(w);
                it = _queue.erase(it);
            } else {
                // Out of send-queue slots or credits on that connection; it
                // pumps again when its completions return them.
                ++it;
            }
        }
        _inflight_view.store(_inflight, butil::memory_order_relaxed);
        _queued_view.store(_queue.size(), butil::memory_order_relaxed);
    }
    for (BulkWork* w : finished) {
        delete w;
    }
    for (const auto& f : failed) {
        Socket::SetFailed(f.first);
        LOG(WARNING) << "Failed socket " << f.first
                     << " after a bulk post error: " << berror(f.second);
    }
}

BulkScheduler& BulkReadScheduler() {
    static BulkScheduler* s =
        new BulkScheduler(&FLAGS_urma_bulk_read_window_kb);
    return *s;
}

BulkScheduler& BulkWriteScheduler() {
    static BulkScheduler* s =
        new BulkScheduler(&FLAGS_urma_bulk_write_window_kb);
    return *s;
}

}  // namespace urma
}  // namespace brpc

#endif  // BRPC_WITH_URMA
