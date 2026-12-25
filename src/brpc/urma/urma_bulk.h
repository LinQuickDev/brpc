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

#ifndef BRPC_URMA_BULK_H
#define BRPC_URMA_BULK_H

// One-sided bulk path of UrmaTransport.
//
// Messages at least --urma_bulk_threshold bytes long are not cut into
// receive-buffer sized SENDs. The sender announces the message with one small
// descriptor (a DESC control record) and the payload moves with one-sided
// operations, chunked by --urma_bulk_chunk_kb:
//
//   * PULL: the receiver READs the payload from the sender's registered
//     memory into a contiguous landing frame and returns a RELEASE record.
//     Requests (client -> server) use PULL unless the server grants push
//     slots (--urma_bulk_server_push_slots); with PULL the server decides
//     when and how fast inbound data enters, across all of its clients.
//   * PUSH: the sender WRITEs the payload into a landing slot the receiver
//     granted in advance and reports the end with a PUSH_DONE record once
//     every WRITE completed. Slots are granted on demand (a PULL DESC asks
//     for one), sized to the message and bounded by a process-wide budget;
//     idle ones are revoked (see "Push slot memory" below).
//     --urma_bulk_push_imm makes every chunk a WRITE_IMM instead;
//     --urma_bulk_push_last_imm makes only the last chunk a WRITE_IMM placed
//     in strong order after the others.
//     Responses (server -> client) use PUSH whenever the client has a free
//     slot large enough, and fall back to PULL otherwise.
//
// READs and WRITEs from all connections of the process are posted by two
// global schedulers, oldest message first, with a byte window each. This
// keeps a few messages in flight per direction so that complete messages are
// produced continuously instead of many half-transferred ones.
//
// All bulk memory comes from one arena placed in the same registered segment
// as the IOBuf block pool, so the handshake's single segment covers it.
//
// Push slot memory: a receiver grants a slot when the peer sends a PULL DESC
// although it could have pushed, i.e. when the peer ran out of fitting
// slots. The slot is sized to that message (rounded to arena pages, at most
// --urma_bulk_push_slot_kb) and charged to --urma_bulk_push_budget_mb, a
// budget shared by every connection of the process. Past half the budget,
// or under arena pressure, a connection grows only up to its fair share of
// the budget. Slots the peer has not used for --urma_bulk_push_idle_ms are
// revoked (REVOKE, answered by RETURN; peers of BULK_VERSION >= 4), and under
// pressure slots coming back from the application are freed instead of
// granted again, so new messages fall back to PULL.

#if BRPC_WITH_URMA

#include <cstddef>
#include <cstdint>
#include <deque>
#include <map>
#include <set>
#include <utility>
#include <vector>

#include <gflags/gflags.h>

#include "butil/atomicops.h"
#include "butil/macros.h"
#include "butil/synchronization/lock.h"
#include "bthread/unstable.h"
#include "brpc/socket_id.h"

namespace brpc {
namespace urma {

class UrmaEndpoint;

DECLARE_bool(urma_bulk_enable);
DECLARE_int32(urma_bulk_arena_mb);
DECLARE_int32(urma_bulk_threshold);
DECLARE_int32(urma_bulk_chunk_kb);
DECLARE_int32(urma_bulk_read_window_kb);
DECLARE_int32(urma_bulk_write_window_kb);
DECLARE_int32(urma_bulk_push_slots);
DECLARE_int32(urma_bulk_server_push_slots);
DECLARE_int32(urma_bulk_push_slot_kb);
DECLARE_int32(urma_bulk_push_budget_mb);
DECLARE_int32(urma_bulk_push_idle_ms);
DECLARE_int32(urma_bulk_push_keep_slots);
DECLARE_bool(urma_bulk_push_imm);
DECLARE_bool(urma_bulk_push_last_imm);
DECLARE_int32(urma_bulk_sq_size);
DECLARE_int32(urma_bulk_max_msg_mb);

// ---------------------------------------------------------------------------
// Arena of registered memory for bulk frames. Allocations are rounded up to
// 64KiB pages and served best-fit with coalescing, so a 2MiB message costs
// 2MiB + one page at most, not the next power of two.
// ---------------------------------------------------------------------------
class BulkArena {
public:
    static const size_t ARENA_PAGE_SIZE = 64 * 1024;

    BulkArena() = default;

    // Manage [base, base + size). @base must be ARENA_PAGE_SIZE aligned.
    int Init(void* base, size_t size);

    // Returns nullptr when no free range is large enough.
    void* Allocate(size_t size);
    // Keep a contiguous receive extent available at admission time.
    void* AllocateWithReserve(size_t size, size_t reserve);
    // @p may point anywhere in the first page of an allocation, so callers
    // can hand out an aligned interior pointer and free it directly.
    void Free(void* p);
    // Free @p after @delay_us. Used for memory a peer may still write into
    // after the connection that granted it went away.
    void Quarantine(void* p, int64_t delay_us);

    bool Contains(const void* p, size_t len) const {
        const char* c = static_cast<const char*>(p);
        return c >= _base && len <= _size &&
               static_cast<size_t>(c - _base) <= _size - len;
    }
    // Capacity of the allocation starting at @p, 0 if @p is not one.
    size_t AllocationSize(const void* p);
    size_t capacity() const { return _size; }
    size_t used_bytes() const {
        return _used_pages.load(butil::memory_order_relaxed) * ARENA_PAGE_SIZE;
    }
    size_t quarantined_bytes() const {
        return _quarantined_pages.load(butil::memory_order_relaxed) *
               ARENA_PAGE_SIZE;
    }
    // Largest allocation that can still succeed (approximate, for logging).
    size_t largest_free();

private:
    void FreeLocked(uint32_t start);
    void ReclaimQuarantineLocked(int64_t now_us);

    char* _base{nullptr};
    size_t _size{0};
    uint32_t _npages{0};
    butil::Mutex _mutex;
    std::map<uint32_t, uint32_t> _free_by_start;            // start -> npages
    std::set<std::pair<uint32_t, uint32_t> > _free_by_size;  // (npages, start)
    std::vector<uint32_t> _alloc_pages;   // start page -> npages, 0 if free
    std::deque<std::pair<int64_t, uint32_t> > _quarantine;  // (due_us, start)
    butil::atomic<size_t> _used_pages{0};
    butil::atomic<size_t> _quarantined_pages{0};

    DISALLOW_COPY_AND_ASSIGN(BulkArena);
};

// The process-wide arena, or nullptr when the bulk path is disabled.
BulkArena* GetBulkArena();
// Called by urma_helper.cpp once the registered region is set up.
void SetBulkArena(BulkArena* arena);

// IOBuf deleter for frames owned by the arena.
void FreeBulkFrame(void* frame);

// Process-wide budget of push landing slot memory, in bytes.
size_t PushBudgetBytes();
// Bytes of push slots currently allocated by all connections.
size_t PushChargedBytes();
// Charge @n bytes to the push budget. Returns false if it would overflow.
bool TryChargePushBytes(size_t n);
void UnchargePushBytes(size_t n);
// A PULL landing frame could not be allocated.
void NoteArenaStall();
// Whether that happened within the last 100ms. No new push slot is granted
// then: the memory goes to the PULL landings that wait for it.
bool BulkArenaStalled();
// True when bulk memory is short: the push budget is more than 3/4 used,
// less than 1/8 of the arena is free, or a PULL admission found the arena
// exhausted within the last 100ms. Push slots then shrink toward PULL.
bool BulkMemoryPressure();

// ---------------------------------------------------------------------------
// Wire format. Every payload SEND of a bulk-enabled connection starts with an
// 8-byte frame header. STREAM frames carry ordinary stream bytes, CTRL frames
// carry a sequence of control records. All integers are big endian.
// ---------------------------------------------------------------------------
namespace bulk_wire {

// 2: PUSH may carry MODE_FLAG_ALIGNED.
// 3: MODE_PUSH_LAST_IMM.
// 4: REVOKE / RETURN records.
const uint32_t BULK_VERSION = 4;
// One-sided payload lands at this alignment so every DMA packet stays
// inside one page and covers whole cache lines.
const uint32_t LANDING_ALIGN = 4096;
const size_t FRAME_HEADER_LEN = 8;
// Largest number of segments in one DESC.
const uint32_t MAX_SEGS = 8;
// Largest number of payload bytes carried inline in one DESC.
const uint32_t MAX_INLINE = 2048;
// Size of the per-connection control send buffers.
const uint32_t CTRL_BUF_SIZE = 4096;
// Largest number of bulk messages in flight per connection and direction.
const uint32_t MAX_INFLIGHT = 256;

enum FrameType : uint8_t {
    FRAME_STREAM = 1,
    FRAME_CTRL = 2,
};

enum RecordType : uint8_t {
    REC_DESC = 1,
    REC_RELEASE = 2,
    REC_GRANT = 3,
    REC_PUSH_DONE = 4,
    // Sent only to peers of BULK_VERSION >= 4.
    REC_REVOKE = 5,  // grantor -> grantee: give these unused slots back
    REC_RETURN = 6,  // grantee -> grantor: these slots will not be written
};

enum Mode : uint8_t {
    MODE_PULL = 1,
    MODE_PUSH_IMM = 2,
    MODE_PUSH_SEND = 3,
    // Plain WRITEs, then one WRITE_IMM placed in strong order after them:
    // its arrival means the whole message landed. Needs the device to honor
    // URMA_STRONG_ORDER on the jetty (peers of BULK_VERSION >= 3 only).
    MODE_PUSH_LAST_IMM = 4,
};
// Adjacent TX/RX bits describe one direction of one completion mode.
// Missing flags on a legacy hello never imply permission to WRITE.
enum PushCapability : uint32_t {
    PUSH_SEND_TX = 1u << 0,
    PUSH_SEND_RX = 1u << 1,
    PUSH_IMM_TX = 1u << 2,
    PUSH_IMM_RX = 1u << 3,
    PUSH_LAST_IMM_TX = 1u << 4,
    PUSH_LAST_IMM_RX = 1u << 5,
};

uint32_t LocalPushFlags(bool mock, bool grant, bool imm, bool last_imm);
Mode NegotiatePush(uint32_t sender, uint32_t receiver, uint32_t peer_version);

// Set on a PUSH DESC when the sender wrote the message LandingPad() bytes
// into the slot (peers of BULK_VERSION >= 2 only).
const uint8_t MODE_FLAG_ALIGNED = 0x80;
inline uint8_t BaseMode(uint8_t mode) { return mode & 0x7F; }

// [type:1][0:3][payload_len:4]
void EncodeFrameHeader(void* out, FrameType type, uint32_t payload_len);
bool DecodeFrameHeader(const void* in, uint8_t* type, uint32_t* payload_len);

struct Seg {
    uint32_t len;
    bool is_inline;
    uint64_t addr;  // sender address, unused for inline segments
};

// DESC: [type:1][mode:1][nseg:2][msg_id:4][total_len:4][slot:2][slot_gen:2]
//       nseg x [len:4][flags:4][addr:8], then the inline bytes in order.
const size_t DESC_HEADER_LEN = 16;
const size_t DESC_SEG_LEN = 16;
// Smallest receive buffer that holds the largest DESC frame. Both peers need
// at least this much for the bulk path.
const size_t MIN_RECV_BLOCK =
    FRAME_HEADER_LEN + DESC_HEADER_LEN + MAX_SEGS * DESC_SEG_LEN + MAX_INLINE;
struct Desc {
    uint8_t mode{0};
    uint16_t nseg{0};
    uint32_t msg_id{0};
    uint32_t total_len{0};
    uint16_t slot{0};
    uint16_t slot_gen{0};
    Seg segs[MAX_SEGS];
    // Decoded inline bytes, pointing into the receive buffer.
    const char* inline_data{nullptr};
    uint32_t inline_len{0};
};

struct GrantRec {
    uint16_t slot;
    uint16_t gen;
    uint32_t cap;
    uint64_t addr;
};

struct SlotRef {
    uint16_t slot;
    uint16_t gen;
};

const size_t RECORD_HEADER_LEN = 4;  // [type:1][0:1][count:2]
const size_t RELEASE_ITEM_LEN = 4;
const size_t GRANT_ITEM_LEN = 16;
const size_t PUSH_DONE_ITEM_LEN = 4;
// REVOKE and RETURN items have the PUSH_DONE layout: [slot:2][gen:2].
const size_t SLOT_REF_ITEM_LEN = 4;

size_t DescSize(const Desc& d);
// Bytes placed before a message in its landing frame or slot so that its
// first one-sided segment starts at LANDING_ALIGN.
uint32_t LandingPad(const Desc& d);
// Writes the DESC record and @inline_len inline bytes. Returns bytes written.
size_t EncodeDesc(const Desc& d, const char* inline_bytes, char* out);

// Sequential reader over a CTRL frame payload. Every Read* returns false on a
// malformed record.
class RecordReader {
public:
    RecordReader(const char* data, size_t len) : _p(data), _end(data + len) {}
    bool done() const { return _p >= _end; }
    // Peek at the next record type.
    bool NextType(uint8_t* type) const;
    bool ReadDesc(Desc* d);
    bool ReadReleases(std::vector<uint32_t>* out);
    bool ReadGrants(std::vector<GrantRec>* out);
    bool ReadPushDones(std::vector<SlotRef>* out);
    // PUSH_DONE, REVOKE or RETURN.
    bool ReadSlotRefs(uint8_t type, std::vector<SlotRef>* out);

private:
    bool ReadCountedHeader(uint8_t type, size_t item_len, uint16_t* count);
    const char* _p;
    const char* _end;
};

// Appends one counted record with as many items as fit in @avail bytes.
// Returns bytes written; *consumed is the number of items taken.
size_t EncodeReleases(const uint32_t* ids, size_t n, size_t avail, char* out,
                      size_t* consumed);
size_t EncodeGrants(const GrantRec* grants, size_t n, size_t avail, char* out,
                    size_t* consumed);
size_t EncodePushDones(const SlotRef* refs, size_t n, size_t avail, char* out,
                       size_t* consumed);
// PUSH_DONE, REVOKE or RETURN.
size_t EncodeSlotRefs(RecordType type, const SlotRef* refs, size_t n,
                      size_t avail, char* out, size_t* consumed);

// Completion context of bulk send-queue WRs:
//   [kind:4][index:16][gen:16][0:4][len:24]
// Kind 0 is reserved for the original pure-ACK (0) and stream (1) WRs.
enum WrKind : uint64_t {
    WR_CTRL = 2,
    WR_READ = 3,
    WR_WRITE = 4,
};
inline uint64_t MakeWrCtx(uint64_t kind, uint32_t index, uint32_t gen,
                          uint32_t len) {
    return (kind << 60) | (static_cast<uint64_t>(index & 0xFFFF) << 44) |
           (static_cast<uint64_t>(gen & 0xFFFF) << 28) | (len & 0xFFFFFF);
}
inline uint64_t WrCtxKind(uint64_t ctx) { return ctx >> 60; }
inline uint32_t WrCtxIndex(uint64_t ctx) { return (ctx >> 44) & 0xFFFF; }
inline uint32_t WrCtxGen(uint64_t ctx) { return (ctx >> 28) & 0xFFFF; }
inline uint32_t WrCtxLen(uint64_t ctx) { return ctx & 0xFFFFFF; }

// Immediate data of PUSH WRITE_IMMs: [magic:8][slot:16][gen:16][0:..][len:24]
const uint64_t PUSH_IMM_MAGIC = 0xB5;
inline uint64_t MakePushImm(uint32_t slot, uint32_t gen, uint32_t len) {
    return (PUSH_IMM_MAGIC << 56) | (static_cast<uint64_t>(slot & 0xFFFF) << 40) |
           (static_cast<uint64_t>(gen & 0xFFFF) << 24) | (len & 0xFFFFFF);
}
inline bool IsPushImm(uint64_t imm) { return (imm >> 56) == PUSH_IMM_MAGIC; }
inline uint32_t PushImmSlot(uint64_t imm) { return (imm >> 40) & 0xFFFF; }
inline uint32_t PushImmGen(uint64_t imm) { return (imm >> 24) & 0xFFFF; }
inline uint32_t PushImmLen(uint64_t imm) { return imm & 0xFFFFFF; }

// Largest chunk length representable in a WR context or immediate.
const uint32_t MAX_CHUNK = (1u << 23);  // 8MiB

}  // namespace bulk_wire

// ---------------------------------------------------------------------------
// Global schedulers of one-sided chunks.
// ---------------------------------------------------------------------------

// One chunk of a bulk transfer. For READ, @local is the destination and
// @remote the source; for WRITE the other way round.
struct BulkPiece {
    uint64_t local;   // offset from BulkWork::local_base, or an address
    uint64_t remote;  // peer address
    uint32_t len;
};

struct BulkWork {
    UrmaEndpoint* ep{nullptr};
    SocketId sid{INVALID_SOCKET_ID};
    // Which WRITE pieces carry an immediate (each consumes a peer credit).
    enum ImmMode : uint8_t {
        IMM_NONE = 0,
        IMM_ALL = 1,
        IMM_LAST = 2,  // last piece only, in strong placement order
    };
    uint64_t kind{0};       // bulk_wire::WR_READ or WR_WRITE
    uint8_t imm_mode{IMM_NONE};
    uint16_t op_index{0};
    uint16_t op_gen{0};
    uint16_t slot{0};       // for the immediate data of WRITE_IMMs
    uint16_t slot_gen{0};
    // When non-zero, a frame of this size is allocated from the arena when
    // the work is admitted and becomes local_base (PULL landing frames).
    uint32_t alloc_size{0};
    char* local_base{nullptr};
    std::vector<BulkPiece> pieces;
    size_t next{0};
};

class BulkScheduler {
public:
    explicit BulkScheduler(const int32_t* window_kb_flag)
        : _window_kb_flag(window_kb_flag) {}

    // Takes ownership of @w and posts what the window allows.
    void Submit(BulkWork* w);
    // @bytes of previously posted chunks completed.
    void OnChunksDone(int64_t bytes);
    // Drops queued works of @ep and returns @inflight bytes it held.
    // Called when the endpoint releases its URMA resources.
    void RemoveEndpoint(UrmaEndpoint* ep, int64_t inflight);
    // Posts queued chunks while the window allows.
    void Pump();

    int64_t inflight() const {
        return _inflight_view.load(butil::memory_order_relaxed);
    }
    size_t queued() const {
        return _queued_view.load(butil::memory_order_relaxed);
    }

private:
    static void RetryTimer(void* arg);
    int64_t window() const;

    const int32_t* _window_kb_flag;
    butil::Mutex _mutex;
    std::deque<BulkWork*> _queue;
    int64_t _inflight{0};
    bool _timer_armed{false};
    butil::atomic<int64_t> _inflight_view{0};
    butil::atomic<size_t> _queued_view{0};

    DISALLOW_COPY_AND_ASSIGN(BulkScheduler);
};

// READ chunks (inbound data) and WRITE chunks (outbound data).
BulkScheduler& BulkReadScheduler();
BulkScheduler& BulkWriteScheduler();

// Chunk size in bytes after validation.
uint32_t BulkChunkSize();
// Smallest message that takes the bulk path, after validation.
size_t BulkThreshold();

}  // namespace urma
}  // namespace brpc

#endif  // BRPC_WITH_URMA
#endif  // BRPC_URMA_BULK_H
