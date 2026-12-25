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

#ifndef BRPC_URMA_ENDPOINT_H
#define BRPC_URMA_ENDPOINT_H

#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <ostream>
#include <string>
#include <vector>

#include "butil/atomicops.h"
#include "butil/containers/mpsc_queue.h"
#include "butil/iobuf.h"
#include "butil/macros.h"
#include "butil/synchronization/lock.h"
#include "bthread/types.h"

#include "brpc/socket.h"

#if BRPC_WITH_URMA

#include "urma_api.h"
#include "urma_types.h"
#include "brpc/urma/urma_bulk.h"
#include "brpc/urma/urma_handshake.h"
#include "brpc/urma/urma_handshake.pb.h"

namespace brpc {

class UrmaTransport;

namespace urma {

class UrmaHandshake;
struct ParsedHello;

DECLARE_bool(urma_use_polling);
DECLARE_int32(urma_poller_num);
DECLARE_bool(urma_disable_bthread);

// Per-connection application-level connect object. Returned by
// UrmaTransport::Connect(); its StartConnect spawns the client-side handshake
// bthread that drives the URMA negotiation over the already-connected TCP fd.
class UrmaConnect : public AppConnect {
    friend class UrmaEndpoint;
public:
    void StartConnect(const Socket* socket,
                      void (*done)(int err, void* data), void* data) override;
    void StopConnect(Socket*) override;

    struct RunGuard {
        explicit RunGuard(UrmaConnect* rc) : this_rc(rc) {}
        ~RunGuard() { if (this_rc) this_rc->Run(); }
        UrmaConnect* this_rc;
    };

private:
    void Run();
    void (*_done)(int, void*){nullptr};
    void* _data{nullptr};
    int _error{0};
};

// POD holder for the URMA kernel objects backing one connection:
//   - the send jetty (JFS), shared-JFR jetty, JFR, JFC, and (event mode) JFCE
//   - the imported peer jetty and peer segment
// Mirrors the role of rdma::RdmaResource, but the URMA object graph is a
// little different (no separate QP/CQ split).
struct UrmaResource {
    UrmaResource* next{nullptr};  // singly-linked list for the prepared pool

    urma_jfc_t* jfc{nullptr};
    urma_jfce_t* jfce{nullptr};   // event mode only; null in polling mode
    urma_jfr_t* jfr{nullptr};
    urma_jetty_t* jetty{nullptr};
    // Imported peer objects (created per-connection, not pooled).
    urma_target_jetty_t* remote_jetty{nullptr};
    urma_target_seg_t* remote_seg{nullptr};

    UrmaResource() = default;
    ~UrmaResource();
    DISALLOW_COPY_AND_ASSIGN(UrmaResource);
};

// One per Socket. Carries the handshake state machine, the send/recv
// windows, and the registered buffer bookkeeping. Cache-line padded to avoid
// false sharing between connections.
class BAIDU_CACHELINE_ALIGNMENT UrmaEndpoint : public SocketUser {
    friend class UrmaConnect;
    friend class UrmaPushTestPeer;
    friend class Socket;
    friend class UrmaTransport;
    friend class UrmaHandshakeClientV2;
    friend class UrmaHandshakeServerV2;
    friend class UrmaHandshakeClientV3;
    friend class UrmaHandshakeServerV3;
    friend int DrainBytes(UrmaEndpoint*, size_t);
    friend int ReadBodyAndNegotiate(UrmaEndpoint*, ParsedHello*, bool*);

public:
    explicit UrmaEndpoint(Socket* s);
    ~UrmaEndpoint() override;

    // ---- Global initialization / release ----
    // Pre-allocate the prepared Jetty pool. Called once at GlobalUrmaInitializeOrDie.
    static int GlobalInitialize();
    static void GlobalRelease();

    // ---- Per-connection lifecycle ----
    // Reset the endpoint back to UNINIT for reuse.
    void Reset();

    // ---- Data path (called by UrmaTransport) ----
    // Cut data from the IOBuf list and post it via URMA SEND.
    // Returns bytes sent, or -1 (errno set; EAGAIN when windows are full).
    ssize_t CutFromIOBufList(butil::IOBuf** data, size_t ndata);

    // Whether the endpoint can post more sends (both windows non-empty).
    bool IsWritable() const;

    // For debug: dump endpoint state to @os.
    void DebugInfo(std::ostream& os,
                   butil::StringPiece connector = "\n") const;

    // Edge-triggered callback installed on the TCP socket when the transport
    // is URMA. Dispatches on _state (see the .cpp for the full state machine):
    //   UNINIT (server)  -> start the server handshake bthread
    //   < ESTABLISHED    -> wake the handshake bthread parked in ReadFromFd
    //   FALLBACK_TCP     -> hand off to InputMessenger::OnNewMessages
    //   ESTABLISHED      -> drain stray TCP bytes
    static void OnNewDataFromTcp(Socket* m);

    // CQ completion poller: the edge-triggered callback for the CQ socket
    // (whose user is this endpoint). Drains urma_poll_jfc and feeds the
    // completions into HandleCompletion, then calls InputMessenger. Event mode
    // also drains the aggregated JFCE until urma_wait_jfc reports no event,
    // then calls Socket::MoreReadEvents so later JFCE edges can start the
    // callback again.
    static void PollCq(Socket* m);

    // Initialize the per-tag polling infrastructure (polling mode).
    static int PollingModeInitialize(bthread_tag_t tag,
                                     std::function<void()> callback,
                                     std::function<void()> init_fn,
                                     std::function<void()> release_fn);
    static void PollingModeRelease(bthread_tag_t tag);

    // ---- Handshake IO helpers (also used by urma_handshake.cpp) ----
    // Read at most @len bytes from the TCP fd into @data; waits on _read_butex
    // on EAGAIN. Returns 0 on success, -1 on IO error (errno set).
    int ReadFromFd(void* data, size_t len);
    // Push @len bytes back into the TCP input buffer so the TCP input messenger
    // can re-parse them (used on fallback when the magic is not "URMA").
    void PushBackToReadBuf(const void* data, size_t len);
    // Write at most @len bytes from @data to the TCP fd; waits on
    // _epollout_butex on EAGAIN. Returns 0 on success, -1 on IO error.
    int WriteToFd(void* data, size_t len);
    // Write an IOBuf to the TCP fd (used by v3 protobuf handshake).
    int WriteToFd(butil::IOBuf& data);

    // ---- Hello builders/parsers (used by urma_handshake.cpp) ----
    // Fill the v2 binary HelloMessage with this endpoint's local params.
    void FillLocalHelloV2(v2_wire::HelloMessage* out) const;
    // Fill the v3 protobuf UrmaHello with this endpoint's local params.
    void FillLocalHelloV3(UrmaHello* out) const;
    // Write "URM3" + 4B big-endian pb_size + protobuf bytes.
    int WriteHelloV3(const UrmaHello& msg);
    // Read pb_size (4B) + protobuf bytes; parse; validate. Sets *negotiated
    // to false (returns 0) if the message is invalid.
    int ReadAndParseHelloV3(ParsedHello* out, bool* negotiated);

    // Apply the peer's negotiated parameters (window sizes, peer jetty/seg).
    void ApplyRemoteHello(const ParsedHello& remote);

    // A null socket denotes a request serialized before connection selection.
    static bool CanSerializeBulk(const Socket* socket);
    static void* TryAllocateBulkBody(butil::IOBuf* out, size_t size);

    // ---- One-sided bulk path (see urma_bulk.h) ----
    // Post up to @budget bytes of @w's chunks on this connection. Called by
    // BulkScheduler with its lock held. Returns the bytes posted. On a post
    // failure *error is set; the caller fails the socket after unlocking.
    int64_t PostBulkWork(BulkWork* w, int64_t budget, int* error);
    // A landing frame was allocated for the PULL work @w.
    void OnBulkFrameAllocated(BulkWork* w);
    // IOBuf deleter of a delivered push slot: re-grant it to the peer if the
    // connection that owns it is still alive, otherwise free it. @cap is
    // what the slot charged to the push budget.
    static void OnPushSlotReleased(SocketId sid, uint64_t epoch,
                                   uint16_t slot, uint16_t gen, uint32_t cap,
                                   void* frame);

private:
    enum State {
        UNINIT = 0x0,
        C_ALLOC_RES   = 0x1,  // client: allocate Jetty/JFC/JFR
        C_HELLO_SEND  = 0x2,
        C_HELLO_WAIT  = 0x3,
        C_IMPORT_PEER = 0x4,  // urma_import_seg then urma_import_jetty
        C_ACK_SEND    = 0x5,
        S_HELLO_WAIT  = 0x11,
        S_ALLOC_RES   = 0x12,
        S_IMPORT_PEER = 0x13,
        S_HELLO_SEND  = 0x14,
        S_ACK_WAIT    = 0x15,
        ESTABLISHED   = 0x100,
        FALLBACK_TCP  = 0x200,
        FAILED        = 0x300
    };

    // Process handshake at the client / server (run in a background bthread).
    static void* ProcessHandshakeAtClient(void* arg);
    static void* ProcessHandshakeAtServer(void* arg);

    // Allocate / deallocate the per-connection URMA resources (JFCE/JFC/JFR/
    // Jetty, plus the CQ socket). Returns 0 on success.
    int AllocateResources();
    void DeallocateResources();

    // Import the peer's jetty and buffer-pool segment. CRITICAL:
    // urma_import_seg is called BEFORE urma_import_jetty, otherwise the kernel
    // does not establish the transport-path routing for the remote EID and
    // the first SEND is rejected with URMA_CR_RNR_RETRY_CNT_EXC_ERR.
    // Returns 0 on success.
    int ImportPeer(const ParsedHello& peer);

    // Post @num recv WRs into the local JFR. If @zerocopy, use a fresh pool
    // buffer; otherwise reuse the fixed _rbuf slot. Returns 0 on success.
    int PostRecv(uint32_t num, bool zerocopy);

    // Post a single recv WR pointing at @block of @block_size.
    int DoPostRecv(void* block, size_t block_size);

    // Send a pure-ACK URMA_OPC_SEND_IMM WR with no payload. @imm carries the
    // number of receive WRs reposted for peer-side flow-control credit.
    int SendImm(uint32_t imm);
    // Batched credit ack: if _new_rq_wrs is above the threshold, flush it via
    // a standalone SendImm. @num is the number of new recv WRs to add.
    int SendAck(int num);

    // Handle one completion record. For SEND completions: reclaim the SQ
    // window and wake the writer. For RECV completions: cut the payload into
    // the URMA input buffer, repost the recv WR, and ack. Returns bytes received
    // (0 for send completions), or -1 on error (errno set).
    ssize_t HandleCompletion(const urma_cr_t& cr);

    // Queue received bytes for InputMessenger. CQ receive completions can
    // arrive while the server is still waiting for the final TCP handshake
    // ACK. Keep those bytes in the URMA input buffer and dispatch them only after
    // ESTABLISHED, matching the connection-ready boundary seen by user code.
    void DispatchReceivedBytes(SocketUniquePtr& s, ssize_t bytes);

    // Consume one async event from the JFCE fd (event mode only). The caller
    // drains completions before acknowledge/rearm because the bonding provider
    // uses poll_jfc to record which physical JFCs must be rearmed.
    int WaitCqEvent(SocketUniquePtr& s, urma_jfc_t** event_jfc);

    // Request completion notification (event mode only).
    int ReqNotifyCq();

    // Add/remove the CQ socket id to/from the poller (polling mode only).
    void PollerAddCqSid();
    void PollerRemoveCqSid();

    inline void TryReadOnTcp();
    void FallbackToTcp(UrmaTransport* transport, bool process_tcp);
    void FailHandshake(UrmaTransport* transport, int error,
                       const char* reason);

    // Construct a ParsedHello from local state (used by SendLocalHello).
    void MakeLocalParsedHello(ParsedHello* out) const;

    std::string GetStateStr() const;

    // ---- Bulk path internals ----
    // Bulk receive item kinds in _rx_queue.
    enum RxKind : uint8_t { RX_STREAM = 0, RX_PULL = 1, RX_PUSH = 2 };
    // Push slot states (slots this side granted to the peer).
    enum SlotState : uint8_t {
        SLOT_FREE = 0,       // not granted, no memory
        SLOT_GRANTED = 1,    // the peer may write into it
        SLOT_LANDING = 2,    // DESC seen, waiting for the data
        SLOT_DELIVERED = 3,  // handed to the application as an IOBuf
    };

    // A bulk message this side sends.
    struct TxOp {
        bool in_use{false};
        uint16_t gen{0};
        uint8_t mode{0};
        uint16_t slot{0};
        uint16_t slot_gen{0};
        uint32_t remote_bytes{0};  // bytes moved by READ/WRITE (not inline)
        uint32_t done_bytes{0};    // PUSH: WRITE bytes completed
        int64_t submit_us{0};      // PUSH: when the WRITEs were submitted
        butil::IOBuf data;         // keeps zero-copy sources alive
        std::vector<void*> frames; // gather frames from the arena
    };
    // A PULL message this side receives.
    struct RxOp {
        bool in_use{false};
        uint16_t gen{0};
        uint32_t msg_id{0};
        uint32_t total_len{0};
        uint32_t remote_bytes{0};
        uint32_t done_bytes{0};
        uint32_t pad{0};           // message starts at frame + pad
        int64_t desc_us{0};        // DESC processed
        butil::atomic<int64_t> admit_us{0};  // frame allocated, READs posted
        butil::atomic<char*> frame{nullptr};
        std::string inline_bytes;
        // (offset from the frame, length) of inline segments, in order.
        std::vector<std::pair<uint32_t, uint32_t> > inline_segs;
    };
    // A landing slot this side granted to the peer. A slot holds memory
    // (charged to the push budget) in every state but SLOT_FREE; its index
    // is reused for later grants with a newer generation.
    struct PushSlot {
        char* frame{nullptr};
        uint32_t cap{0};
        uint16_t gen{0};
        uint8_t state{SLOT_FREE};
        uint8_t mode{0};
        // A REVOKE was sent: free the memory on RETURN or once the message
        // the peer pushed anyway is released, instead of granting it again.
        bool revoking{false};
        int64_t granted_us{0};     // monotonic time of the current grant
        bool desc_seen{false};
        bool done_seen{false};
        bool imm_seen{false};      // a WRITE_IMM of this generation arrived
        uint32_t pad{0};           // message starts at frame + pad
        uint32_t total_len{0};
        uint32_t expect_bytes{0};
        uint32_t recv_bytes{0};
        int64_t desc_us{0};
    };
    struct RxItem {
        uint8_t kind{RX_STREAM};
        uint16_t index{0};
        butil::IOBuf data;  // RX_STREAM bytes
    };

    // Set up bulk state once both hellos agree on the bulk path.
    void InitBulk(const ParsedHello& remote);
    // Stop scheduling chunks of this connection (before deleting the jetty).
    void StopBulkScheduling();
    // Free bulk memory (after deleting the jetty).
    void ReleaseBulkMemory();

    bool QualifiesForBulk(size_t len) const;
    // Send @data as one bulk message. Returns the bytes consumed, -1 with
    // errno (EAGAIN when bulk resources are busy), or 0 to send @data
    // through the stream path instead.
    ssize_t SendBulk(butil::IOBuf* data);
    // Fill @d's segments from @data. Small or unregistered pieces are put
    // inline or gathered into arena frames. Returns false if the arena has
    // no room for a gather frame.
    bool BuildBulkSegments(const butil::IOBuf& data, bulk_wire::Desc* d,
                           char* inline_buf, std::vector<void*>* frames,
                           bool* uses_source);
    bool ReserveBulkSend(size_t len, uint16_t* op_index, uint16_t* ctrl_buf,
                         bool* push, bulk_wire::GrantRec* peer_slot);
    void UnreserveBulkSend(uint16_t op_index, uint16_t ctrl_buf, bool push,
                           const bulk_wire::GrantRec& peer_slot);

    // Receive side.
    ssize_t HandleRecvFramed(const urma_cr_t& cr, bool zerocopy);
    int AppendStreamBytes(butil::IOBuf* src_block, const char* copy_src,
                           size_t len, ssize_t* delivered);
    int HandleCtrlFrame(const char* data, size_t len);
    int OnDesc(const bulk_wire::Desc& d);
    void OnReleases(const std::vector<uint32_t>& ids);
    int OnGrants(const std::vector<bulk_wire::GrantRec>& grants);
    int OnPushDones(const std::vector<bulk_wire::SlotRef>& refs);
    int OnPushImm(uint64_t imm);
    int OnReadChunkDone(uint64_t ctx);
    int OnWriteChunkDone(uint64_t ctx);
    void OnCtrlSendDone(uint64_t ctx);
    // Deliver ready items at the head of _rx_queue. Returns bytes appended to
    // the URMA input buffer.
    ssize_t FlushRxQueue();
    // Work after a batch of completions (deliveries, scheduler progress,
    // pending control records, writer wakeup). Returns delivered bytes.
    ssize_t AfterCompletionBatch();
    // Give the bytes of chunks completed in this batch back to the global
    // READ/WRITE windows. Must run on every exit after a batch, including
    // errors, or the windows shrink for good.
    void ReportChunksDone();
    bool RegrantSlot(uint64_t epoch, uint16_t slot, uint16_t gen, void* frame);

    // ---- Push slot memory (see "Push slot memory" in urma_bulk.h) ----
    // Why a new grant of @cap bytes is not allowed.
    enum GrowVerdict { GROW_OK = 0, GROW_SLOT_LIMIT = 1, GROW_NO_MEMORY = 2 };
    GrowVerdict PushGrowVerdictLocked(uint32_t cap) const;
    // Bytes of push slots this connection holds.
    uint64_t PushBytesLocked() const;
    // Whether a slot coming back from the application should be freed.
    bool ShouldShrinkLocked(const PushSlot& slot) const;
    // Allocate and charge a slot of @cap bytes and describe it in *g.
    bool AddGrantLocked(uint32_t cap, int64_t now_us, bulk_wire::GrantRec* g);
    // Free the slot's memory now. Only for slots the peer will not write.
    void FreeSlotLocked(PushSlot* slot);
    // The peer sent a PULL DESC of @total_len bytes: grant a slot for the
    // next such message if memory allows.
    void MaybeGrantForPull(uint32_t total_len);
    // Revoke grants the peer left unused for too long.
    void TrimIdleGrants(int64_t now_us);
    static void* RunGrantSweeper(void*);
    void OnRevokes(const std::vector<bulk_wire::SlotRef>& refs);
    void OnReturns(const std::vector<bulk_wire::SlotRef>& refs);
    // Put a peer slot reserved for a send back, or return it to the peer if
    // it was revoked meanwhile.
    void PutBackPeerSlotLocked(const bulk_wire::GrantRec& g);
    bool HasPendingCtrlLocked() const;

    // Pack pending control records into CTRL SENDs while resources allow.
    void FlushCtrl();
    bool AcquireCtrlSlotLocked(uint16_t* buf);
    void ReleaseCtrlSlotLocked(uint16_t buf);
    size_t PackPendingCtrlLocked(char* out, size_t avail);
    int PostCtrlSend(uint16_t buf, size_t payload_len);
    char* CtrlBuf(uint16_t i) const {
        return _ctrl_region + static_cast<size_t>(i) * bulk_wire::CTRL_BUF_SIZE;
    }
    char* StreamHeader(uint16_t slot) const {
        return _stream_headers + static_cast<size_t>(slot) *
                                     bulk_wire::FRAME_HEADER_LEN;
    }
    char* StreamStage(uint16_t slot) const {
        return _stream_stage + static_cast<size_t>(slot) * _stream_stage_size;
    }
    void MaybeWakeWriter();
    static bool TryAcquire(butil::atomic<uint16_t>* window, uint16_t n);

    // Not owned.
    Socket* _socket;

    // Handshake state.
    butil::atomic<State> _state{UNINIT};
    int _handshake_version{0};  // 0 = unnegotiated; 2 = v2; 3 = v3
    butil::atomic<int64_t> _pending_received_bytes{0};
    butil::Mutex _dispatch_mutex;

    // The URMA resources (jetty / jfc / jfr / jfce / imported peer objects).
    UrmaResource* _resource{nullptr};

    // The SocketId wrapping the JFCE fd (event mode) or a synthetic carrier
    // (polling mode). PollCq is the edge-triggered callback on this socket.
    SocketId _cq_sid{INVALID_SOCKET_ID};

    // ---- Send / recv window bookkeeping ----
    uint16_t _sq_size{0};   // local JFS depth
    uint16_t _rq_size{0};   // local JFR depth

    // The input stream carried by the URMA jetty.
    InputMessengerProcessor _input_processor;

    // Per-WR send buffers (own the IOBuf until the SEND completes).
    std::vector<butil::IOBuf> _sbuf;
    // Per-WR recv buffers (zero-copy targets).
    std::vector<butil::IOBuf> _rbuf;
    std::vector<void*> _rbuf_data;
    // Peer's advertised recv buffer size (caps each WR's payload).
    uint32_t _remote_recv_block_size{0};

    // Flow-control windows (atomic; producer decrements, completion handler
    // increments).
    uint16_t _local_window_capacity{0};
    uint16_t _remote_window_capacity{0};
    butil::atomic<uint16_t> _remote_rq_window_size{0};  // WRs we can send
    butil::atomic<uint16_t> _sq_window_size{0};          // WRs we can post
    butil::atomic<uint16_t> _new_rq_wrs{0};              // new recv WRs (to ack)
    uint16_t _sq_imm_window_size{0};                     // budget for pure-ack WRs

    // SQ producer / consumer indices.
    uint16_t _sq_current{0};
    uint16_t _sq_sent{0};
    // RQ consumer index.
    uint16_t _rq_received{0};

    // Butex for waking the handshake bthread parked in ReadFromFd.
    butil::atomic<int>* _read_butex{nullptr};

    // ---- Bulk path state ----
    // Send-queue depth reserved for bulk WRs (0 if bulk is off locally).
    uint16_t _bulk_sq_capacity{0};
    // True once both peers agreed on the bulk path. Every payload SEND then
    // starts with a frame header.
    butil::atomic<bool> _framed{false};
    bool _bulk_inited{false};
    uint64_t _bulk_epoch{0};          // distinguishes connection lifetimes
    // Snapshotted before either handshake role processes a hello.
    uint32_t _local_bulk_flags{0};
    uint32_t _local_push_slots{0};
    bulk_wire::Mode _push_tx{bulk_wire::MODE_PULL};
    bulk_wire::Mode _push_rx{bulk_wire::MODE_PULL};
    bool _legacy_push_peer{false};
    uint32_t _peer_bulk_version{0};
    uint64_t _peer_bulk_max_msg{0};
    uint32_t _peer_max_inflight{0};
    uint64_t _peer_seg_va{0};
    uint64_t _peer_seg_len{0};
    uint32_t _ctrl_buf_size{0};
    butil::atomic<uint16_t> _bulk_sq_window{0};
    butil::atomic<int64_t> _bulk_read_inflight{0};
    butil::atomic<int64_t> _bulk_write_inflight{0};
    // Writer is waiting for bulk resources; cleared (and the writer woken)
    // when completions return some.
    butil::atomic<bool> _tx_blocked{false};
    // Poller-local progress accumulated during one completion batch.
    int64_t _pending_read_done{0};
    int64_t _pending_write_done{0};
    bool _bulk_sq_returned{false};
    bool _credit_returned{false};

    // Control buffers and stream frame headers, in one arena frame.
    char* _ctrl_region{nullptr};
    char* _stream_headers{nullptr};
    // With max_sge < 2 the frame header cannot be its own SGE: stream SENDs
    // copy header and payload into a per-slot staging buffer instead.
    char* _stream_stage{nullptr};
    uint32_t _stream_stage_size{0};
    // Protects control buffers, pending control records and _peer_slots.
    butil::Mutex _ctrl_mutex;
    // Some control record waits in the pending lists (lock-free hint).
    butil::atomic<bool> _ctrl_pending{false};
    std::vector<uint16_t> _free_ctrl_bufs;
    std::vector<uint32_t> _pending_releases;
    std::vector<bulk_wire::GrantRec> _pending_grants;
    std::vector<bulk_wire::SlotRef> _pending_push_dones;
    std::vector<bulk_wire::SlotRef> _pending_revokes;
    std::vector<bulk_wire::SlotRef> _pending_returns;
    // Slots the peer granted to this side.
    std::vector<bulk_wire::GrantRec> _peer_slots;
    std::vector<uint32_t> _peer_grant_gen;
    // Legacy grants can only be returned after REVOKE. Never queue for WRITE.
    std::vector<bulk_wire::SlotRef> _legacy_grants;
    // Under _ctrl_mutex, one nonzero future generation per bounded slot.
    std::vector<uint16_t> _early_revokes;
    // Peer slots revoked while a send held them. If that send gives its slot
    // back unused, it is returned to the peer instead.
    std::vector<bulk_wire::SlotRef> _revoked_in_use;

    // Protects the send-side op table.
    butil::Mutex _tx_mutex;
    std::unique_ptr<TxOp[]> _tx_ops;
    std::vector<uint16_t> _free_tx_ops;
    uint32_t _tx_pull_inflight{0};

    // Receive-side PULL ops; touched by the completion poller (and the frame
    // pointer by the read scheduler).
    std::unique_ptr<RxOp[]> _rx_ops;
    std::vector<uint16_t> _free_rx_ops;

    // Protects _slots and the push fields below, which the poller, slot
    // deleters and the grant sweeper update.
    butil::Mutex _slot_mutex;
    std::vector<PushSlot> _slots;
    uint32_t _push_max_slots{0};   // 0: this side grants no slots
    uint32_t _push_max_cap{0};
    bool _push_revocable{false};   // the peer understands REVOKE
    // Registered with the grant sweeper under this id.
    SocketId _push_sid{INVALID_SOCKET_ID};

    // In-order delivery queue. Bytes reach the URMA input buffer in the order
    // the peer sent them, whether they came as stream frames or as bulk
    // messages that land later. Touched by the completion poller only.
    std::deque<RxItem> _rx_queue;


    // Reserved WR slots for pure-ack IMM WRs.
    static constexpr uint16_t RESERVED_WR_NUM = 3;
    // Number of control send buffers per connection.
    static constexpr uint16_t CTRL_BUF_NUM = 32;

    // Cq socket id operation (polling mode registration queue).
    struct CqSidOp {
        enum OpType { ADD, REMOVE } type;
        SocketId sid;
    };
    struct BAIDU_CACHELINE_ALIGNMENT Poller {
        bthread_t tid{INVALID_BTHREAD};
        butil::MPSCQueue<CqSidOp, butil::ObjectPoolAllocator<CqSidOp>> op_queue;
        std::function<void()> callback;
        std::function<void()> init_fn;
        std::function<void()> release_fn;
    };
    struct BAIDU_CACHELINE_ALIGNMENT PollerGroup {
        PollerGroup() : pollers(FLAGS_urma_poller_num), running(false) {}
        std::vector<Poller> pollers;
        butil::atomic<bool> running;
    };
    static std::vector<PollerGroup> _poller_groups;
    bthread_tag_t _poller_tag{0};

    DISALLOW_COPY_AND_ASSIGN(UrmaEndpoint);
};

}  // namespace urma
}  // namespace brpc

#else  // BRPC_WITH_URMA

namespace brpc {
namespace urma {
class UrmaEndpoint {};
}  // namespace urma
}  // namespace brpc

#endif  // BRPC_WITH_URMA

#endif  // BRPC_URMA_ENDPOINT_H
