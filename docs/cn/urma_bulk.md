# URMA 单边大包传输

Bulk 是 UrmaTransport 的可选数据路径，默认关闭。它在同一条 URMA 连接中保留小消息的 SEND/RECV 路径，允许接收端用 READ 拉取较大的消息。应用仍使用原有的 RPC 接口。

## 启用和确认

在客户端和服务端启动前配置 `SOCKET_MODE_URMA`，并向两端传入以下示例参数。两端需要支持 URMA，且有足够的内存供注册。

```text
--urma_bulk_enable=true
--urma_bulk_arena_mb=256
--urma_bulk_threshold=32768
--urma_bulk_max_msg_mb=64
```

1. 确认连接使用 URMA，查看握手日志中的 `URMA bulk path on` 或连接调试信息中的 `bulk=1`。
2. 在空闲实例上记录 `urma_bulk_tx_pull_count` 和 `urma_bulk_tx_bytes`。连续发送内容可校验的 1 MiB 请求，确认响应数据一致且发送端计数增加。
3. 比较接收端的 `urma_bulk_rx_bytes`，观察 `urma_bulk_arena_used_bytes` 和 `urma_bulk_arena_stall_count`。这些是进程级指标，多连接测试时应区分背景流量。

RPC 成功本身无法确认走了单边路径。使用真实硬件时，还要确认构建链接了 liburma 并选择了预期设备。mock 只用于检查协议和软件状态转换。

## 协商与传输

V2 在 Hello 尾部携带扩展。V3 使用 UrmaHello 的可选字段 12 到 15，传递版本、标志、在途消息数及最大消息大小。对端没有声明能力时，连接使用原有 URMA 字节流。URMA 握手失败时仍遵循原有 TCP 回退规则。

协商成功后，STREAM 和控制帧使用 8 字节帧头。接收块至少需要 2200 字节才能容纳最大描述符。每个描述符最多包含 8 段以及 2048 字节内联数据。发送端可以引用注册内存，也可以将未注册或过度分散的数据复制到注册的聚合缓冲区。因此，开启 Bulk 不保证所有消息都能零拷贝。

- **PULL**。发送端保留数据引用并发送描述符。接收端核对地址范围，分块 READ 到本地缓冲区。消息按字节流顺序交付后，接收端发送 RELEASE，发送端随后释放引用。
- **PUSH**。接收端通过 GRANT 授予槽位，发送端通过 WRITE 填充槽位，再以 PUSH_DONE 或 WRITE_IMM 通知完成。槽位由索引和代次标识。接收端交付数据后，只有在应用释放相应 IOBuf 后才能再次授权该槽位。
- **按序交付**。先到达的描述符若尚未完成，后续 STREAM 和已完成的大包都需排队。IOBuf 接管内存失败时连接报错，未交付缓冲区由连接清理。

## 大 protobuf 连续序列化

使用 `SOCKET_MODE_URMA` 和 `baidu_std` 时，未压缩 protobuf 的序列化长度达到 `urma_bulk_threshold` 和 32 KiB，且未超过本地 Bulk 消息上限，才尝试直接写入一块注册内存。客户端在选连接前按 Channel 配置判断，因此握手回退到 TCP 时仍可能持有这块内存。服务端仅在连接已协商 Bulk 时尝试。普通 TCP Channel、JSON 和压缩消息沿用原有序列化方式。

连续序列化、普通段聚合和段数超限后的整包聚合都在 Arena 锁内检查，确保本次分配后仍有一块连续空间能容纳本地最大 Bulk 消息及对齐填充。连续序列化空间不足时回退到普通 IOBuf，聚合空间不足时本次发送尝试改走 STREAM。可观察 `urma_bulk_stream_fallback_count`。这项检查只约束上述三种分配。接收帧、控制区、槽位和 STREAM 中转缓冲区仍可能消耗剩余空间。

客户端 Controller 持有序列化请求体，供重试和备份请求复用。即使对端已发回 RELEASE，RPC 完成后保留 Controller 也会延长注册内存的占用时间。Reset 或析构会释放 Controller 的引用，最后一个引用释放后内存才归还 Arena。

可在无其他流量时对比 `urma_bulk_gather_bytes` 和单边传输计数。使用大 protobuf 与小头部进行回显时，应看到单边传输计数增加且主体无需聚合拷贝。非连续附件或段数超限仍可能产生拷贝。

## 资源和边界

| 参数 | 默认值 | 作用 |
|---|---:|---|
| `urma_bulk_enable` | false | 启用能力协商和 Arena 初始化 |
| `urma_bulk_arena_mb` | 1024 | 进程级注册内存增量，单位 MiB，0 关闭 Bulk |
| `urma_bulk_threshold` | 32768 | 尝试使用单边路径的最小字节数 |
| `urma_bulk_max_msg_mb` | 64 | 本端接收上限，实际还受 Arena 容量一半等条件限制 |
| `urma_bulk_chunk_kb` | 512 | 每次 READ 或 WRITE 的分块大小，单位 KiB |
| `urma_bulk_read_window_kb` | 4096 | 进程级 READ 在途窗口，单位 KiB |
| `urma_bulk_write_window_kb` | 1024 | 进程级 WRITE 在途窗口，单位 KiB |
| `urma_bulk_sq_size` | 128 | 每连接为单边操作和控制消息预留的额外发送队列深度 |

普通 IOBuf 池和 Arena 共用一个注册段。容量规划要考虑并发消息、在途分块以及应用持有的接收缓冲区。仅在相互信任的节点间使用。

### PUSH 协商与验证范围

仅同步 mock 声明 PUSH 能力。真实设备的收发能力均为 0，即使配置了非零槽位也不会授予 PUSH 槽位或提交单边 WRITE。Bulk 协商成功时仍可使用 PULL。协议检查无法撤销硬件访问权限，也无法证明断连后在途 DMA 已终止。

握手 V2 的 24 字节 Bulk 扩展和 V3 的 protobuf 字段 13 都使用 `bulk_flags`。Bulk 协议版本仍为 4。每种通知方式各有一个发送位和一个接收位。

| 通知方式 | 发送位 | 接收位 |
|---|---|---|
| WRITE 后发送 PUSH_DONE | 0x01 | 0x02 |
| 每片 WRITE_IMM | 0x04 | 0x08 |
| 仅末片 WRITE_IMM | 0x10 | 0x20 |

每条连接在资源就绪后固定本端声明。请求和响应分别匹配发送端的发送位和接收端的接收位。只匹配已知位，要求双方 Bulk 版本至少为 4。优先选择末片通知，其次为逐片通知，最后为 PUSH_DONE。没有共同方式或没有合适槽位时使用 PULL。未协商 Bulk 时保持原有 STREAM 或 TCP 回退行为。

- 客户端 `urma_bulk_push_slots` 控制响应方向的接收槽位，服务端 `urma_bulk_server_push_slots` 控制请求方向的接收槽位。两者默认均为 0。设置正数后按需授权，首次传输通常仍走 PULL。
- mock 发送端默认支持 PUSH_DONE。`urma_bulk_push_imm` 增加逐片通知，`urma_bulk_push_last_imm` 增加末片通知。两者默认关闭。允许授权时 mock 接收端支持全部三种方式。末片通知依赖硬件强顺序，mock 不能验证该保证。
- 对端未声明能力或 Bulk 版本低于 4 时，收到的旧版 GRANT 不参与发送。旧版 v4 发出匹配的 REVOKE 后才回复 RETURN。v1 至 v3 没有该回收协议，对端可能保留槽位直到断连。
- 控制帧中还有 GRANT 未装入时，REVOKE 留待后续帧。若先收到 REVOKE，每个槽位最多暂存一个待匹配的代次。首次授权前仅按槽位和代次匹配，已知代次后只接受紧邻的下一代提前撤销。匹配的 GRANT 不进入发送队列，直接排入 RETURN。断连时清除记录。
- 旧版 v4 可能按 `urma_bulk_push_keep_slots` 保留空闲槽位。若设置 `urma_bulk_push_idle_ms=0`，授权可能保留至断连。混合部署时建议在旧端将两个方向的槽位数都设为 0。
- 逐片 WRITE_IMM 的立即数包含槽位、代次和长度，不包含分片序号。接收端可以拒绝错误代次、零长度和累计超限，但无法识别累计未超限的等长重复通知。该模式要求每个成功分片恰好产生一次完成，真实设备仍需单独验证。
- mock 的 `urma_mock_write_count` 和 `urma_mock_write_imm_count` 分别统计 WRITE 和 WRITE_IMM 提交次数。`urma_mock_client_write_count` 与 `urma_mock_server_write_count` 按发起端统计这两类操作的合计次数，分别对应请求和响应方向。上述计数为进程级指标，验证禁用路径时需排除其他流量。
