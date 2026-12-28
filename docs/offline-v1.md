# 离线检测 WebSocket v1

服务入口为 `/v1/offline`，和 `/v1/stream` 共用端口与来源限制。使用后端客户端连接，不发送 Origin。每个连接只执行一个任务。每次发送一个数据块并等待其确认后再发送下一块，取消可以提前发送。板卡不保存离线数据集、配置及结果。客户端负责持久化并排除未完成轮次。

## 控制帧

文本帧使用 UTF-8 JSON。首帧必填 `protocol=1`、`stream_id` 和 `type`。每个方向所有后续帧都带同一 stream_id。除 capabilities 外，首帧附带 `algorithm_id="smed"` 和 `system_version="1"`。通道、任务、配置版本标识最长 128 个可打印字符。示例如下。

```json
{"type":"initialize","protocol":1,"stream_id":"cal-1","algorithm_id":"smed","system_version":"1","config_version":"V1","sample_limit":10000,"channels":[{"channel_id":"channel_41","data_type":"float32","semantic_type":"unknown","sample_count":10000}]}
```

| 首帧 type | 参数 | 服务端响应 |
|---|---|---|
| capabilities | 无额外参数 | capabilities，包含限制和编码 |
| get_configuration | channels（不传采样值） | configuration，默认配置、参数路径与摘要 |
| initialize | channels，可选 config_version 和 sample_limit | ready → 每个 calibration_data 块确认 progress → finish 后返回 configuration |
| validate_config | configuration | validated 和 config_sha256 |
| start | channels 和 configuration | ready 和 config_sha256 → 每个 data 块零到多条 events 后一条二进制 result → finish 后 completed |

- channels 列表长度 1 至 25，保留原始 channel_id。每个通道声明 data_type、semantic_type 和本次精确行数 sample_count（含缺失行，必须大于零）。支持 float32、float64、int32、int64、uint32、uint64，当前 SMED 支持 continuous、discrete、unknown。检测允许只选配置中的部分通道。
- 初始化每通道最多传 100000 行。sample_limit 默认 10000，控制取用的有效点上限。只发送校准范围原始值，不发送标注。配置结果带 status、reports 和 configuration。只有 ready 代表全部成功，partial 应核对各通道报告，failed 的配置为空。检测从独立冷窗口开始，时间必须晚于对应校准末点。
- configuration 由 format（json）、version、content（Monitor 部署 JSON 原文，UTF-8 至多 256 KiB）、sha256（对原文逐字节计算）组成。以外层 version 作为本次执行版本，摘要校验基于原文。应保留旧版配置的 calibration 范围。配置只在本次任务生效。
- 最后一块确认后发送 `{"type":"finish","stream_id":"cal-1"}`。服务校验所有声明的行数。completed 含 init_ms、compute_ms（毫秒）、input_complete、config_version、config_sha256、channels 各通道 samples/missing/scored/alarms 和末尾 events。只有收到 completed 且 input_complete 为 true 才提交检测结果。

## 数据块 ns-le-v1

一条二进制消息为 4 字节小端 uint32 头长、UTF-8 JSON 头（最多 4096 字节）和连续记录。无填充，不使用墙钟等待。每块单通道，允许不同通道交错。

```json
{"type":"calibration_data","stream_id":"cal-1","channel_id":"channel_41","batch_id":0,"count":8192}
```

- 每通道 batch_id 从 0 连续递增，count 为 1 至 8192。输入记录为 int64 UTC 纳秒、uint8 有效位（0 缺失，1 有效）、声明的原始数值。缺失也要保留数值位置，填零。Python struct 对应 `<qBf`、`<qBd`、`<qBi`、`<qBq`、`<qBI`、`<qBQ`。通道内时间必须严格递增。
- progress 和 result 头回显 channel_id、batch_id、count 及 received（该通道累计行数）。result 的 event_count 对应本块已发送的事件数。每条 events 的 items 最多 128 条。事件 start_ns/end_ns 为十进制字符串，未关闭时 end_ns 为空。
- 结果每行 17 字节，struct `<qdB`，依次为原始纳秒、float64 评分、标志。最低位 1 表示 ready，第二位 1 表示 alarm_active，第三位 1 表示缺失。未 ready 时分数和告警判定均无效，不能当作正常或解除。跨块持续保留窗口，缺失仅重置受影响通道。
- 编解码见 `src/detector_agent/offline/protocol.py`。示例客户端见 `scripts/smoke_offline.py`。

## 中断与资源

一个低优先级进程一次运行一个离线任务。Linux 子进程虚拟地址空间上限 384 MiB。在线检测优先，忙时新离线任务返回 error（code 为 busy）。在线检测开始时在途离线任务收到 cancelled（online_priority）。读取在线配置不抢占。主动取消发送 type 为 cancel 且带 stream_id 的文本帧。中断、超时、断线或 error 时丢弃不完整结果，重试须新建连接重新开始。首帧等待 10 秒，块间空闲 60 秒，单次计算等待 120 秒。

## 设备默认配置与复验

新建检测先用 get_configuration 获取默认值，再用 validate_config 确认参数、通道与历史需求。默认值不利用标注。预热样本须早于目标时段，按时间顺序分批传入，目标时段由平台单独评估。initialize 保留给旧版校准客户端。支持此功能的同级 Monitor 需实现 offline_api.default_configuration 和 describe_configuration。
