# 仿真平台接入指南

## 谁部署、谁调用

检测服务维护方在板卡/服务器部署 detector-agent 和独立 monitor。平台团队只需实现 HTTP 控制、UDP 发送和 HTTP 回调接收，不需要把检测代码装进仿真平台，也不需要在平台填写算法参数。

agent 负责接收任务、UDP 校验/排序、启停检测子进程和原样回传结果。monitor 负责读取自己的配置、检测、告警和性能指标。两者不混放，本仓库不包含 monitor、真实遥测或检测部署参数。

当前算法 ID 为 smed。新设备的 device_id/channel 必须提前由 monitor 维护方配置；协议能够接收通用通道，不代表算法会自动为未知通道生成配置。

## 联调前需要交换的信息

| 信息 | 提供/配置方 |
| --- | --- |
| agent 的 HTTP 地址、访问令牌 | 检测服务维护方；地址例如 http://板卡内网IP:8100 |
| UDP 可达地址/端口规则 | 检测服务维护方；端口在任务 ready 后返回 |
| 算法 ID、准确的设备 ID、类型、通道名、单位、采样率 | 双方确认；必须与 monitor 部署一致 |
| 结果接收地址 callback_url | 平台提供，必须能从 agent 服务器访问 |
| 回调 Bearer 令牌 | 如启用，平台与 agent 的 DETECTOR_CALLBACK_TOKEN 一致 |

平台调用 agent 用 DETECTOR_AGENT_TOKEN；agent 调用平台用 DETECTOR_CALLBACK_TOKEN。这是两个不同方向的令牌。示例从环境读取，不把令牌放进任务 JSON 或 URL。

HTTP 服务默认端口为 8100；放行任务所用的 UDP 端口。HTTP 文档在 agent 的 /docs。UDP 没有令牌鉴权或加密，只应在可信内网/VPN 使用；跨不可信网络需另行提供安全通道。

## 完整调用顺序

### 1. 查询能力、创建任务

调用 GET /v1/capabilities 确认存在算法 smed，然后 POST /v1/tasks，Content-Type 为 application/json；若服务配置令牌，附加 Authorization: Bearer <令牌>。

请求模板见 [task.json](../examples/task.json)。需要实时回传时，增加或修改为：

```json
{
  "callback_url": "http://平台内网IP:8200/results",
  "callback_format": "agent_v1"
}
```

这里是需要合入完整任务的字段节选；/results 是本文开发接收器的示例路径，平台自己的接口路径由平台决定。callback_url 不能含用户名、密码或 fragment。跨电脑时不能把 callback_url 的主机写成 127.0.0.1，除非接收器也部署在 agent 所在电脑。

平台只选择 algorithm_id，不提交 parameters、config_version、report_seconds、factory、模型路径或解释器；额外字段返回 422。experiment_id 关联平台试验，idempotency_key 可用于创建请求重试：同键同内容返回原任务，同键不同内容返回 409；新试验使用新键。

### 2. 等待 ready 后再发数据

创建返回 HTTP 202，包含 task_id，此时通常仍在 preparing。轮询 GET /v1/tasks/{task_id}，等 status=ready 后读取：

```json
{"udp_endpoint": {"host": "板卡内网IP", "port": 18001}}
```

端口仅为示意。udp_port=0 时由系统分配，不能把 18001 写死；需要固定端口可在任务指定，但活动任务不能共用端口。ready 表示 monitor 准备成功、UDP 已绑定，不表示算法已完成数据窗口预热。

### 3. 持续发送 UDP v1

每包是一个完整 UTF-8 JSON 对象，最多 1200 字节、64 条设备样本。单包可包含多个设备，设备样本不是单通道标量；values 携带该设备声明的所有通道。

```json
{
  "v": 1,
  "stream_id": "trial-stream-1",
  "packet_seq": 0,
  "samples": [{
    "sensor": "gyroscope",
    "device_id": "gyroscope",
    "run_id": "gyroscope",
    "session_id": "gyro-session-1",
    "seq": 0,
    "t_s": 1767225600.0,
    "unit": "rad/s",
    "values": {"x": 0.01, "y": 0.02, "z": 0.0},
    "context": {}
  }]
}
```

- stream_id 在一个任务内固定；packet_seq 是非负包序号。
- 每个设备有独立且固定的 session_id；不同设备不能共用会话。
- seq 按设备分别从 0 递增，不能按通道编号，也不能每包重新从 0 开始。
- t_s 是 Unix 秒，不是从试验开始算的相对秒；仿真使用相对时间时先约定固定 Unix 时间原点。
- values 的键必须完整匹配任务声明，读数只允许有限数字或 null；不要发送 NaN/Infinity。
- 不要把故障标签作为检测特征。agent 不筛选业务标签，已知真值字段由 monitor 自己排除。
- 当前每任务默认最多 4096 条等待样本、最多 64 条处理中。过载可能丢弃新包；乱序最多默认等 100 ms，或积压达到 64 条即推进。UDP 不保证可靠交付，平台应查看传输统计。

### 4. 平台实时接收 alert 和 metrics

agent 将 monitor 返回的每个 JSON 对象分别通过 HTTP POST 发往 callback_url。

推荐平台使用 agent_v1：外层包含 protocol_version、experiment_id、task_id、algorithm_id、algorithm_version，原始业务内容位于 result。字段样例：

- [告警消息](../examples/callback_alert.agent_v1.json)
- [指标消息（字段节选、数值虚构，仅展示单位和结构）](../examples/callback_metrics.agent_v1.json)

callback_format 默认 raw：请求体直接是上面样例的 result，没有外层任务字段。monitor_v1 只是 raw 的历史别名，不会转换为旧工作台的 predictions 报告。平台应明确选定一种格式，不依赖自动猜测。

| result.type | 平台处理 |
| --- | --- |
| alert | kind=opened 创建告警，end=null；kind=closed 更新结束时间和原因 |
| metrics | 保存/展示实时性能与计数，final=true 是最后一次指标，不是最终试验报告 |

持续异常不会逐点重复发送 opened。closed.end 是最后有效异常评分的时间，不一定是恢复点、数据停流时刻或 HTTP 接收时间。正常恢复 reason 为 null；停流、缺测、正常结束等按 monitor 原因字段解释，不能都视为恢复正常。

同一告警的 opened/closed 没有共用的 alert_id，当前可按 task_id、execution_id、channel、start 关联。由于失败重试，回调到达顺序不保证与产生顺序相同，平台应允许先收到 closed 再补到 opened。只接受原生字段，不要把两个生命周期消息算作两次异常。

每个请求头含稳定的 Idempotency-Key。它标识一条投递，不是告警 ID；同一告警的打开和关闭有不同投递键。平台必须将去重键和结果原子持久化后再返回 2xx，重复投递也返回 2xx。网络/临时故障自动重试，最长退避 60 秒；400/401/403/409/410/413/422 标记失败，修正后可调用 POST /v1/tasks/{task_id}/results/retry。

告警随当前处理批次返回后尽快发送；指标默认每 1 秒由 monitor 采样，空闲时通过 poll 获取。计算、队列、网络或重试会增加延迟，不保证硬实时，也不提供恰好一次投递。

指标单位：peak_rss_mib 为 MiB；cpu_time_seconds 为秒；CPU 按单核满载 100% 计，可能超过 100%；吞吐量为通道点/秒；batch_inference_ms、point_processing_ms 的 mean/p95 为毫秒。指标覆盖 monitor 任务子进程，不包含 agent 主进程/UDP/回调开销；延迟是最近最多 2048 次观测的滚动统计，吞吐量含运行等待时间。

### 5. 正常结束并确认投递

先停止并排空发送器，再 POST /v1/tasks/{task_id}/finish：

```json
{"final_seq": {"gyroscope": 99}, "drain_seconds": 0.5}
```

final_seq 是每个设备最后一个样本的包含式序号，10 Hz 发送 10 秒、从 0 编号时为 99。必须包含全部设备；没有发送任何样本的设备填 -1。

继续查询任务直到 completed。停止发 UDP 不会自动结束任务。monitor 收尾时关闭剩余告警，并给出最后一次 metrics（final=true）；不生成或回传最终报告、trial_result 或 CSV。

completed 只表示检测处理完成。平台还应检查 input_complete、statistics、inputs 中的缺失/重复/处理计数，以及 result_delivery：pending 表示仍待投递，failed 表示需处理，delivered 表示平台 HTTP 已确认。没有配置 callback_url 时为 not_configured，不代表结果丢失。

需要补查历史时 GET /v1/tasks/{task_id}/results?after=0&limit=100，保存 next_cursor 并继续分页。events 只是有限近期缓存，不是可靠历史订阅接口。取消任务使用 POST /v1/tasks/{task_id}/cancel，不保证最终回传；正常试验请使用 finish。

## 可运行的平台侧示例

两个脚本仅依赖 Python 标准库，不必安装 agent/monitor，也不包含检测逻辑。以下从本仓库根目录执行；检测服务必须已由服务器维护方启动，且样例设备/通道已在 monitor 配置。

平台电脑终端 1：

```bash
# 若启用回调鉴权，先在此进程设置与服务器一致的 DETECTOR_CALLBACK_TOKEN
python3 examples/callback_receiver.py --host 0.0.0.0 --port 8200
```

平台电脑终端 2：

```bash
read -r -s -p 'Agent token: ' DETECTOR_AGENT_TOKEN
export DETECTOR_AGENT_TOKEN
python3 examples/platform_client.py \
  --agent-url http://板卡内网IP:8100 \
  --callback-url http://平台内网IP:8200/results \
  --duration 10
```

替换两处 IP。客户端读取 examples/task.json，每次生成新任务/会话/创建幂等键，以声明采样率发送单设备合成波形，再正常结束。它会真正创建检测任务，不要对正在使用的正式任务操作。生产平台应接入自己的实时采样器；合成波形不保证在任意检测配置下都触发告警。

接收器只将原始 JSON 打印到终端，开发用去重键最多缓存 4096 条、重启即丢失，不生成 CSV 或报告。生产平台应替换为自己的持久化接口、持久化去重、安全认证和访问控制。

## 常见失败

- 创建返回 422：检查字段拼写/类型；不要提交算法参数。
- 创建返回 429：活动任务达到上限，先正常结束不用的任务。
- 任务 failed：查询 error；未知通道、monitor 路径错误、算法不匹配等由服务维护方检查任务 stderr。
- ready 但无有效数据：检查返回的 UDP 地址、端口、防火墙、stream/session 和 invalid_packets/last_input_error。
- 没有告警但有指标：算法可能仍在预热，或波形没有触发规则；不是通信失败的充分证据。
- 回调失败：从 agent 所在机器检查平台地址；排除误用 localhost、鉴权不一致、平台仅接收旧报告格式等问题。
- 服务重启：未结束任务标为 interrupted，不会恢复算法窗口；平台创建新任务，不沿用原任务继续发包。
