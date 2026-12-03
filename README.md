# detector-agent

**这是任务与通信接入服务，不是检测项目。真正的检测由独立的 monitor 项目执行，该项目不包含在本仓库。**

平台团队先看 [平台接入指南](docs/platform-integration.md)，其中包含完整调用顺序、鉴权、回调格式和可运行的联调示例。服务器部署人员再阅读下面的安装和配置说明。源码共享状态及上传检查见 [交付说明](docs/distribution.md)；本仓库暂未选择开源许可证。

~~~text
平台创建任务、推送遥测
        ↓
detector-agent：接收任务、启停进程、转交数据
        ↓
薄适配器：直接调用 monitor
        ↓
monitor：配置 → SMED → 判定 → 附加规则 → 告警 → 实时指标
        ↓
detector-agent：原样投递 monitor 的结果，失败重试
        ↓
平台
~~~

## 职责和目录（0.8.0）

| 项目/模块 | 职责 |
| --- | --- |
| detector-agent/src/detector_agent | HTTP/UDP、任务/子进程管理、有界缓存、结果投递副本及重试 |
| detector-agent/src/detector_adapters/monitor.py | 定位外部 monitor，直接转交 prepare/process/poll/finish/close 调用；不实现检测 |
| monitor/src/monitor/agent_api.py | monitor 自己的可调用入口，复用原 Runtime、BoardAdapter、输出策略和 Measurements |
| monitor/src/monitor/algorithms、decision、rules、alerts | 真正的检测与告警业务 |
| monitor/configs | 参数、部署配置和外部接入配置 |
| monitor/outputs | monitor 自产实时日志、配置和运行状态 |
| detector-agent/outputs | 任务、传输统计、结果投递副本、调用错误日志 |

agent 不管理算法参数，不计算分数/告警/指标，只原样投递 monitor 的实时告警和指标。monitor 不再生成最终试验报告或 CSV，也不返回 trial_result。原 monitor 的独立 UDP 接收入口仍可单独使用；通过 agent 接入时，不另开 monitor UDP 端口或先落盘再读文件。

旧 threshold 示例、内部报告生成模块和自定义示例已移除，不保留备用检测实现。当前注册算法为 smed，实际执行 monitor 的 StreamingSMED、阈值判定、持续性规则和告警生命周期。原部署阈值仍是未校准的联调设置，本次工作只验证接入链路。

## 安装和启动

需要 Python 3.11+。当前验证环境为 Linux / Python 3.12.12；monitor 使用 resource 模块，完整检测部署以 Linux 为目标。算法在独立任务子进程执行，不在 HTTP 主进程加载。

克隆和安装 agent（从仓库根目录执行）：

~~~bash
git clone https://github.com/SaD-Sean/detector-agent.git
cd detector-agent
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.lock -e .
~~~

requirements.lock 固定当前验证过的依赖版本；仅执行 python -m pip install -e . 也可安装 pyproject.toml 声明的兼容版本。不要复制其他机器上的 .venv。

实际检测还需要由检测服务维护方单独提供 monitor 源码和部署配置。平台仅远程调用时不需要安装 monitor 或 agent。服务器目录推荐保持相邻；位置不同时显式指定 MONITOR_PROJECT_ROOT：

~~~text
workspace/
  detector-agent/     # 本仓库
  monitor/            # 独立提供，不随本仓库上传
~~~

设置环境变量并启动（替换占位地址与路径）：

~~~bash
export MONITOR_PROJECT_ROOT=/absolute/path/to/monitor
read -r -s -p 'Agent token: ' DETECTOR_AGENT_TOKEN
export DETECTOR_AGENT_TOKEN
python -m detector_agent \
  --host 0.0.0.0 --port 8100 \
  --udp-host 0.0.0.0 --advertise-host <板卡内网IP> \
  --algorithms configs/algorithms.json \
  --data-dir outputs/agent_runs
~~~

命令中的占位 IP 必须替换；本机联调可把监听和通告地址均设为 127.0.0.1。跨电脑时，advertise-host 填发送端可达的板卡地址。放行 HTTP 控制端口及任务 UDP 端口；使用固定 UDP 端口时，需避免活动任务冲突。只在可信内网或 VPN 使用，不直接把 UDP 暴露到公网；HTTP 跨不可信网络需要额外的 HTTPS 代理。所有 /v1 接口在设置 token 后需要 Authorization: Bearer <token>。接口文档在 http://服务器IP:8100/docs。

.env.example 仅说明环境变量，程序不会自动加载 .env。DETECTOR_CALLBACK_TOKEN 如需启用，也应在启动前设置；接收端使用相同令牌。

单实例只使用一个 HTTP worker，不启用开发热重载或多 worker；多实例使用不同端口和数据目录。没有指定 --algorithms 时注册表为空。长期运行另行配置进程管理器，本次修改不自动启动正式任务。

源码可编辑安装时，monitor 默认位于本仓库相邻的 ../monitor；其他位置或使用 wheel 安装时，应通过 MONITOR_PROJECT_ROOT 指定其绝对路径。这个变量只用于找到项目，不包含检测参数。monitor 不可用时 HTTP 服务可以启动，但检测任务会明确失败，不回退到示例算法。

## monitor 自己管理的配置

默认读取 monitor 项目内的 configs/agent_service.json，可通过 MONITOR_SERVICE_CONFIG 指向其他 monitor 服务配置：

~~~json
{
  "schema_version": 1,
  "deployment_config": "deployment.json",
  "output_config": "output_longrun.json",
  "output_mode": "longrun",
  "metrics_interval_seconds": 1,
  "stale_after_seconds": 10,
  "record_raw": false,
  "raw_duration_seconds": 60
}
~~~

文件路径相对这个配置文件解析。deployment_config 内保存每个通道的算法、参数、阈值及规则。monitor 仅启用当前任务声明的通道；必须存在准确的 device_id.channel 配置，算法类型还须匹配任务 algorithm_id。未知通道不会自动套用公共参数，任务会在准备阶段失败。

例如 gyro_1.x 与 gyroscope.x 是不同实例，不会自动重命名。新增设备/通道需在 monitor 部署配置中明确添加。已有任务使用已加载的配置，新任务才读取后续修改。

- MONITOR_OUTPUT_DIRECTORY：monitor 日志根目录，默认 monitor/outputs/agent_tasks，每个 task_id 一个目录。
- 以上配置均由 monitor 读取，agent 只传入任务身份和输入元信息。
- monitor 自己在 run.json 保存实际选用的配置、状态和 task_id；agent 不生成配置副本。

## 平台调用

### 1. 创建任务，等待就绪

~~~text
GET /v1/capabilities
POST /v1/tasks
GET /v1/tasks/{task_id}
~~~

示例见 [examples/task.json](examples/task.json)：

~~~json
{
  "experiment_id": "demo-experiment",
  "algorithm_id": "smed",
  "inputs": [{
    "device_id": "gyroscope", "sensor": "gyroscope", "sample_rate_hz": 10,
    "channels": {"x": {"unit": "rad/s"}, "y": {"unit": "rad/s"}, "z": {"unit": "rad/s"}}
  }],
  "udp_port": 0,
  "callback_url": null,
  "callback_format": "raw"
}
~~~

平台只提交算法 ID、设备、通道、采样率、回传地址等任务信息。parameters（即使 {}）、config_version、report_seconds、模型路径和解释器均不能提交，额外字段返回 422。

返回 202 和 task_id 时仍在 preparing；必须等到 ready 并取得 udp_endpoint 后再发包。ready 表示 monitor 已成功加载配置且 UDP 已绑定，不保证 SMED 已完成窗口预热。错误见 error 和任务 stderr 日志。

udp_port: 0 自动分配端口；可指定固定端口但不能与其他活动任务共用。相同 idempotency_key 和请求返回原任务，不重新加载 monitor；相同键、不同请求返回 409。新试验使用新键。可预先声明 stream_id 和各部件 session_id，否则绑定首批有效数据，中途不可切换。

### 2. 推送 UDP v1 实时数据

沿用现有 SDK：每包 UTF-8 JSON，最多 1200 字节、64 条样本，包含 v=1、stream_id、packet_seq 和 samples。

~~~json
{
  "v": 1, "stream_id": "stream-a", "packet_seq": 0,
  "samples": [{
    "sensor": "gyroscope", "device_id": "gyroscope", "run_id": "gyroscope",
    "session_id": "0123456789abcdef0123456789abcdef", "seq": 0,
    "t_s": 1800000000.0, "unit": "rad/s",
    "values": {"x": 0.2, "y": 0.0, "z": 0.0}, "context": {}
  }]
}
~~~

agent 校验协议结构、任务路由和有限数值；values 必须完整匹配已声明通道，读数可为 null。旧报文缺少 device_id 时回退到 sensor；run_id 如存在必须等于 sensor。不同部件使用不同会话。

agent 按部件序号去重、整理顺序，默认乱序等待 100 ms，积压达到 64 条时也推进；越过的旧序号不补交。每任务默认最多 4096 条等待样本，另有最多 64 条正在处理；满时丢弃新数据报并计数。UDP 不保证可靠交付。

agent 不过滤标签、不修改工况、不插值或构造算法窗口。样本原字段保留，缺省时只补设备 ID 和空 context。monitor 自己处理缺测、间断、非法时间、预热和标签排除；其接入入口将已知故障真值/参考字段从检测工况中剔除，不作为算法特征。单位及旧协议字段的补齐也在 monitor 完成。

### 3. 查询结果或接收回传

~~~text
GET /v1/tasks/{task_id}
GET /v1/tasks/{task_id}/results?after=0&limit=100
GET /v1/tasks/{task_id}/events?after=0
POST /v1/tasks/{task_id}/results/retry
~~~

任务状态只包含传输/处理计数。processed_samples 表示 monitor 调用成功，不代表每点均已预热或产出告警。input_complete 只判断样本序号完整；最终投递状态见 result_delivery。

每条持久化记录的 result 是 monitor 原始 JSON，外层仅关联任务和投递状态。支持 next_cursor 分页，任务结束或服务重启后仍可查询。events 只是活动任务的近期原始结果缓存，最多 1000 条、序列化内容 4 MiB（对象内存另有开销）；历史过期应查 results。旧 reports/reports/retry 路径保留，名称不意味着 agent 生成报告。

告警事件随当前批次返回后立即唤醒投递循环；性能与运行指标默认每 1 秒采样回传，不按每个采样点发送。周期由 monitor 的 metrics_interval_seconds 管理，agent 不计算指标。网络、计算负载或失败重试可能增加延迟，不是硬实时保证。

monitor 当前只回传两类结果：

| type | 内容 |
| --- | --- |
| alert | monitor 原生 opened/closed 告警事件：channel、start、end、reason、算法与配置版本、source 等 |
| metrics | monitor 自己计算的 CPU、峰值 RSS、吞吐量、批次/单点时延和处理计数；final=true 为最终指标 |

opened 的 end 为 null，closed 的 end 是最后有效异常评分时刻；这些语义沿用 monitor，不是 agent 合并的采样区间。metrics 测量任务子进程内的 monitor 处理，**不含 agent HTTP/UDP 接收、重排缓存及主进程开销**。延迟是滚动窗口统计，吞吐量含运行等待时间，不是纯模型测速。

callback_format: raw（默认）时直接发送 result 对象，不增删其业务字段；agent_v1 则发送附带任务标识的外层信封。monitor_v1 只是历史 raw 别名，**不将原生结果转换成旧工作台 predictions 报告**。若接收端只接受旧 /api/detection/reports 格式，需在 monitor 增加专用导出能力；当前应使用可接收以上两类对象的结果接口。JSON 编码空白和字节表示不承诺与 monitor 序列化文本一致。

回传先持久化再 HTTP POST；未设地址仍可查询。DETECTOR_CALLBACK_TOKEN 增加 Bearer 鉴权。暂时性失败指数退避重试，最长间隔 60 秒；400/401/403/409/410/413/422 标记失败，可手动 retry。每条投递有稳定 Idempotency-Key 请求头，接收端据此去重。HTTP 2xx 仅表示接收成功，不代表评估已完成。

agent 大约每秒调用 monitor.poll()，只取回 monitor 自己的停流处理/定期指标结果，agent 不作停流判定或指标计算。即使没有新数据，monitor 仍能按自己的配置执行这些逻辑。

### 4. 结束任务

停止发送并排空发送器后：

~~~text
POST /v1/tasks/{task_id}/finish
~~~

~~~json
{"final_seq": {"gyroscope": 119}, "drain_seconds": 0.5}
~~~

12 秒 × 10 Hz、从 0 编号时最后为 119。必须包含所有部件，无样本填 -1；不能早于已接收的数据。agent 等待尾部包、处理剩余样本，再转交 finish(final_seq)。monitor 关闭剩余告警并计算最后一次 metrics（final=true），agent 原样回传；不产生 trial_result 或 CSV。

状态为 preparing → ready → running → draining → completed。停止发包不自动结束任务。completed 不保证无缺帧或回传已全部成功。相同结束参数可重试。POST /v1/tasks/{task_id}/cancel 取消任务；进程正常收到终止信号时尝试让 monitor 关闭告警并记录中断状态，但强杀、磁盘错误等不保证收尾，取消时不保证回传最终结果。

## 适配器与持久化

适配器只提供 prepare(context, inputs)、process(samples)、poll()、finish(final_seq)、close() 的直接调用。context 仅含 task_id、experiment_id、algorithm_id。任一调用可返回零条或多条有限 JSON 对象，不要求与输入逐点对应。

注册表只声明 id、实现 version、factory 和可选 python 等运行信息，不保存检测参数；平台不能指定任意导入路径或命令。prepare 默认超时 60 秒，单批/轮询/收尾默认 10 秒，响应总量上限约 2 MiB。算法日志使用 stderr，stdout 保留给进程通信。

agent 的 SQLite 沿用 reports 表存投递副本；服务重启继续投递已入队结果，未结束任务标为 interrupted，不静默恢复模型状态。原始 UDP 不由 agent 全量归档。monitor 实时输出继续使用其轮转策略，不再创建最终报告目录或 CSV。旧实验数据已从项目移出，运行时按需生成新的任务和检测产物。

## 验证

~~~bash
# 仓库根目录，激活 agent 环境后
python -B -m unittest discover -s tests -v
# 需要独立 monitor 源码；只运行临时服务与合成数据
MONITOR_PROJECT_ROOT=/absolute/path/to/monitor python -B scripts/smoke_agent.py
~~~

未提供 monitor 时，独立 agent 测试仍运行，真实 monitor 集成测试明确标记跳过。smoke_agent.py 则要求 monitor 可用，否则给出错误并退出。联调用临时目录、回环 HTTP/UDP 端口和合成数据，检查真实 monitor SMED 告警及指标在任务结束前回传、无最终报告、原样投递及失败重试，结束后关闭临时服务。不启动正式试验，不向真实平台发送消息。
