# detector-agent 0.9 · WebSocket

在线检测入口为 /v1/stream，离线初始化和批量检测入口为 /v1/offline。平台通过路由转发访问 ws://192.0.2.1:8101/v1/stream。仅限可信实验网，跨不可信网络应配置 TLS。无需令牌，仅允许本机和 DETECTOR_WS_PEERS 指定的出口 IP。get_configuration 消息携带 protocol、stream_id、algorithm_id 和 system_version，返回当前部署 JSON 与 SHA-256。调用方不能指定文件路径。

每轮独占一条连接，最多四轮并发。平台发送 start（protocol 1、stream_id、algorithm_id smed、inputs），如指定 system_version "1" 则同时传 configuration（id、version、format json、content、sha256）。content 为 Monitor deployment.json 原文。服务按实验构建独立 Runtime，在 ready 中确认版本、配置编号和摘要。省略两项时使用本机配置。

随后发送 telemetry（samples 每批 1 至 32 条），设备内 seq 从零连续递增。results 返回 score、alert 和 metrics，缺值和未就绪评分使用 ready=false、value=null。finish 携带各设备 final_seq，服务返回最终结果和 completed。中断后新建连接重新开始。

在项目根目录安装 requirements.lock 和本项目。需要同级 monitor 项目，原版可在其根目录用 git apply 检查并应用本仓库 docs/monitor-ws.patch（当前板卡已应用）。运行 .venv/bin/python scripts/smoke_ws.py 验证。启动命令为 .venv/bin/python -m detector_agent --host 192.0.2.2 --port 8101。旧版 HTTP 和 UDP 客户端不兼容。

## 离线接口

详见 [离线协议](docs/offline-v1.md)。需要同级 Monitor 提供 monitor.initialization 和 monitor.offline_api。在线补丁只覆盖在线接口。板卡空闲时可用 .venv/bin/python scripts/smoke_offline.py ws://192.0.2.2:8101/v1/offline 进行合成数据测试。
