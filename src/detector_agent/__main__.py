"""Start a standalone detector server: python -m detector_agent --help."""

from argparse import ArgumentParser
import os
from pathlib import Path

import uvicorn

from .api import create_app
from .service import registry


def main():
    parser = ArgumentParser(description="服务器异常检测接入服务（HTTP 控制、UDP 样本、算法结果转发）")
    parser.add_argument("--host", default="127.0.0.1", help="HTTP 监听地址")
    parser.add_argument("--port", type=int, default=8100)
    parser.add_argument("--udp-host", default="0.0.0.0", help="任务 UDP 监听地址（IPv4）")
    parser.add_argument("--advertise-host", default="127.0.0.1", help="返回给发送端的服务器内网 IP")
    parser.add_argument("--data-dir", type=Path, default=Path("outputs/agent_runs"))
    parser.add_argument("--algorithms", type=Path, help="算法入口与运行环境注册表；参数由算法自行加载")
    parser.add_argument("--max-tasks", type=int, default=4)
    parser.add_argument("--buffer-samples", type=int, default=4096)
    parser.add_argument("--reorder-ms", type=float, default=100)
    parser.add_argument("--prepare-timeout", type=float, default=60)
    parser.add_argument("--process-timeout", type=float, default=10)
    args = parser.parse_args()
    if not 1 <= args.port <= 65535 or not 1 <= args.max_tasks <= 64 or not 64 <= args.buffer_samples <= 1_000_000:
        parser.error("端口须为 1–65535，max-tasks 为 1–64，buffer-samples 为 64–1000000")
    if not 0 <= args.reorder_ms <= 30000 or not 0 < args.prepare_timeout <= 3600 or not 0 < args.process_timeout <= 3600:
        parser.error("reorder-ms 须为 0–30000，超时须为 0–3600 秒且大于 0")
    if args.advertise_host in {"0.0.0.0", "::"}:
        parser.error("advertise-host 必须填写发送端可达的具体 IP 或主机名")
    app = create_app(args.data_dir, algorithms=registry(args.algorithms),
                     token=os.environ.get("DETECTOR_AGENT_TOKEN"), callback_token=os.environ.get("DETECTOR_CALLBACK_TOKEN"),
                     udp_host=args.udp_host, advertise_host=args.advertise_host,
                     max_tasks=args.max_tasks, buffer_samples=args.buffer_samples,
                     reorder_seconds=args.reorder_ms / 1000, prepare_timeout=args.prepare_timeout,
                     process_timeout=args.process_timeout)
    # UDP task ownership and the SQLite store require exactly one HTTP worker per instance.
    uvicorn.run(app, host=args.host, port=args.port, workers=1, timeout_graceful_shutdown=5)


if __name__ == "__main__":
    main()
