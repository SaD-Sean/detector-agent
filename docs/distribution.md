# 源码交付与上传边界

本仓库只交付 detector-agent 的任务与通信服务、薄适配器、协议说明、测试和平台侧合成数据示例。独立 monitor 的算法代码、检测部署配置、真实遥测、运行数据库和历史输出不在交付范围。

## 仓库内容

- src/：agent 与调用适配器，不包括检测实现。
- configs/：算法入口注册，不包含阈值、窗口等检测参数。
- examples/：平台请求、告警/指标格式、合成数据发送器和开发回调接收器。
- docs/、README.md：接入、部署及职责说明。
- tests/、scripts/smoke_agent.py：通信/边界测试和需单独提供 monitor 的真实链路验证。
- pyproject.toml、requirements.lock、MANIFEST.in：安装依赖和源码包范围。
- .env.example：只有占位说明，应用不会自动加载它。

## 每次上传前检查

```bash
git status --short
git diff --cached --stat
git diff --cached --check
git ls-files
```

确认暂存和已跟踪文件没有 .venv、outputs、results、SQLite 数据库、遥测记录、日志、私钥、真实令牌和个人环境文件。.gitignore 只是默认排除规则，不能保护已经被跟踪的文件，也不是完整秘密扫描器。JSON 配置/文档同样需要人工检查，不要通过 git add -f 绕过排除规则。

完整回归测试从仓库根目录执行：

```bash
python -B -m unittest discover -s tests -v
MONITOR_PROJECT_ROOT=/absolute/path/to/monitor python -B scripts/smoke_agent.py
```

没有 monitor 时，只运行 agent 自身测试，相关集成测试会明确跳过。不要把跳过视为已经验证检测链路。

## 共享状态

仓库可见性由项目所有者决定；公开仓库中的文件任何人都可能读取或复制，因此公开前必须确认发布范围。不要误把“公开可见”写成已授权所有人使用、修改和再分发。

当前未添加开源许可证，也不在包元数据中声称 MIT/Apache 等许可。平台团队的使用和源码共享范围需与项目所有者另行确认；需要正式开源时再由所有者选择许可证。第三方 Python 依赖仍遵守各自许可证，不随本项目重新授权。

本次交付不包含任何 GitHub 访问令牌，不自动邀请协作者、不更改仓库权限，不把服务暴露到公网，也不安装或启动正式检测任务。
