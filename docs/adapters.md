# monitor 调用适配器

这个模块只有一项职责：**把 agent 的调用转交给独立 monitor 项目，把 monitor 的返回值交还 agent。**

它不保存检测参数，不实现算法、阈值、告警规则、报告或性能统计。旧 threshold 和 reporting 示例已移除。

## 文件边界

- detector-agent/src/detector_adapters/monitor.py：定位 monitor 并直接委托五个方法。
- monitor/src/monitor/agent_api.py：真正的 monitor 可调用入口。
- monitor/configs/agent_service.json：monitor 自己读取的接入设置，引用其部署和输出策略。
- monitor/src/monitor/runtime.py、telemetry.py、algorithms、decision、rules、alerts、outputs：实际业务实现，保持在 monitor；旧 results 模块已移除。

源码可编辑安装默认加载相邻 ../monitor；其他位置或 wheel 安装时通过 MONITOR_PROJECT_ROOT 指定绝对路径。monitor 不在本仓库内，需单独提供。导入发生在任务子进程，不给 agent HTTP 主进程引入检测依赖。monitor 不可用就失败，不能回退到示例检测器。

## 接口

| 方法 | 行为 |
| --- | --- |
| prepare(context, inputs) | 原样调用 monitor.prepare，参数与输入校验由 monitor 完成 |
| process(samples) | 原样调用 monitor.process |
| poll() | 原样调用 monitor.poll；供无新样本时取回其停流处理和周期指标 |
| finish(final_seq) | 原样调用 monitor.finish，取得收尾告警和最后一次指标，不生成结果包 |
| close() | 原样调用 monitor.close |

process/poll/finish 返回零条或多条完整 JSON 对象，不限制为逐点异常分数。context 只有任务/试验/算法 ID。原生结果格式见项目 README，当前只有 alert 和 metrics；agent 不转成旧工作台报告。

## 参数、产物与测试

MONITOR_SERVICE_CONFIG 和 MONITOR_OUTPUT_DIRECTORY 都由 monitor 读取。平台只选 smed 并声明输入信息，不传算法参数。输入通道必须在 monitor 部署文件有准确配置，不能在适配器中创建公共默认阈值。

monitor 默认日志在 monitor/outputs/agent_tasks/<task_id>；不生成最终报告或 CSV。agent 自己仅保留任务和投递副本，不再在 detector-agent/results 生成算法产物。

~~~bash
# 仓库根目录，激活 agent 环境后
python -B -m unittest discover -s tests -v
MONITOR_PROJECT_ROOT=/absolute/path/to/monitor python -B scripts/smoke_agent.py
~~~

测试确认适配方法只有直接委托、项目内不包含备用检测实现，并通过真实子进程验证 monitor 配置、实时告警、运行期间指标以及不生成最终报告。联调需要允许本机临时端口，使用临时数据并自动退出。
