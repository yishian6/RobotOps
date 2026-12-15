# Topic 首条消息超时

- **适用事件**：topic_startup_timeout
- **最后核对**：2026-12-15
- **来源**：run-0c41049e26fd4a19823f9580878a046d 报告与证据、config/skills/ros1-topic-silence/SKILL.md

## 现象

Topic 首条消息超时应先比较采集阈值和业务容忍度。实测 700 ms 触发告警，业务允许 1000 ms，尚不能判定业务超时。订阅后指定时间内没有收到任何消息，事实记录 `kind=topic_startup_timeout`、`last_message_at_ms=null`。只说明采集窗口内没有到达，不说明原因。

## 判据

三项独立观测，别混为一谈：`rostopic info <topic>` 看登记；`rosnode list` 看节点在不在册；`rostopic hz <topic>` 看是否真有消息与速率。登记 ≠ 存活，存活 ≠ 在发，在发 ≠ 下游收到。

## 已知原因

1. 发布者列表为空只能说明查询时没有登记发布者，需补查启动过程。
2. 程序启动比阈值慢：窗口外才开始发，复采确认。
3. 节点未登记时再查进程退出记录，不能仅凭节点列表断言崩溃。
4. ROS Master 不可达：三条命令都报 `Unable to communicate with master!`。

[来源: run-20261126-113323 把四项都标为待验证；本页只区分"可确认的判据"和"常见原因"]

## 处置

确认发布节点是否启动；启动后用 `rostopic hz` 确认速率。进程退出且预授权时 Runner 会自动重启并做 Topic 验收；**进程活着但 Topic 没消息不会自动重启**。

## 待验证

为什么节点没有随 launch 启动；采集阈值（如 700 ms）与业务容忍度（如 1 s）的差异必须在报告里写清。
