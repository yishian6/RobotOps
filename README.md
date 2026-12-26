# RobotOps

**面向机器人应用的故障诊断与恢复 Agent**

RobotOps 将 ROS Topic、进程和设备异常转化为故障事件，结合大模型、现场观测与历史知识开展调查，并通过受约束的恢复动作和业务验收完成故障处理。

[快速开始](#快速开始) · [工作流程](#工作流程) · [ROS-1-接入](#ros-1-接入) · [项目结构](#项目结构)

## 为什么使用 RobotOps

机器人应用往往由多个组件协同运行。一个上游节点异常可能引发多处告警，进程仍在运行也不代表业务输出正常。RobotOps 围绕故障调查和恢复提供以下能力：

- **自动采集与调查**：采集进程、设备和 ROS Topic 异常，通过 LangGraph 编排工具调用，结合现场观测生成诊断报告。
- **跨模块故障关联**：利用组件依赖和事件时间关联上下游告警，为调查提供传播路径与排查顺序。
- **证据感知上下文管理**：整理调查历史，保留关键证据及工具消息配对，支持按需回读证据原文。
- **知识检索与过程追溯**：检索本地知识页和已确认案例，保存调查证据、调用轨迹与恢复回执。
- **受约束的恢复**：从预登记动作中选择恢复方案，执行前复核现场，执行后通过业务探针验收。

## 工作流程

```mermaid
flowchart LR
    A[进程 / 设备 / ROS Topic] --> B[故障采集与持久化]
    B --> C[事件关联]
    C --> D[Agent 调查]
    K[知识页与历史案例] --> D
    O[现场观测工具] --> D
    D --> E[诊断报告]
    E --> F[恢复动作复核与执行]
    F --> G[业务验收与结果追溯]
```

例如，视觉组件和规划组件相继报警时，RobotOps 可以根据依赖关系关联事件，结合进程状态和 Topic 读数调查，并在动作验收后复核下游业务状态。

## 快速开始

需要 Linux、Python 3.11+ 和支持 FTS5、JSON 函数的 SQLite。

```bash
git clone --branch dev_zjh https://github.com/yishian6/RobotOps.git
cd RobotOps
uv sync --locked --extra dev
```

运行隔离的 UDP 示例，体验进程故障采集和现场观测：

```bash
uv run python -m robotops_examples.pipeline smoke
```

启动 API 服务，并打开 [API 文档](http://127.0.0.1:8000/docs)：

```bash
uv run robotops serve
```

通过 API 登记应用后，可以启动 Worker。在线调查需要在本地 `.env` 中配置 `DEEPSEEK_API_KEY`。

```bash
uv run --env-file .env robotops watch-ros-facts camera
```

## ROS 1 接入

RobotOps 提供 C++17 采集器，支持 ROS 1 Topic 首帧超时和停发监测。采集事实持久化后通过 Unix Socket 通知 Worker，也支持多 Topic 统一监控。

```bash
source /opt/ros/noetic/setup.bash
cmake -S cpp/ros1_facts -B build/ros1_facts -DPYTHON_EXECUTABLE=/usr/bin/python3
cmake --build build/ros1_facts --parallel 2
```

应用的组件、Topic、依赖关系和可执行的恢复动作通过应用契约登记。

## 技术栈

Python · C++17 · LangGraph · DeepSeek · ROS 1 · SQLite · Redis（可选）

## 项目结构

| 目录 | 内容 |
| --- | --- |
| [`src/robotops/agent/`](src/robotops/agent/) | Agent 编排、上下文管理与恢复动作 |
| [`src/robotops/`](src/robotops/) | API、事件存储、调查工具与 Worker |
| [`cpp/ros1_facts/`](cpp/ros1_facts/) | ROS 1 Topic 采集器 |
| [`config/`](config/) | 运行配置、Prompt、Skill 与知识页 |
| [`examples/`](examples/) | 示例应用 |
| [`benchmarks/`](benchmarks/) · [`tests/`](tests/) | 实验与自动化测试 |

运行测试：

```bash
uv run robotops check-prompts
uv run pytest -q -rs
```

构建 ROS 采集器后，设置 `ROBOTOPS_ROS1_FACTS_BIN` 指向可执行文件，即可运行 ROS 集成测试。
