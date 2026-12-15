# RobotOps

面向 Linux 和 ROS 1 的故障诊断 Agent。程序异常退出、控制台报错、设备断连、业务进度停滞或 Topic 超时时，RobotOps 自动收集现场信息，生成诊断报告，并对已授权的恢复动作做执行前复核和事后验收。

**开发版** `0.6.0` · Python 3.11+ · C++17 · LangGraph · DeepSeek · SQLite

## 项目架构

| 模块 | 职责 |
|---|---|
| C++ 采集器 | 监测 ROS 1 首条消息超时和发布后停发。事实先写入 SQLite，再通过 Unix Socket 通知 Worker |
| Python Runner 与 Worker | 监测进程、控制台、设备和进度文件。领取事件，回放漏接的 ROS 事实并去重 |
| 诊断 Agent | 按故障加载 Skill，调用只读工具，按需查 Wiki 和已验证案例。默认最多 8 次模型请求，长证据可分页回读 |
| Python 执行器 | 核对应用、实例及授权动作，复查业务状态，记录执行和验收回执 |

例如，相机重新接入后，进程可能还活着，画面却没有更新。启用 `allow_health_check` 后，Agent 可调用登记的只读探针检查业务输出。已恢复时可申请仅复核，仍异常时可建议执行登记的重连动作。读数未知时禁止据此重连。**报告提交成功和业务恢复是两个独立状态。**

## 快速开始

需要 Linux、Python 3.11+，以及支持 FTS5 和 JSON 函数的 SQLite。用 uv 从锁文件安装。

```bash
git clone --branch dev_zjh https://github.com/yishian6/RobotOps.git
cd RobotOps
uv sync --locked --extra dev
```

先跑隔离的 UDP 示例。它会创建真实子进程并验证故障观测，无需 ROS 或模型密钥。

```bash
uv run python -m robotops_examples.pipeline smoke
```

## 接入应用

在项目根目录启动 `uv run robotops serve`，通过 [本地 API](http://127.0.0.1:8000/docs) 的 `POST /applications` 登记应用，例如 `{"app_id":"camera","components":["camera"]}`。在线调查需要在本地 `.env` 中配置 `DEEPSEEK_API_KEY`。

在两个终端分别启动 Worker 和受管程序。把示例脚本换成实际启动命令。

```bash
uv run --env-file .env robotops watch-ros-facts camera
```

```bash
uv run robotops run --error-pattern "calibration failed" camera -- python camera_worker.py
```

应用还可登记 `devices`、`progress_file` 和 `recovery_actions`。只有经过审核、可重复运行的只读验收脚本才适合开放给模型查询。模型不能指定任意命令。

## 可选接入 ROS 1 Noetic

构建需要 C++17、CMake 3.16+、Noetic 的 `roscpp` 和 `topic_tools`，以及 SQLite3、nlohmann/json 开发文件。

```bash
source /opt/ros/noetic/setup.bash
cmake -S cpp/ros1_facts -B build/ros1_facts -DPYTHON_EXECUTABLE=/usr/bin/python3
cmake --build build/ros1_facts --parallel 2
mkdir -p data
```

使用同一个 ROS Master 和数据目录。将上面的 Worker 命令换成下面第一条，再在已加载 Noetic 的另一终端启动采集器。

```bash
# 终端一，启动接收事实和调用模型的 Worker。
uv run --env-file .env robotops watch-ros-facts camera \
  --socket data/camera-ros-facts.sock --facts-db data/camera-ros-facts.db

# 终端二，加载 Noetic 后启动采集器。
build/ros1_facts/robotops_ros1_facts camera /camera/image_raw 2000 \
  data/camera-ros-facts.sock data/camera-ros-facts.db --startup-timeout-ms 10000
```

示例等待首条消息 10 秒，收到消息后连续 2 秒未更新即触发调查。独立 launch 可选用一次性退出重启和原 Topic 验收，该模式与登记恢复动作互斥。

```bash
uv run robotops run --restart-on-exit --verify-topic /camera/image_raw \
  --ros-facts-bin build/ros1_facts/robotops_ros1_facts camera -- \
  roslaunch camera_driver camera.launch
```

## 查看结果

- `GET /incidents/{id}` 查看事件和验收回执，通过 `automatic_run_id` 找到调查。
- `GET /runs/{run_id}` 查看报告。`COMPLETED` 表示报告已提交，事件为 `RESOLVED` 才表示验收通过。
- 默认目录 `data/` 下，`runtime.db` 保存事件、报告和结构化观测，`evidence/` 保存外置原文，`traces/` 保存调用轨迹。ROS 事实库独立指定。Redis 可选，用于缓存证据分页。

[运行配置](config/robotops.toml) · [调查 Skill](config/skills) · [知识库](config/knowledge)

## 本地验证

```bash
uv run robotops check-prompts
uv run pytest -q -rs
```

加载 Noetic 并构建采集器后，设置 `ROBOTOPS_ROS1_FACTS_BIN` 指向采集器可执行文件，即可运行 ROS 集成用例。
