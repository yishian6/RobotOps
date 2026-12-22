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

示例等待首条消息 10 秒，收到消息后连续 2 秒未更新即触发调查。

### 一个进程监控多个 Topic

将应用登记时使用的 JSON 保存为 robot.json，例如

~~~json
{"app_id":"robot","components":["camera","vision"],"dependencies":{"vision":["camera"]},"topic_publishers":{"/image":"camera","/result":"vision"}}
~~~

将部署参数集中到同目录的 monitor.json。两个进程使用同一份文件，相对路径以该文件所在目录为准。先登记 robot.json 并创建 data 目录，采集器可执行文件放在 PATH 中，或用 --ros-facts-bin 指定路径。

~~~json
{
  "contract": "robot.json",
  "socket": "data/robot.sock",
  "facts_db": "data/robot.db",
  "silence_ms": 4000,
  "startup_timeout_ms": 10000,
  "heartbeat_ms": 5000,
  "offline_ms": 15000,
  "overrides": {"/result": {"silence_ms": 2000}}
}
~~~

~~~bash
# 终端一
uv run --env-file .env robotops watch-ros-facts --config monitor.json
# 终端二，加载 Noetic 后运行。启动器直接替换为 C++ 进程。
uv run robotops collect-ros-facts --config monitor.json --ros-facts-bin build/ros1_facts/robotops_ros1_facts
~~~

默认停发阈值 2000 毫秒，未设置首帧超时则不检查首帧。overrides 只接受契约 topic_publishers 里的通道，可覆盖 silence_ms 和 startup_timeout_ms。更改配置后重启两端。旧命令仍可使用，单通道命令后可追加 --topic /result 2000。

同一轮检测共用计时点，空轮不写库。多条告警在一次 SQLite 事务中提交，再分别发送通知。任一写入失败会回滚整批，采集器报错退出，建议由进程管理器拉起。事务只覆盖采集库，Worker 仍逐条导入。

默认每 5 秒从采集主循环发送一次心跳，连续 15 秒未收到会创建一条采集链路异常事件。offline_ms 至少是 heartbeat_ms 的两倍。配置模式从 Worker 启动计时，旧命令从第一次收到心跳计时。相同离线周期只创建一条告警，重启 Worker 不会重复建单。重新收到心跳只关闭仍为 OPEN 的采集告警，不触发模型、设备恢复或业务验收。心跳丢失也可能由通知路径异常引起。

一个应用共用一个采集进程、一把库锁、一个通知地址和一个事实库。各通道独立计时，序号在库内统一递增。升级时先停旧采集器并用旧 Worker 补齐各库积压，再升级 Worker 和采集器。可沿用其中一个旧库，历史行沿用原 Topic，其他旧库不会自动合并。旧版 Worker 无法区分新库的多通道记录。

独立 launch 可选用一次性退出重启和原 Topic 验收，该模式与登记恢复动作互斥。

```bash
uv run robotops run --restart-on-exit --verify-topic /camera/image_raw \
  --ros-facts-bin build/ros1_facts/robotops_ros1_facts camera -- \
  roslaunch camera_driver camera.launch
```

## 只读调查

`run_diagnostic` 在 Worker 主机执行固定的 Linux 检查。模型只能选一个 `check`，不能传命令、路径或额外参数。每次超时 3 秒，最多返回 4096 个字符。`partial=true` 表示输出被截断。缺少工具、命令失败或超时会记录为 `unavailable`。

| 检查项 | 用途 | Linux 工具 |
|---|---|---|
| `links`、`addresses`、`routes`、`sockets` | 网卡状态和错误计数、地址、IPv4 路由、套接字汇总 | ip、ss |
| `usb`、`pci`、`disks` | USB 拓扑和速率、PCI 驱动绑定、块设备状态 | lsusb、lspci、lsblk |
| `inodes`、`vmstat` | 根盘 inode 余量、内存与 I/O 等待 | df、vmstat |

例如相机断流时，先用 `run_diagnostic(check="usb")` 看驱动绑定，再用 `inspect_devices` 核对设备节点和权限，最后采样图像 Topic。网卡错误是累计计数，需要比较两次读数。主机地址、路由及设备信息会进入调查证据并可能发给模型。

单 Agent 调查可调用 `inspect_system`。默认返回 Worker 所在环境的 CPU 数、1/5/15 分钟负载、内存和根盘空间。指定 `category` 为 `gpu`、`network` 或 `temperature` 可分别查 NVIDIA 显卡、网卡累计计数或温度。GPU 依赖 nvidia-smi。远程部署时先确认 Worker 和故障节点是否同机。

ROS 调查可用 `inspect_ros_topic(list_topics=true)` 浏览通道，再用 `inspect_ros_topic(topic="/image")` 查登记。默认 `query_metrics` 采样触发通道和直接上游，指定其他通道须在应用的 `topic_publishers` 中登记。配置 `ROBOTOPS_LOG_ROOTS` 后，`search_logs(filename="camera", keyword="timeout")` 按文件名和内容筛选，最多查最近 20 个匹配文件的尾部。

文件读取默认关闭。若需开放，在 Worker 环境设置 `ROBOTOPS_READ_ROOT=/srv/robotops/read`，将可发送给模型的脱敏文本副本放在其下的应用 ID 子目录，例如 `/srv/robotops/read/robot/camera.yaml`。目录应由运维人员管理，对业务进程和 Worker 只读。不要放入密钥或原始敏感配置，关键词遮盖无法识别所有秘密。

- `inspect_files()` 列出应用目录，传相对子目录可继续浏览。每层最多检查 200 项。
- `inspect_files(path="camera.yaml", keyword="fps", start_line=1)` 在前 256 KiB 内查找匹配行。每次最多 50 行，每行最多 300 字符。有 `next_line` 时可继续读取。
- 主机信息和文件内容可作为调查线索，单独引用它们不能确认业务根因或授权恢复。

## 查看结果

- `GET /incidents/{id}` 查看事件和验收回执，通过 `automatic_run_id` 找到调查。
- `GET /runs/{run_id}` 查看报告。`COMPLETED` 表示报告已提交，事件为 `RESOLVED` 才表示验收通过。
- 默认目录 `data/` 下，`runtime.db` 保存事件、报告和结构化观测，`evidence/` 保存外置原文，`traces/` 保存调用轨迹。ROS 事实库独立指定。Redis 可选，用于缓存证据分页。

[运行配置](config/robotops.toml) · [调查 Skill](config/skills) · [知识库](config/knowledge)

## 跨模块故障关联

查询某次异常前后有哪些上下游组件也报了故障。例如规划器先报警，相机几秒后才达到静默阈值，仍可以沿依赖图找到相机。启动 `uv run robotops serve` 后，在 Linux 终端用一个新应用试验，无需 ROS 或模型密钥。

```bash
base=http://127.0.0.1:8000
curl -fsS "$base/applications" -H 'Content-Type: application/json' -d '{
  "app_id":"line_demo",
  "components":["camera","vision","planner","audio"],
  "dependencies":{"vision":["camera"],"planner":["vision"]},
  "topic_publishers":{"/camera/image_raw":"camera"},
  "devices":{"video":"/dev/video0"},
  "device_owners":{"video":"camera"}
}'
id=$(curl -fsS "$base/incidents" -H 'Content-Type: application/json' \
  -d '{"app_id":"line_demo","component":"planner","symptom":"规划输入超时"}' \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])')
curl -fsS "$base/incidents" -H 'Content-Type: application/json' \
  -d '{"app_id":"line_demo","component":"camera","symptom":"相机无输出"}'
curl -fsS "$base/incidents/$id/relations?window_seconds=30" | python3 -m json.tool
```

返回的 `upstream_candidates` 包含 camera，`relations[].path` 为 camera → vision → planner。路径表示契约声明的依赖，不能证明中间节点已故障。每条关系保留事件 ID、类型、状态和相对观测时间 `delta_ms`，正值表示比查询事件晚。候选按名称排序，不代表根因概率。

- 只查同一应用、双向时间窗内不同组件之间的直接或传递依赖，默认前后各 30 秒，可设 1–300 秒。相邻但无依赖的 audio 不会入选。已解决的历史事件也会标明状态。
- 手工事件可传 `component`。ROS 用 `topic_publishers` 映射发布组件，按采集时间比较，回放时间不参与。设备断连用 `device_owners` 映射。Runner 异常退出仅在进程名与组件名完全一致时归属。手工和 Runner 事件使用平台记录时刻。
- 两侧都有 Runner 实例 ID 时排除不同实例。缺少实例 ID 的事件只能按应用、时间和拓扑筛选。旧事件不回填，缺少映射返回 `unmapped_incident`。各采集时钟应保持一致。
- 接口查询只读。调查启动时，Agent 会收到最近的最多 12 条关联线索，包括路径、相对时间和动作回执。可在 `GET /runs/{run_id}/trace` 中查找 `correlation`，核对是否进入仅复核流程。

### 根据上下游读数排查

为应用登记 `dependencies` 后，Agent 调用 `query_metrics` 时可获得以下信息。

- 适配器返回 `rates[组件名]` 下的 `input_hz` 和 `output_hz` 时，工具会在当前组件及其上游寻找断点。也支持示例 Pipeline 的 `received_hz`、源端 `sent_hz` 和处理端 `processed_hz`。没有指定组件时检查应用内的依赖图。只在有线索时附加 `flow_analysis`。
- ROS 模式下，通过 `topic_publishers` 反查触发 Topic 的直接上游，和当前 Topic 并行采样。按名称最多额外采样四个登记 Topic，结果见 `upstream_outputs`。缺失读数保留为未知。Topic 发布不证明订阅方成功接收，判断接收端仍需内部计数或日志。

| 同一采样窗口中的读数 | 调查方向 |
|---|---|
| 源端输出为零，处理端接收和输出均为零 | 优先查源端，下游可能受影响 |
| 上游均有输出，处理端接收和输出均为零 | 检查传输和接收链路 |
| 处理端输入达到应用最低频率，输出为零 | 检查处理阶段和拒收记录 |

上述单窗口线索无法单独证明根因。对于间歇输出或低频任务，应延长采样或结合业务进度复核。

### 避免重复调查和恢复

Worker 单条领取时，若队首是 ROS 告警，优先处理其观测时间前后 30 秒内已排队的最远上游 ROS 告警。按最长依赖路径排序，同层优先处理观测时间较早的告警。中间组件无需报警。每个事件仍保留独立的运行记录。自动调查仅在以下条件同时满足时跳过模型请求：

1. 下游告警前后 30 秒内只有一条关联事件，且是直接上游 ROS 告警。
2. 上游对应组件的动作回执通过，事件已解决。验收时间不早于两次告警，且距现在不超过 30 秒。上游调查耗时不占用这段复核时间。
3. 下游恰有一个允许健康检查的登记动作，本次实际检查为健康。

此时系统生成引用本次触发记录和健康读数的仅复核报告，执行器再次验收。探针不健康或结果未知时继续正常调查。即使上游恢复也不会批量关闭下游事件。

执行器在写事务内检查同一应用、同名、同目标的动作回执。运行中的动作跨时间窗互斥，覆盖同一组件重复告警和多个下游请求恢复同一上游的情况。双方都带有 Runner 实例 ID 时按实例隔离，同一实例沿用实例级历史检查。其余已映射事件按前后 30 秒窗口检查已结束的动作。若当前告警发生在该动作结束前，已授权探针只能复核，未授权时阻止重发。动作结束后新发生的告警可重新处理。不同动作或目标独立判断。

### ROS 调查的报告修正

自动 ROS 调查的模型请求上限至少为 4 次时，系统在预算内为报告修正预留一次请求。例如上限为 6 次时，最多用前 4 次查询现场，第 5 次只开放 `submit_report`。提交通过即结束。若工具提交未通过校验，模型可在第 6 次根据错误信息修正报告，不能追加查询或更新记忆。修正仍失败时转人工复核，不执行恢复动作。

## 本地验证

```bash
uv run robotops check-prompts
uv run pytest -q -rs
```

加载 Noetic 并构建采集器后，设置 `ROBOTOPS_ROS1_FACTS_BIN` 指向采集器可执行文件，即可运行 ROS 集成用例。
