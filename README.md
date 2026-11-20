# 节点排空值班台

检修 Kubernetes 节点前的排空工具：FastAPI 网页选节点，先封锁，再按轮次驱逐
Pod，只在集群确认后才提示“可下线”。另带「补跑缺片」：读取 Failed 终态的
Indexed Job，为缺失分片各补建一个普通 Job。

## 规则

| 要求 | 实现 |
| --- | --- |
| 先标记不可调度，再列出本轮 Pod | `DrainManager.start()` 先 `PATCH` 节点 `spec.unschedulable=true`，再 `GET` 该节点的 Pod；封锁失败则不会产生轮次、也不会展示任何待驱逐 Pod |
| 保留 DaemonSet 与静态 Pod | `Pod.exempt_reason`：`DaemonSet`、`静态 Pod`（mirror pod / config.source=file,http）、以及已结束（Succeeded/Failed）的 Pod 均不驱逐，也不阻挡“可下线” |
| 用 Eviction 按 UID 驱逐 | `POST /api/v1/namespaces/{ns}/pods/{name}/eviction`（`policy/v1`），`deleteOptions.preconditions.uid` 为列表时的 UID |
| 同名替代者留待续排 | 若同名 Pod 的 UID 已变化，旧 UID 的驱逐决定不迁移；新对象在执行中被标为 `留待续排`，在重新读取时进入新的一轮 |
| 两节点并行不超共用 PDB 额度 | 预算判定完全交给 API Server：它返回 429 即视为“受预算阻挡”。应用不做本地配额缓存，因此并行轮次共享同一份额度 |
| 页面标出受预算阻挡的 Pod，同轮继续 | 429 只影响该 Pod 的状态行（`受预算阻挡`），循环继续处理下一个 Pod |
| 中断保留封锁与已发生的驱逐 | 中断只阻止后续驱逐；节点保持封锁，轮次记录与已发出的驱逐都保留 |
| 继续排空重新读取集群 | `resume()` 重新 `GET` 节点与 Pod，必要时补封锁，然后 `refresh()` 对账，不会沿用旧快照 |
| 获准驱逐但未离开显示“待退出” | 驱逐成功后状态为 `待退出`，直到再次检查发现对象已消失才变为 `已离开` |
| 复核后才显示可下线 | `_verify_offline()` 每次独立重读：节点当前仍不可调度 **且** 已无普通 Pod，才置为“可下线” |
| 本地演练端 | `simulator/` 提供本地 Kubernetes API 演练端（节点/Pod/PDB/Eviction 子资源、batch/v1 Job），网页可调预算、同名替换、令 Pod 退出、给补跑注入故障 |
| docker compose 启动 | `docker compose up --build` |

## 补跑缺片（Indexed Job）

首页「补跑缺片」按命名空间和名称读取 Job，规则如下：

| 要求 | 实现 |
| --- | --- |
| 只接收特定作业 | 必须是 `completionMode=Indexed`、已进入 `Failed` 终态（`status.conditions` 中 `Failed=True`）、单容器（且无 Init 容器）、`spec.completions ≤ 64` 的 Job；不满足时页面说明原因，不创建任何对象 |
| 跳过成功片 | `status.completedIndexes`（如 `0-2,5`）里的索引直接标 `已成功`，不补建 |
| 每片一个普通 Job | 缺几片就补几个**非 Indexed** Job（`completions=1`，不带原 `selector`/`completionMode`）；原 Job 永不修改、永不删除 |
| 沿用原 Pod 模板 | 复制原 `spec.template`，去掉控制器标签（`job-name`、`controller-uid` 及 `batch.kubernetes.io/` 前缀形式），并把 `JOB_COMPLETION_INDEX` 写成原分片号的**字面值**——容器无需 downward API 即可读到原分片号 |
| 同一 UID 同一片只落一个 Job | 补跑 Job 名 = 原 Job 名 + 分片索引 + 原 UID 哈希（`{name}-rr-{index}-{uid[:8]}`），确定性推出；并发提交、值班台重启、应答丢失后重试都落到同一个名字，创建撞名（409）时核对来源标签后收养 |
| 同名对象来源不符标冲突 | 撞名对象若不带本台的 `drain-console/origin-uid` / `origin-index` 标记，该片标 `名称冲突`，不覆盖、不收养，需人工处理 |
| 失败与待确认都说明原因 | API Server 给了明确答复的失败标 `创建失败`（附原因）；应答丢失（连接中断/残缺）标 `结果待确认`——因为对象可能已落库 |
| 再点补跑只补建缺的 | 每次补跑先重新对账：已成功、已有补跑 Job、冲突的片都跳过；`结果待确认` 的片会通过确定性名字的 409 核对确认，不会重复创建 |

补跑 Job 带标签 `drain-console/managed-by=shard-retry`、`drain-console/origin-uid`、
`drain-console/origin-index`，以及注解 `drain-console/origin-job`，方便在集群中
溯源。集群是唯一事实来源：页面每次打开都重新读取原 Job 与命名空间内 Job 列表
对账；值班台内存只保留最近一次补跑的解释性结果（失败原因、待确认），重启后
靠确定性命名与对账保证不重复创建。

### 分片状态含义

| 状态 | 含义 |
| --- | --- |
| 已成功 | 在原 Job 的 `completedIndexes` 中，跳过 |
| 待补建 | 缺片，尚未补建 |
| 本次新建 | 本次补跑创建的补跑 Job |
| 已有补跑 Job | 补跑 Job 已存在（此前创建、并发创建或应答丢失后收养） |
| 创建失败 | API Server 明确拒绝，附原因；可再次补跑 |
| 结果待确认 | 创建应答丢失，对象可能已落库；再次补跑按确定性名字核对，不会重复创建 |
| 名称冲突 | 同名对象来源不符（非本台为该片创建），未覆盖，需人工处理 |

## 启动（docker compose）

```bash
docker compose up --build
```

* 值班台：<http://localhost:8000>
* 演练控制台：<http://localhost:8080>

值班台在 compose 中通过 `DRAIN_KUBE_HOST=http://simulator:8080` 直连演练端，
无需 kubeconfig。

## 连接真实集群

程序支持三种模式，均通过环境变量配置：

```bash
# 集群内（ServiceAccount）
DRAIN_KUBE_MODE=in-cluster

# 运维机上的 kubeconfig
DRAIN_KUBE_MODE=kubeconfig DRAIN_KUBECONFIG=~/.kube/config DRAIN_KUBE_CONTEXT=prod

# 显式 API Server + Bearer Token
DRAIN_KUBE_MODE=host DRAIN_KUBE_HOST=https://10.0.0.1:6443 \
  DRAIN_KUBE_TOKEN_FILE=/var/run/secrets/token DRAIN_KUBE_CA_CERT=/etc/ca.crt
```

所需权限（ClusterRole）：

```yaml
rules:
  - apiGroups: [""]
    resources: ["nodes"]
    verbs: ["get", "list", "patch"]
  - apiGroups: [""]
    resources: ["pods"]
    verbs: ["get", "list"]
  - apiGroups: [""]
    resources: ["pods/eviction"]
    verbs: ["create"]
  - apiGroups: ["policy"]
    resources: ["poddisruptionbudgets"]
    verbs: ["get", "list"]
  - apiGroups: ["batch"]
    resources: ["jobs"]
    verbs: ["get", "list", "create"]
```

可选：`DRAIN_STATE_FILE=/data/rounds.json` 将轮次记录（封锁决定、已发出的
驱逐、状态行）落盘，进程重启后仍能“继续排空”。集群仍是唯一事实来源：续排
时一定会重新读取节点与 Pod。

## 本地开发

```bash
python3 -m pip install -r requirements.txt
python3 -m pip install -r tests/requirements-dev.txt   # pytest + httpx
python3 -m pytest
```

不装依赖直接跑演练端与值班台：

```bash
uvicorn simulator.main:app --port 8080
DRAIN_KUBE_HOST=http://127.0.0.1:8080 DRAIN_SIM_URL=http://127.0.0.1:8080 \
  uvicorn app.main:app --port 8000
```

## 页面状态含义

| 状态 | 含义 |
| --- | --- |
| 待驱逐 | 本轮尚未对其发出 Eviction |
| 待退出 | Eviction 已被接受，Pod 对象仍在（含删除中） |
| 已离开 | 重新读取后该 UID 已不在节点上 |
| 受预算阻挡 | API Server 以 429 拒绝，通常因 PDB；同轮其他 Pod 继续 |
| 留待续排 | 同名替代者或驱逐冲突，留给下一轮处理 |

“可下线”只在轮次页面显示，并且必须同时满足：节点不可调度、节点上已无普通
Pod。DaemonSet、静态 Pod 和已结束的 Pod 不计入。

## 目录

```
app/
  main.py      FastAPI 路由（表单 POST + redirect，刷新不会重复驱逐/补建）
  drain.py     排空轮次编排、状态机、复核逻辑
  retry.py     补跑缺片编排：校验、确定性命名、对账与补建
  kube.py      Kubernetes 客户端封装（封锁、列表、Eviction、PDB、Job）
  models.py    轮次、Pod 与分片状态模型
  store.py     可选的轮次落盘
  templates/   页面
simulator/
  main.py      本地 Kubernetes API 演练端 + 控制台（含预置失败 Indexed Job 与故障注入）
tests/         针对演练端的端到端测试
```

## 演练端：补跑缺片故障注入

演练端预置 `batch/nightly-etl`：Indexed、Failed 终态、8 片、`0-2,5` 已成功
（缺 3、4、6、7）。在值班台首页「补跑缺片」输入 `batch` / `nightly-etl` 即可
查看缺片并补跑。演练控制台的 Job 面板可按分片索引注入两类故障：

* **创建前失败**：该片的补跑 Job 创建返回 500，不落对象 → 值班台标 `创建失败`；
* **创建成功后丢应答**：对象真实落库，但 HTTP 应答被截断 → 值班台标
  `结果待确认`，再次补跑时按确定性名字核对收养（演练端日志会出现一次
  “Exception in ASGI application”，那是被故意丢弃的应答，属预期）。

故障在清除前持续生效；`POST /api/sim/reset` 或控制台「恢复初始状态」会一并
清除。

## 设计取舍

* **预算判定以 API Server 为准。** 页面展示的 PDB 数字仅供解释；是否放行由
  429 决定。这样多节点并行、多副本进程都不会超额。
* **UID 是对象身份。** 所有驱逐都带 UID 前置条件；同名重建不会被误驱逐。
* **复核是独立读。** “可下线”不依赖轮次内缓存，每次检查都重新读取节点与 Pod。
* **中断不清状态。** 中断只切换阶段；封锁和已发出的驱逐保留，续排时重新读取。
* **确定性命名承载幂等。** 补跑 Job 名由原 UID 与分片索引推出，因此“同一
  UID 的同一片只对应一个补跑 Job”不依赖任何本地状态；撞名时以来源标签裁决
  收养还是报冲突。
* **明确答复才算失败。** 只有 API Server 的应答（4xx/5xx）记为 `创建失败`；
  连接中断、应答残缺一律记 `结果待确认`，因为对端可能已落库。
