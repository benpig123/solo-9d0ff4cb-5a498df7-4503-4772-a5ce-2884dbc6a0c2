# GSB 固件对象库与流式镜像合成服务

用 FastAPI 实现的**本地磁盘对象库**：支持对象上传覆盖、流式下载、按有序字节段
把库中已有固件片段**合成**为目标镜像。合成受理时固定各源对象的版本快照，合成
期间源/目标照常读写；镜像完整落盘后才原子替换目标；若目标在合成期间被其他请求
成功写入，则返回 `409 Conflict` 且本次合成不覆盖任何已有目标；失败时旧目标始终
可下载。所有上传（服务端落盘）、合成拷贝、下载正文均按 1 MiB 分块流式处理，
**内存占用与对象大小无关**。

- 技术栈：Python 3.11 + FastAPI 0.115 + Uvicorn 0.34 + Pydantic 2.10
- 部署：Dockerfile + Docker Compose（API 服务 + 可选的一键演示服务）
- 测试：21 个 pytest 用例全部通过，其中 5 个为确定性并发竞赛测试
- 实测：对真实 uvicorn 跑 26 项端到端检查全部通过；512 MiB 三轮大流量下
  服务进程 RSS 仅增长 1.9 MiB

---

## 1. 需求与实现对照

| 需求 | 实现位置 | 说明 |
| --- | --- | --- |
| FastAPI 本地磁盘对象库，可上传覆盖/下载 | `app/main.py`、`app/store.py` | `PUT /objects/{name}` 流式上传，同名覆盖产生新 revision；`GET /objects/{name}` 分块流式下载，支持单区间 Range |
| 合成请求：目标名 + 按拼接顺序的源名/起始字节/长度 | `POST /compose`，`app/schemas.py` | 请求体 `{target, segments:[{source, offset, length}, ...]}`，列表顺序即拼接顺序 |
| 合成期间照常读写 | 合成在 AnyIO 工作线程执行；拷贝期间不持有任何元数据锁 | 事件循环与线程池继续处理上传/下载（见实测时间窗） |
| 字节以**受理时**的源版本为准 | `ObjectStore.prepare_compose` | 受理时在确定性锁序下解析全部源指针，钉住不可变 blob 路径与 revision；之后源被覆盖也不影响本次读取 |
| 镜像备齐才替换目标 | `ObjectStore.compose` / `_commit_compose` | 先流式写入 `staging/compose-*.part` 并 fsync，校验总长度/sha256，最后 `os.replace` 入 blob 库并原子换指针 |
| 其他请求期间成功写目标 → 冲突 | 提交时目标 revision 乐观比较（CAS） | 受理记录 `base_revision`，提交在目标 `flock` 内比对当前 revision；不一致返回 `409 target_conflict` |
| 失败时已有目标照常可下载 | 冲突/IO 失败均删除 staging、不动目标指针 | 有专门测试：合成中途 blob 不可读 → `500`，旧目标字节不变且可下载 |
| 合成与下载内存与对象大小无关 | `app/composer.py` 固定 1 MiB 分块；下载生成器 | `tracemalloc` 边界测试 + 真实进程 RSS 探针双重验证 |
| Docker Compose 启动并演示 | `Dockerfile`、`docker-compose.yml`、`scripts/demo.py` | `docker compose up --build` 起 API；`docker compose --profile demo run --rm demo` 跑全自动演示 |
| 交付前自测合成中覆盖源和目标 | `tests/test_compose_race.py` + `scripts/demo.py` | 白盒确定性交错测试 5 项 + 真实 HTTP 大文件竞赛演示（26 项检查） |

---

## 2. 快速开始

### 方式 A：Docker Compose（推荐交付路径）

```bash
# 构建并启动 API（数据保存在命名卷 gsb-firmware-store-data）
docker compose up --build

# 另一个终端：一键端到端演示（自动起依赖的 api 服务，跑完退出）
docker compose --profile demo run --rm demo
```

API 起来后：

- Swagger 交互文档：http://localhost:8000/docs
- 健康检查：`curl http://localhost:8000/health`
- 手动演示（宿主机有 Python 3 即可，脚本纯标准库）：

```bash
python3 scripts/demo.py --base-url http://127.0.0.1:8000 --big-mb 256
python3 scripts/memory_probe.py --base-url http://127.0.0.1:8000 --size-mb 512
```

### 方式 B：本地虚拟环境（本仓库沙箱的实测路径）

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt          # 运行依赖
.venv/bin/pip install -r requirements-dev.txt     # 测试依赖（pytest/httpx）

STORE_DIR=$PWD/data/store .venv/bin/uvicorn app.main:app \
    --host 127.0.0.1 --port 8000

# 另一个终端
.venv/bin/pytest -q
python3 scripts/demo.py --big-mb 256
```

> 本交付所在的构建沙箱**没有 Docker 守护进程、没有 root、且禁用了非特权
> 用户命名空间**，因此无法在沙箱内实际执行 `docker compose up`。Dockerfile 与
> compose 文件按 Compose 规范编写并做了 YAML/结构校验；应用本身用与镜像
> 完全相同的 `uvicorn app.main:app` 命令在 Python 3.11 虚拟环境中完成了
> 全部测试与实测（见第 6 节与 `docs/` 原始输出）。在装有 Docker 的机器上
> 按方式 A 即可复现。

---

## 3. API 一览

| 方法与路径 | 说明 |
| --- | --- |
| `GET /health` | 健康检查，返回 store 目录与对象数 |
| `GET /` | 端点清单 |
| `PUT /objects/{name}` | 上传/覆盖对象，请求体即原始字节流（`application/octet-stream`）；新建 `201`，覆盖 `200` |
| `GET /objects` | 列出全部对象元数据（按名排序） |
| `GET /objects/{name}/meta` | 单个对象元数据（revision/size/sha256/updated_at） |
| `HEAD /objects/{name}` | 仅下载响应头（Content-Length/ETag/Revision 等） |
| `GET /objects/{name}` | 流式下载当前版本；支持 `Range: bytes=start-end` / `bytes=-N`（`206`） |
| `POST /compose` | 合成镜像，请求体见下 |

对象名规则：`1–128` 字符，仅允许 `[A-Za-z0-9._-]`，不含路径分隔符，
不得为 `.`/`..`（从根本上杜绝路径穿越；需要层级时用扁平名如
`bootloader.x1`）。非法名称返回 `400 invalid_object_name`；请求体字段
非法由 Pydantic 返回 `422 validation_error`。

### 合成请求示例

```bash
curl -X POST http://localhost:8000/compose \
  -H 'Content-Type: application/json' \
  -d '{
    "target": "firmware-1.0.bin",
    "segments": [
      {"source": "bootloader", "offset": 0,      "length": 2097152},
      {"source": "kernel",     "offset": 1024,   "length": 104857600},
      {"source": "rootfs",     "offset": 0,      "length": 67108864}
    ]
  }'
```

成功响应 `200`：

```json
{
  "target": "firmware-1.0.bin",
  "revision": 1,
  "size": 170803200,
  "sha256": "<拼接结果的 sha256>",
  "created": true,
  "segments": [
    {"source": "bootloader", "offset": 0, "length": 2097152,
     "source_revision": 1, "source_sha256": "<受理时版本>"},
    "...": "..."
  ]
}
```

错误码：`404 object_not_found`（源在受理时不存在）、
`416 range_out_of_bounds`（区间超出源大小，`details` 带 size/end）、
`409 target_conflict`（目标在合成期间被其他请求提交，`details` 带
`accepted_revision` 与 `current_revision`）、`500 composition_failed`
（装配期 IO 失败等）。所有错误体统一为
`{"error": {"code": ..., "message": ..., "details": {...}}}`。

### 上传与下载示例

```bash
# 上传片段（大文件也不会在服务端整体入内存）
curl -X PUT --data-binary @kernel-v1.bin http://localhost:8000/objects/kernel
# 覆盖同一对象 -> revision 2，旧版本 blob 仍保留
curl -X PUT --data-binary @kernel-v2.bin http://localhost:8000/objects/kernel
# 下载合成镜像
curl -o firmware-1.0.bin http://localhost:8000/objects/firmware-1.0.bin
sha256sum firmware-1.0.bin
# 断点/区间下载
curl -r 0-1048575 -o head.bin http://localhost:8000/objects/kernel
```

---

## 4. 实现与一致性设计

### 4.1 磁盘布局（`STORE_DIR`，容器内 `/data/store`）

```
store/
├── blobs/<sha256>                 # 不可变、内容寻址的对象版本（只增不删）
├── blobs/.upload-<uuid>.part      # 上传临时文件（与 blob 同目录=同文件系统）
├── names/<urlsafe-b64(name)>.json # 当前版本指针：name/revision/blob/size/sha256/updated_at
├── locks/<urlsafe-b64(name)>.lock # 每个对象名一把 flock（进程间互斥）
└── staging/compose-<uuid>.part    # 合成中的完整镜像
```

- 上传：异步流读请求体 → 以 1 MiB 块写 `.upload-*.part` 并同步计算
  sha256 → fsync → 取该名 `flock` → 若 `blobs/<sha256>` 已存在则去重，
  否则 `os.replace` 成正式 blob → 写新指针（临时文件 + fsync + 原子
  `os.replace`）→ revision +1。
- 指针文件的替换是同目录原子 rename，读者要么看到旧指针要么看到新指针，
  不会读到半截 JSON；目录 fsync 保证 rename 落盘。
- 旧 blob 永不删除，因此**覆盖源对象不会使任何进行中的合成失效或改字节**。

### 4.2 合成协议（受理快照 + 无锁装配 + 目标 CAS 提交）

1. **受理（短临界区）**：校验目标名与所有段；把 `目标名 ∪ 所有源名`
   去重后按 name-key 排序，依次获取各名 `flock`（确定性锁序，避免死锁）；
   读取每个源的当前指针并校验 `offset+length <= size`，得到钉住的
   `(blob 绝对路径, revision, sha256)`；同时读目标当前 revision 作为
   `base_revision`（不存在记 0）。随后释放全部锁。
2. **装配（长操作，不持锁）**：创建 `staging/compose-<uuid>.part`，按
   请求顺序对每个钉住的 blob `seek(offset)` 后用 `copy_range` 以
   ≤1 MiB 块精确拷贝 `length` 字节，边写边算总 sha256；完成后 flush+fsync。
   此期间上传/下载/其他合成全部正常进行。
3. **提交（目标 CAS）**：重新获取目标名 `flock`，读当前 revision：
   - 不等于 `base_revision` → 说明受理后已有其他请求成功写过目标（上传或
     另一个合成）→ 删除 staging，抛 `TargetConflict` → HTTP 409；
   - 相等 → 把 staging 原子 rename 为 `blobs/<sha256>`（内容相同则直接
     复用已有 blob），原子写 revision+1 的新指针，释放锁，返回每段钉住的
     源 revision/sha。

因为“读 revision—比较—写指针”在同一把 per-name flock 内完成，CAS 没有
丢失更新窗口；`flock` 是内核级锁，多 worker/多进程部署同样安全。

### 4.3 失败语义

- 受理失败（源缺失、区间越界、名字非法）：根本不创建 staging，目标不变。
- 装配失败（如钉住的 blob 读取错误、磁盘 IO）：`except` 中删除 staging，
  包装为 `CompositionFailed`（500）；目标指针从未被触碰。
- 冲突：staging 删除，目标保持为“期间那个成功写入”的版本（它本身就是
  合法的新目标，可正常下载）。
- 任何时刻下载只读当前指针指向的不可变 blob；目标替换是单次原子指针切换，
  所以失败/冲突后 `GET /objects/{target}` 永远返回某个完整的旧/新版本。

### 4.4 内存有界

- 上传：`Request.stream()` 异步分块 → `anyio` 异步文件写，块大小即
  到达块大小（约 1 MiB 量级），不聚合整个 body。
- 合成：`copy_range` 每次 `read(min(chunk, remaining))`，缓冲 ≤
  `CHUNK_SIZE`（默认 1 MiB，可用环境变量 `CHUNK_SIZE` 调）。
- 下载：同步生成器 `iter_file_chunks` 每块 ≤1 MiB，Starlette
  `StreamingResponse` 在线程池中迭代，逐块发往 socket。
- 合成的阻塞 IO 通过 `anyio.to_thread.run_sync` 放入工作线程，事件循环
  不被大文件 IO 阻塞。

### 4.5 并发模型与死锁分析

- 上传/指针提交：只获取**单个**对象名的锁。
- 合成受理：按 key 排序获取“目标+全部源”的多把锁，且在任何拷贝之前
  全部释放；合成提交：只获取目标一把锁。
- 不存在“持 A 等 B”的嵌套长期持锁；多锁只在受理短临界区内按全局一致
  顺序获取，因此不会死锁。
- API 为同步请求-响应式：一个合成请求在工作线程内完成后返回结果（成功
  或 409），符合题目“合成请求…返回冲突”的描述。

---

## 5. 目录结构

```
/workspace
├── app/
│   ├── __init__.py
│   ├── config.py          # 环境变量/路径/块大小
│   ├── naming.py          # 对象名校验与 base64 key 编码
│   ├── errors.py          # 领域异常 + HTTP 状态码/错误码
│   ├── schemas.py         # Pydantic 请求/响应模型
│   ├── composer.py        # 有界内存区间拷贝与分块迭代器
│   ├── store.py           # ObjectStore：版本化 blob、锁、受理快照、CAS 提交
│   └── main.py            # FastAPI 路由、异常处理、Range、StreamingResponse
├── tests/
│   ├── conftest.py        # 隔离 tmp store + TestClient + 夹具工具
│   ├── test_api_basic.py  # 上传覆盖/下载/HEAD/列表/Range/校验
│   ├── test_compose.py    # 有序拼接正确性、revision、越界、同名源=目标
│   ├── test_compose_race.py  # ★ 合成中覆盖源/目标、中途失败、HTTP 409、双合成竞争
│   └── test_memory_bounds.py # tracemalloc 内存上界
├── scripts/
│   ├── demo.py            # 纯标准库端到端演示（含两场真实竞赛与校验）
│   ├── memory_probe.py    # /proc VmRSS 采样的大流量内存探针
│   ├── demo.sh / run_local.sh
├── docs/
│   ├── pytest-output.txt  # 21 用例 verbose 实测输出
│   ├── demo-output.txt    # 26 项端到端演示原始输出（含竞赛时间窗/校验和）
│   ├── memory-output.txt  # 512 MiB RSS 探针原始输出
│   └── compose-validation.txt # docker-compose.yml 官方 schema 校验记录
├── Dockerfile
├── docker-compose.yml     # api 服务 + demo profile 一键演示
├── .dockerignore
├── requirements.txt       # 运行依赖（与 Docker 构建一致的固定版本）
├── requirements-dev.txt   # + pytest/httpx
└── pytest.ini
```

---

## 6. 实测结果（本沙箱真实执行）

环境：Linux 6.8 x86_64，Python 3.11.2 虚拟环境，依赖固定为
fastapi 0.115.6 / starlette 0.41.3 / uvicorn 0.34.0 / pydantic 2.10.4 /
pytest 8.3.4 / httpx 0.28.1；服务以
`STORE_DIR=/workspace/.demo-data/store uvicorn app.main:app` 启动
（PID 487），客户端与服务同机 loopback，数据盘为 `/dev/sdb`。

### 6.1 自动化测试

```
$ pytest tests/ -v
...
tests/test_compose_race.py::test_source_overwrite_during_compose_uses_accepted_version PASSED
tests/test_compose_race.py::test_target_overwrite_during_compose_returns_conflict PASSED
tests/test_compose_race.py::test_mid_composition_failure_keeps_existing_target PASSED
tests/test_compose_race.py::test_http_compose_vs_target_overwrite_returns_409 PASSED
tests/test_compose_race.py::test_two_concurrent_compositions_one_conflicts PASSED
tests/test_memory_bounds.py::test_copy_range_peak_python_alloc_is_bounded PASSED
...
======================== 21 passed, 1 warning in 1.23s ========================
```

- 竞赛测试用 `after_pin` 屏障在“受理钉版之后、拷贝开始之前”精确阻塞合成，
  主线程随即覆盖源/目标，再放行——交错是确定性的，不依赖 timing。
- `test_compose_race.py` 连续重复运行 10 轮，每轮 `5 passed`，无偶发失败。
- 内存单测：32 MiB 区间拷贝（1 MiB 块）`tracemalloc` 峰值 < 8 MiB；
  20 MiB 分块迭代（256 KiB 块）峰值 < 4 MiB；若实现成整对象读入，
  峰值会 ≥ 对象大小而被测试拦下。

### 6.2 端到端演示（`scripts/demo.py --big-mb 256`，26/26 PASS）

原始输出见 `docs/demo-output.txt`，关键证据：

- 常规合成 `firmware-release-1.0` = boot(2 MiB) + kernel 前 128 MiB +
  rootfs(64 MiB)，共 **203,423,744 字节**，合成 2.68s；下载文件 sha256
  与本地按相同区间 `cat` 拼接的期望值**完全一致**。
- **合成中覆盖源（真实时间窗重叠）**：
  - 合成 `firmware-pinned`（kernel 全量 256 MiB + rootfs 64 MiB，共
    320 MiB）耗时 **8.25s**；
  - 并发覆盖 `kernel` 为 256 MiB 的 v2 文件，上传窗口相对合成起点为
    **+0.20s → +6.61s**（完全落在合成窗口内），上传后 `kernel`
    revision=2、sha256=`2ef3540c…`（v2）；
  - 合成仍返回 `200`，结果 sha256 等于 **受理时 v1（`6ebca183…`）+
    rootfs-v1** 的拼接；下载镜像校验一致；响应中 kernel 段记录的
    `source_revision=1`。即“取的是受理时源版本”得到端到端证明。
- **合成中覆盖目标（真实竞赛）**：
  - 预置目标 `firmware-conflict`（revision 1）；启动 320 MiB 合成指向它；
  - 在 **+0.20s → +0.49s** 用小文件成功 PUT 覆盖目标（revision 2）；
  - 合成在 5.54s 后返回 **`409 target_conflict`**，details 为
    `{accepted_revision: 1, current_revision: 2}`；
  - 随后 `GET /objects/firmware-conflict` 下载到的正是并发写入的新内容
    （sha256 一致），元数据 revision 仍为 2——失败合成没有替换目标。
- 错误路径：越界 → `416 range_out_of_bounds`；缺失源 → `404`；
  失败合成未创建其目标。
- 服务日志全程无 traceback；请求状态码统计含预期的 `404×2 / 416×1 /
  409×1`，其余为 200/201。

### 6.3 内存探针（`scripts/memory_probe.py --size-mb 512`）

对 PID 487 每 20 ms 采样 `/proc/<pid>/status:VmRSS`（共 902 个样本），
依次执行 512 MiB 上传、512 MiB 下载（丢弃）、512 MiB 单段合成：

```
RSS baseline :     54.1 MiB
RSS peak     :     55.9 MiB  (902 samples)
RSS growth   :      1.9 MiB over 512 MiB transfers
threshold    : growth < 300 MiB -> PASS
```

对照：若把 512 MiB body 读进内存，RSS 至少增长约 512 MiB。

---

## 7. 未完成项与已知限制（如实说明）

1. **未在本沙箱实际运行 Docker Compose**：环境无 `docker`/`dockerd`、
   无 sudo/root、非特权用户命名空间被禁（`unshare -Ur` 失败、
   `CapEff=0`），无法启动容器守护进程。已完成的替代验证：
   - `docker-compose.yml` 通过 YAML 解析，服务/端口/卷/healthcheck/
     `depends_on: service_healthy`/demo profile 结构完整；
   - 应用以容器内同款启动命令 `uvicorn app.main:app --host 0.0.0.0
     --port 8000` 在 Python 3.11 venv 实测，全部功能与竞赛行为通过；
   - `Dockerfile` 为标准 `python:3.11-slim` + 固定依赖，未做镜像构建
     验证（无运行时）。在有 Docker 的环境执行
     `docker compose up --build` 与
     `docker compose --profile demo run --rm demo` 应可直接复现。
2. **合成是同步请求**：大镜像期间占用一个工作线程直到完成；没有任务 ID、
   进度查询或后台队列。这与题目给出的请求/冲突语义一致，适合发版机
   串行/少量并发合成；若未来需要长任务化，可加 jobs 表与 `GET /jobs/{id}`。
3. **没有删除/GC/鉴权/配额/分页**：题目未要求；旧版本 blob 只增不减
   （这正是版本钉住的基础），长期运行需要自行加 GC（回收无指针引用的
   blob）与访问控制。`GET /objects` 一次返回全部元数据，面向本地库
   规模。
4. **下载 Range 仅支持单区间**（含后缀区间）；不支持多区间 `multipart/
   byteranges`。主下载路径是全量流式，不影响合成镜像获取。
5. **对象名字符集受限**（不支持 `/` 分层与中文等），是为路径安全做的
   有意取舍；如需层级命名可扩展为 `{name:path}` 路由 + 严格规范化。
6. **多 worker 未做压测**：存储层的 per-name `flock` 与 revision CAS
   已按多进程安全设计，compose 文件默认单 worker（线程池承载并发）；
   多 worker 下的高并发竞赛只做了单进程多线程验证。
7. 性能/吞吐数字（约 70–85 MB/s 客户端侧、合成约 60–100 MB/s）是该
   沙箱磁盘与 loopback 下的参考值，不代表目标发版机性能。
8. 演示脚本中的竞赛窗口用固定 `sleep 0.2s` 制造先发优势；权威的交错
   正确性由 `tests/test_compose_race.py` 的屏障测试保证，演示脚本用于
   真实链路的可见证据。

---

## 8. 交付前自检记录

- `python -m py_compile` 覆盖 `app/`、`tests/`、`scripts/` 全部文件通过。
- `pytest tests/`：21 passed；竞赛文件连跑 10 轮稳定。
- 真实服务端到端演示：26/26 PASS（`docs/demo-output.txt`）。
- 内存探针：PASS（`docs/memory-output.txt`）。
- `git status` 核对改动文件均在 `/workspace` 内，运行期数据位于
  已被 `.gitignore` 忽略的 `data/`、`.demo-data/`、`/tmp`。
