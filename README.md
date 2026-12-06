# 512e-on-4Kn 单盘写合并演练

旧虚拟机迁到 **4 KiB 物理扇区** 的盘后，仍沿用原来的 **512 字节逻辑扇区地址**。
本服务用 FastAPI + SQLite 模拟这块单盘的 512e 转换层：按逻辑扇区受理编号写请求，
由值班员逐轮推进合并落盘，可注入写盘失败，读取只见已落盘数据。

## 实现

### 几何与映射
- 逻辑扇区 512 B × 8 = 物理块 4 KiB；`lba → (block_no = lba // 8, offset = (lba % 8) * 512)`
- 单盘容量由 `DISK_BLOCKS` 控制（默认 64 块 = 512 个逻辑扇区 = 256 KiB）

### 数据模型（SQLite，`DB_PATH`，容器内 `/data/drill.db`）
| 表 | 内容 |
|---|---|
| `blocks` | 已落盘的 4 KiB 块镜像（唯一的"真实盘面"） |
| `writes` | 写请求：编号 `id`、lba、所属块、512 B 载荷、状态、`applied_round` |
| `rounds` | 轮次日志：物理写尝试次数、目标块、是否注入失败、成功与否、落盘的写编号 |
| `meta` | `current_round` |

### 核心语义
- **受理**：`POST /writes` 分配写编号，状态 `pending`；载荷给 `data_hex`（1024 个十六进制字符）或 `fill`（单字节填充，方便演练）。
- **推进**：`POST /rounds/advance` 每轮**最多一次整块物理写**。
  - 选块：默认取最老待写所在的块（可用 `block_no` 覆盖）；无待写则本轮空转。
  - 合并：同块全部待写**按受理顺序**做 read-modify-write，同 LBA 后受理者生效，**其余字节照旧**。
  - `{"idle": true}`：空等一轮（0 次物理写），等同块后续写请求攒批。
  - `{"fail": true}`：本轮写盘失败——块镜像不变、涉及请求保持 `pending`，后续轮次可继续。
- **读取**：`GET /sectors/{lba}` / `GET /blocks/{n}` 只查 `blocks` 表 → **只见已落盘数据**。
- **查询**：`GET /writes/{id}` 给出完成轮次 `applied_round`；`GET /rounds` 给出各轮 `physical_write_attempts`。

### 18 万笔同扇区积压 × 128 MiB 地址上限（本次修复）

现场把 **180 000 笔写全部受理到同一个逻辑扇区（lba 3，block 0）**，并把进程地址空间限制在
**128 MiB（`RLIMIT_AS=131072 KiB`）**。修复前 `POST /rounds/advance` 正常推进与 `{"fail": true}`
都返回 500，根因是推进时一次性 `fetchall()` 了该块全部待写的 `id, offset_bytes, data`——
18 万行各带 512 B 载荷，仅 Python 对象与 BLOB 就超过 100 MiB，在地址上限内触发
`MemoryError`（基线日志定位在 `app/main.py` 旧第 343 行）。失败路径的这条查询位于
`if req.fail` 分支之前，所以模拟失败同样炸在记账之前，失败轮根本没有写入 `rounds`。

修复（`app/main.py`，API 格式与 SQLite 卷结构不变）：

1. **合并改为集合式、有界内存**：一个 4 KiB 块只有 8 个 512 B 逻辑扇区，且每笔写都覆盖
   完整扇区，因此合并镜像只取决于每个 LBA **最后受理的那一笔**（`MAX(id)` 分组子查询回连
   取载荷），再在旧镜像上做 RMW；同 LBA 旧请求被覆盖、其余扇区保留原值，语义与原先逐笔
   顺序合并完全一致。合并路径的内存从 O(积压笔数 × 512 B) 降为 O(8 扇区)。
2. **回执批量生效**：`UPDATE writes SET status='applied', applied_round=?
   WHERE status='pending' AND block_no=?` 一条语句完成本块**全部**待写的回执——包括被
   更新覆盖的请求，不再逐行 UPDATE。
3. **编号全量、按受理顺序、只取 id 列**：`SELECT id ... ORDER BY id` 构建清单写入
   `rounds.applied_write_ids`（JSON 数组）；推进回包直接返回该有序清单，`GET /rounds/{n}`
   仍解析日志返回，两处格式与字段不变。18 万编号的 Python 整数清单约 6 MiB，响应体约
   1.15 MiB。
4. **失败路径轻量记账**：`fail=true` 时不再读取任何载荷/编号，只在同一事务内插入
   `physical_write_attempts=1, success=0, fail_injected=1, applied_write_ids=[]` 的轮次
   （沿用原失败轮格式）；盘面与待写队列原样保留，重启后可查到失败轮并续写。
5. **写查询不再拉载荷**：`POST /writes` 回读、`GET /writes`、`GET /writes/{id}` 改用
   `WRITE_COLUMNS` 只取回执列，避免大积压下列表接口同样触发内存爆炸。
6. **原子性不变**：盘面 `blocks` upsert、全部 `writes` 回执、`meta.current_round`、
   `rounds` 日志仍在同一个 SQLite 事务（`db()` 上下文，成功提交/异常回滚）内一起生效。

### API 一览
| 方法/路径 | 说明 |
|---|---|
| `POST /writes` | 受理一笔逻辑扇区写，返回编号 |
| `GET /writes` `GET /writes/{id}` | 列表 / 按编号查状态与完成轮次 |
| `POST /rounds/advance` | 推进一轮（`fail` / `idle` / `block_no` 可选） |
| `GET /rounds` `GET /rounds/{n}` | 各轮物理写尝试次数与结果 |
| `GET /sectors/{lba}` `GET /blocks/{n}` | 读已落盘数据（hex） |
| `GET /state` `POST /reset` `GET /healthz` | 盘面概览 / 清空重练 / 健康检查 |

## 运行

```bash
docker compose up --build      # http://localhost:8000/docs
```

本地开发（无 Docker 时）：

```bash
pip install -r requirements.txt
DB_PATH=./drill.db uvicorn app.main:app --port 8000
```

自动化端到端自测（仅标准库）：`BASE_URL=http://127.0.0.1:8000 python3 scripts/selftest.py`

18 万笔同扇区积压 + 128 MiB 地址上限的三幕演练（自动种卷、给服务子进程加 `RLIMIT_AS`、
覆盖正常推进 / 积压模拟失败 / 同卷重启续写，40 项断言）：

```bash
python3 scripts/backlog_drill.py            # 默认 N=180000, --as-mb 128, 端口 8131
# Docker 环境内对正在运行的 Compose 服务也可执行：
docker compose exec disk-drill python scripts/backlog_drill.py
```

手动复现限址条件（本机 uvicorn）：

```bash
ulimit -v 131072                            # 128 MiB 虚拟地址空间（单位 KiB）
DB_PATH=/data/drill.db uvicorn app.main:app --host 0.0.0.0 --port 8000
```

## 从 /docs 自测（先交一笔 → 推进一轮 → 同块再交一笔 → 失败后续写）

1. 打开 `http://localhost:8000/docs`，先 `POST /reset` 清场。
2. `POST /writes` → Try it out → `{"lba": 3, "fill": "aa"}` → 得编号 `id=1`（block 0）。
3. `GET /sectors/3` → 仍全 `00`：**待写对读取不可见**。
4. `POST /rounds/advance` → `{}` → 第 1 轮 `applied_write_ids=[1]`；再 `GET /sectors/3` → 全 `aa`。
5. `POST /writes` → `{"lba": 5, "fill": "bb"}` → `id=2`，同属 block 0。
6. `POST /rounds/advance` → `{"fail": true}` → 第 2 轮 `success=false`；`GET /sectors/3` 仍 `aa`、`GET /sectors/5` 仍 `00`、`GET /writes/2` 仍 `pending`。
7. `POST /rounds/advance` → `{}` → 第 3 轮 `applied_write_ids=[2]`；`GET /writes/2` → `applied_round=3`。
8. `GET /rounds` → 各轮 `physical_write_attempts` 为 `[1, 1, 1]`，第 2 轮 `fail_injected=true`。

## 实测结果（本次修复，Python 3.11.2 / FastAPI 0.165.1 / 钉版依赖）

本沙箱没有 Docker 二进制与守护进程、无 sudo 且禁止 unprivileged user namespace
（`unshare -Urn` → Operation not permitted），无法真实 `docker compose up --build`；
因此用与 `Dockerfile` 相同的钉版依赖和同一启动命令
（`python -m uvicorn app.main:app --host 0.0.0.0 --port 8000`）在本机等价实测，
并对 `docker-compose.yml` 做 YAML 解析、对 Dockerfile 的 `COPY` 源与 HEALTHCHECK
一行命令做了核对。所有压测服务器进程都施加了 `RLIMIT_AS=131072 KiB`。

**修复前复现（基线 `f16bedb` 的 `app/main.py`，180 000 笔 lba=3 待写卷，约 101 MiB）：**

- `POST /rounds/advance` `{}` → **HTTP 500**（约 0.23 s），服务端 Traceback 根因为
  `MemoryError`，定位在推进时的 `SELECT id, offset_bytes, data ... .fetchall()`；
  基线进程 `VmPeak` 正好顶到 131 072 kB 上限。
- `POST /rounds/advance` `{"fail": true}` → **同样 HTTP 500**（同一 `fetchall` 在失败
  分支之前执行）；异常回滚后 `rounds` 表 0 行、`current_round=0`、180 000 笔仍 pending、
  `blocks` 镜像不变——失败尝试未被记账。

**修复后核对（交付代码，逐项实跑）：**

- `scripts/selftest.py` **36/36 通过**（服务器同样在 128 MiB 地址上限下运行），覆盖
  待写不可见、同块按受理顺序合并（`aa→cc`）、其余字节照旧、注入失败后原块照读且请求
  保持待写、续写成功、空轮合并、按编号查完成轮次、各轮尝试次数 `[1,1,1,0,1,1]`、
  参数校验与越界（404/422/400）；其中第 2 轮失败后 `sectors/3` 保持 `aa…`、
  `sectors/5` 保持 `00…`，第 3 轮续写后 `writes/2.applied_round=3`，与 /docs 八步
  演练流程的断言一一对应。
- 新增 `scripts/backlog_drill.py` 对 180 000 笔同扇区积压三幕演练 **40/40 通过**
  （退出码 0，日志见本次运行记录）：
  - **正常推进（Act A）**：`POST /rounds/advance {}` → 201，约 **1.5 s**；回包
    `applied_write_ids` 长度 180 000 且**恰好等于 `[1,2,…,180000]`**（受理顺序全量）；
    `physical_write_attempts=1、block_no=0、success=true、pending_writes_after=0`。
    `GET /sectors/3` = 最后受理笔的 `7e…`（后受理生效）；预置的未写扇区
    sector 0/1/2 仍为 `01/02/03…`、sector 4 仍 `00…`（RMW 保留原值）；
    被覆盖的 `#1` 与最后一笔 `#180000` 均 `applied_round=1`；`GET /rounds/1`
    同样返回全序 18 万编号；直接打开 SQLite 卷核对 meta/rounds/writes/blocks 与
    HTTP 回包一致（盘面、回执、轮次日志同事务生效）。
  - **积压下模拟失败（Act B）**：`POST /rounds/advance {"fail": true}` → 201，约
    **0.2 s**；记录 `round_no=1、physical_write_attempts=1、block_no=0、
    fail_injected=true、success=false、applied_write_ids=[]、pending_writes_after=180000`；
    `sectors/3` 仍是旧镜像 `aa…`，`/state` 显示 block 0 待写 180 000，`writes/180000`
    仍 pending；停服后直查卷：失败轮已提交、`current_round=1`、队列与盘面照旧。
  - **原卷重启续写（Act C）**：用同一 `fail.db` 重新启动进程后，`GET /rounds/1`
    仍能查到那次失败轮（`success=false/fail_injected=true/attempts=1`），`/state`
    为 round 1、18 万待写；`POST /rounds/advance {}` → 第 2 轮 201，约 **1.5 s**，
    全量有序编号落账，sector 3 变 `7e…`、marker 扇区保留，`#1/#180000` 均
    `applied_round=2`；`GET /rounds` 为 `[失败轮 1, 成功轮 2]`，尝试次数
    `[1,1]`、结果 `[false,true]`；直查最终卷全部一致。
  - **内存实测**：压测服务子进程 `/proc/<pid>/status` 的 `VmPeak` 最大
    **118 676 kB**（< 131 072 kB 上限，余约 12 MiB 虚拟空间），`VmHWM` RSS 约
    **68.8 MiB**；失败轮峰值更低（`VmPeak≈107.8 MB`）。
- `/docs` 与 `/openapi.json` 均 200（11 个路径，`/rounds/advance` 仍为 201/422
  文档）；Dockerfile 的 HEALTHCHECK 一行 `urllib` 命令在本机实测退出 0；
  `docker-compose.yml` 可被 YAML 解析且端口/卷/环境与原格式一致。
- 上一轮已验证的重启持久化结论（同 SQLite 文件重启后 `current_round`、
  `applied_round`、落盘扇区保留）在本次 Act C 中以 18 万规模再次覆盖。

## 待补项

- **Compose 仍需在有 Docker 的环境复核**：本次交付沙箱无 `docker`/`docker-compose`
  二进制、无守护进程、无 sudo，且内核禁止非特权 user namespace，rootless Docker 也无法
  启动；`docker compose up --build` 未在本机真实运行。已做的核对：compose YAML 解析
  通过、`Dockerfile` 的 `COPY` 源与 HEALTHCHECK 命令实测有效、`requirements.txt` 钉版
  依赖在 Python 3.11 安装并运行成功（镜像基线为 `python:3.12-slim`，代码未用版本专有
  语法）。请在 Docker 主机执行 `docker compose up --build` 后打开
  `http://localhost:8000/docs` 按上一节的 8 步流程复核，并可
  `docker compose exec disk-drill python scripts/backlog_drill.py` 复现 18 万积压演练。
  若要让 Compose 自身复刻 128 MiB 地址上限，可在 `disk-drill` 服务加
  `ulimits: { as: 131072 }`（本次实测峰值 `VmPeak≈119 MiB`，留有余量；该改动未默认
  加入，以免与演练平台自身的限址方式冲突）。
- 故障注入仅支持"指定某轮失败"；未模拟随机故障、部分写（torn write）、物理块写原子性差异。
- 单盘固定几何（4 KiB/512 B、64 块）；不支持多盘、4Kn 原生模式或动态扩容。
- 无认证与多值班员并发协商（仅进程内互斥锁；Compose 默认单 worker）；无审计日志、指标导出。
- 未做崩溃一致性演练（如写盘中途进程崩溃后 WAL 恢复行为的断言）。
- 测试为脚本化 e2e（`scripts/selftest.py` 36 项、`scripts/backlog_drill.py` 40 项），
  未补 pytest 单元测试与 CI；`backlog_drill.py` 会自行种卷并拉起/重启服务，适合作为
  限址回归，但尚未接入自动化流水线。
