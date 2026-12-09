# SQLite WAL 去重压缩服务（wal-compactor）

外业巡检设备停机后，站点把一轮 SQLite WAL 传回中心。本服务接收单轮 WAL
（页长 4 KiB，亦兼容 SQLite 允许的其他页长），对**每笔已提交事务**只保留
同一数据库页的**最终帧**，产出：

1. **压缩后的标准 SQLite WAL**——同样的 32 字节日志头（魔数、版本、页长、
   检查点序号、盐值原样保留），帧校验链按 SQLite 规则**重新计算**，成品可
   被 SQLite 正常恢复；
2. **原、新提交帧号对照表**（JSON + CSV）——每笔事务的原提交帧号 ↔ 新
   提交帧号，以及逐帧的新帧号 → 原帧号映射。

配合原检查点主库，成品 WAL 在**任一对应提交处**恢复出的数据库页内容与
库页数与原日志完全一致（测试中用 SQLite 真实恢复逐提交比对验证）。

## 快速启动

```bash
docker compose up --build        # 监听 8080,容器内存硬限制 128 MiB(禁 swap)
```

无 Docker 时也可直接运行（仅依赖 Python 3.9+ 标准库）：

```bash
python3 app/server.py            # DATA_DIR/PORT/MAX_UPLOAD_BYTES 环境变量可配
```

## API

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/v1/wal` | 上传一轮 WAL（裸字节流或 multipart 的 `file` 字段），返回报告 |
| GET | `/v1/wal` | 任务列表 |
| GET | `/v1/wal/{id}` | 任务报告（JSON） |
| GET | `/v1/wal/{id}/wal` | 下载压缩后的标准 SQLite WAL |
| GET | `/v1/wal/{id}/mapping` | 下载对照表（JSON，含提交帧对照 + 逐帧映射） |
| GET | `/v1/wal/{id}/mapping.csv` | 下载提交帧号对照表（CSV） |
| GET | `/healthz` | 健康检查 |

```bash
# 上传(裸字节流)
curl -sS -X POST --data-binary @device.wal -H 'Content-Type: application/octet-stream' \
     http://localhost:8080/v1/wal | tee report.json

# 或 multipart 表单
curl -sS -F file=@device.wal http://localhost:8080/v1/wal

# 下载成品与对照表
JOB=$(python3 -c "import json;print(json.load(open('report.json'))['job_id'])")
curl -sSLO http://localhost:8080/v1/wal/$JOB/wal
curl -sSLO http://localhost:8080/v1/wal/$JOB/mapping
curl -sSLO http://localhost:8080/v1/wal/$JOB/mapping.csv
```

- **日志头无效**（魔数/版本/页长/头校验和错误，或不足 32 字节）→
  `400 invalid_wal_header`，**拒收**，不落任何归档。
- 头有效但中途出现**截断、帧校验失败（校验和/盐值/页号）或未提交尾部**→
  `201`，`result=partial_archive`：只归档从头连续有效的完整事务，报告中
  给出停止位置、原因和最后有效提交。

## 报告字段（POST 响应 / `GET /v1/wal/{id}`）

```jsonc
{
  "result": "ok | partial_archive",
  "original":  { "size_bytes": 270008352, "sha256": "…" },   // 原日志大小/指纹
  "compacted": { "size_bytes": 164800032, "sha256": "…" },   // 新日志大小/指纹
  "counts": {
    "transactions_committed": 1,
    "frames_valid_read": 65536,
    "frames_kept": 40000,
    "duplicate_frames_dropped": 25536,     // 同事务同页被覆盖的帧
    "uncommitted_frames_dropped": 0        // 未提交尾部丢弃的帧
  },
  "stop": {
    "reason": "ok | uncommitted_tail | truncated_frame | checksum_mismatch | salt_mismatch | invalid_page_number",
    "frame": 65537,                        // 停止处帧号(原日志,1 起;EOF 时为 null)
    "byte_offset": 270008352,              // 停止处字节偏移
    "archived_through_frame": 65536,       // 已归档到的原提交帧
    "archived_through_offset": 270008352
  },
  "last_valid_commit": { "original_frame": 65536, "new_frame": 40000,
                         "db_size_pages": 40001 },
  "disk": { "peak_temp_bytes": 0 },        // 生成期间额外暂存占盘峰值
  "downloads": { "wal": "…", "mapping_json": "…", "mapping_csv": "…" }
}
```

帧号约定：1 起，帧 N 的起始偏移 = `32 + (N-1) * (24 + 页长)`。

## 对照表

- JSON（`mapping`）：`commits[]` 给出每笔事务的原/新事务首帧、**原/新提交
  帧号**、提交时库页数；`frames[]` 给出每个保留帧的新帧号 → 原帧号 → 页号、
  是否提交帧。
- CSV（`mapping.csv`）：`tx,original_tx_first_frame,original_commit_frame,
  new_tx_first_frame,new_commit_frame,db_size_pages`。

## 正确性要点

- SQLite 恢复时同页后帧覆盖先帧，读者只见最近提交点之前的帧。因此同事务内
  只保留同页最终帧、且保留提交帧的 `nTruncate`（库页数），任一提交处恢复
  出的页内容与库页数不变。
- 删帧会改变累计校验链，成品 WAL 的帧校验和从头**逐帧重算**；日志头逐字节
  保留（盐值、检查点序号不变），仍是同一日志世代的标准 SQLite WAL。
- 去重**不跨事务**，保证每个中间提交点都可独立恢复。
- 原件上传后即置为只读（`chmod 444`），处理全程只读不写。

## 资源指标（128 MiB 容器，内存上界与全轮提交数无关）

引擎是**流式两遍扫描 + 事务内按需重读**，不持有任何按全轮提交数增长的
数组或索引：

- **第一遍**顺序校验整条日志（魔数/页长/盐值/累计校验链/页号/截断）。
  对当前未提交事务只维护一个"页号集合"（扫描期）/ "页号 → 最后帧号"
  映射（第二遍），其大小只与**最大单笔事务触及的不同页数**成正比；
  每笔提交的 JSON/CSV 对照行在提交瞬间即时流式写出，随即丢弃该事务的
  状态。
- **第二遍**产出成品：
  - 若已归档前缀中没有任何事务内同页覆盖（典型工况即"数百万笔单页提交"，
    每事务只有 1 帧），成品 WAL 就是原日志**已提交前缀的逐字节拷贝**
    （1 MiB 大块顺序复制，帧校验链原样有效）；随后只扫 24 字节帧头、
    跳过页数据，流式写出帧映射；
  - 若存在事务内去重，则逐事务先扫 24 字节帧头建立"页号 → 最后帧号"，
    再 `seek` 回事务起点重读该区间，只拷贝每页最后一帧并从头重算累计
    校验链。
- 归档全程**只读原日志**，不创建任何临时/溢写文件，故
  `disk.peak_temp_bytes = 0`（报告字段如实给出；额外暂存峰值为 0）。

因此，在单笔事务规模固定时，工作内存具有与整轮提交总数无关的上界。
两个验收量级都以 `RLIMIT_AS=128MiB` 子进程运行 `compact_wal`
（与容器 `mem_limit: 128m` + `memswap_limit: 128m` 同量级）：

| 工况 | 页长 | 日志规模 | 成品 | 峰值 RSS |
|---|---|---|---|---|
| 单一大事务（`test_huge_transaction_memory_bound`） | 4 KiB | 65536 帧 / 270,008,352 B；40000 不同页、25536 重复帧 | 40000 帧 / 164,800,032 B | 19,492 KiB（128 MiB RLIMIT_AS 子进程实测） |
| 数百万笔**单页提交**（巡检掉电目标工况） | 512 B | **7,600,000** 笔提交 / **4,073,600,032 B** | 7,600,000 帧 / 4,073,600,032 B（无去重，逐字节同原件） | **13,860 KiB ≈ 13.5 MiB**（同一限制下实测，与 20 万笔时的 15 MiB 持平） |

旧实现的四个全局 `array("I")`（保留帧号 + 每笔提交的原/新提交帧号与
库页数）按全轮提交数累积：760 万笔 × 4 个数组 × 4 B ≈ **122 MiB**，
叠加解释器后在 128 MiB 限制下直接 `MemoryError`（容器内则被 cgroup
OOM 杀掉），`POST /v1/wal` 拿不到成品；重构后同一轮日志在限制内一次
归档成功。回归测试 `tests/test_scale_commits.py` 以 20 万笔 512 B 单页
提交在 128 MiB 地址空间限制下守护该性质。

在完整 760 万笔成品上，按 `mapping.csv` 抽取第 1、100 万、380 万与**末笔
（760 万）**提交，分别用原检查点主库 + 原日志/成品 WAL 截断到对应提交帧，
经 SQLite 3.40 真实恢复并 `wal_checkpoint(TRUNCATE)`：库页数均为 262、
恢复出的库页内容逐字节一致（末笔两侧各重放 760 万帧）。

## 测试

```bash
python3 -m unittest discover -s tests -v          # 全部测试(含 256 MiB 大事务与 20 万笔提交用例)
WALCOMPACT_SKIP_BIG=1 python3 -m unittest discover -s tests -v   # 跳过大事务用例
```

覆盖：去重正确性、逐提交恢复等价（用 SQLite 真实恢复原始/压缩 WAL 逐字节
比对页内容与库页数）、无效日志头拒收、截断/校验失败/盐值不符/页号 0/未提交
尾部的停止位置与原因、原件哈希不变、API 全链路（raw 与 multipart 上传、
四类下载、400/404）、128 MiB 内存限制下的 256 MiB 单事务，以及
`tests/test_scale_commits.py` 对"数十万笔 512 B 单页提交、内存上界与提交
总数无关"的回归守护（760 万笔的完整验收见下方实测表）。

## 目录

```
app/walcompact.py   # 核心引擎(纯标准库,可独立 CLI: python3 app/walcompact.py in.wal out.wal map.json --csv map.csv)
app/server.py       # HTTP API(纯标准库)
tests/              # 单元/端到端测试、合成 WAL 生成器、恢复等价校验器
Dockerfile  docker-compose.yml  .dockerignore
```
