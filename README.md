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

## 资源指标（128 MiB 容器 vs 256 MiB 单事务）

算法为**两遍顺序流式扫描**：第一遍校验并记录"页号 → 最后帧号"（内存只与
最大事务的**不同页数**成正比，256 MiB 事务 ≈ 4 万条 ≈ 几 MiB）；第二遍顺序
拷贝保留帧并重算校验链。**不创建任何临时/溢写文件**，故
`peak_temp_bytes = 0`。

实测（`tests/test_walcompact.py::test_huge_transaction_memory_bound`，
在 128 MiB 地址空间限制下运行）：单事务 65536 帧 / 270,008,352 字节的 WAL
→ 40000 帧 / 164,800,032 字节，**峰值 RSS ≈ 18.5 MiB**，耗时 ≈ 19 s。

## 测试

```bash
python3 -m unittest discover -s tests -v          # 全部测试(含 256 MiB 大事务用例)
WALCOMPACT_SKIP_BIG=1 python3 -m unittest discover -s tests -v   # 跳过大事务用例
```

覆盖：去重正确性、逐提交恢复等价（用 SQLite 真实恢复原始/压缩 WAL 逐字节
比对页内容与库页数）、无效日志头拒收、截断/校验失败/盐值不符/页号 0/未提交
尾部的停止位置与原因、原件哈希不变、API 全链路（raw 与 multipart 上传、
四类下载、400/404）、128 MiB 内存限制下的 256 MiB 单事务。

## 目录

```
app/walcompact.py   # 核心引擎(纯标准库,可独立 CLI: python3 app/walcompact.py in.wal out.wal map.json --csv map.csv)
app/server.py       # HTTP API(纯标准库)
tests/              # 单元/端到端测试、合成 WAL 生成器、恢复等价校验器
Dockerfile  docker-compose.yml  .dockerignore
```
