# 单机备份仓（Backup Store）

基于 FastAPI 的单机备份仓库。值班员上传数据库备份，拿到备份编号后可随时**流式取回原件**。
文件按定长切块，以 SHA-256 内容寻址，**相同块只存一份**；仓容量按**不同块的总字节数**计量，
放不下时按入仓顺序（FIFO）淘汰最早的备份。

## 核心语义

| 需求 | 实现 |
| --- | --- |
| 定长切块、相同块只存一份 | 每块按 SHA-256 命名，分片目录 `blocks/xx/yy/<digest>`；同一块无论出现在哪个备份、出现几次，只占一份空间 |
| 容量按不同块总字节数计 | `used_bytes = Σ 活块大小 + Σ 在途恢复/上传钉住的孤儿块大小` |
| 占用按提交后的真实集合投影 | 入仓前精确计算"新备份 ∪ 留仓备份 ∪ 在途钉住块"的不同块字节数；新备份与被淘汰备份共用的块**不计入**可释放量，实际占用不会超限 |
| 放不下时从最早备份淘汰，腾够即停 | `_plan_eviction()` 按 FIFO 逐个加入淘汰集合，一旦投影容量满足就停止 |
| 入仓不等待在途恢复 | 恢复只对块加"钉住"计数，不参与阻塞；能腾够就立刻入仓 |
| 慢上传不阻塞其他上传 | 接收请求体时不持有提交锁；等待后续数据期间，其他能入仓的上传照常完成轮换 |
| 接收期间复用块不被回收 | 上传遇到仓内已有块时直接复用并对块加"认领"钉住（检查与钉住在同一把锁内原子完成）；并发提交可淘汰提供该块的旧备份，但块本身在上传提交前不会被回收，成功入仓的备份始终能完整下载 |
| 相同块仍在仓时不重复落盘 | 复用块不写暂存；同一上传内相同块也只暂存一次 |
| 淘汰后拒绝新恢复，已开始的恢复读完 | 淘汰即从备份表删除（新恢复返回 404）；已打开的恢复持有 pin，块在恢复结束前不删除、仍占容量 |
| 空间不足/保存失败，旧备份全保留 | 容量不足返回 507，不动任何状态；落盘/清单失败回滚内存状态并清理暂存，已提交备份不受影响 |
| 重启后可取回未淘汰备份 | `manifest.json` 原子替换 + `.bak` 备份；启动时按清单对账块文件 |

### 在途恢复、在途上传与容量

- 恢复开始时给涉及的每个块计数（pin）；上传复用仓内已有块时同样认领（pin）该块。
- 淘汰时，被 pin 住的块**不能释放**，FIFO 会继续淘汰更晚的备份，直到能腾够空间；
  若把所有可淘汰备份都算上仍不够，则本次上传返回 `507`，**一个旧备份都不会被删**。
- 备份被淘汰但其块仍被在途恢复/上传钉住时，这些块成为"孤儿块"，留在磁盘上并继续计入容量；
  恢复结束（连接关闭/客户端断开）或上传提交/中止后才删除并释放容量。

## HTTP 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/backups?filename=<可选原名>` | 流式上传备份，返回 `201` 与备份信息（含 `id`、`sha256`、`new_distinct_bytes`、`evicted_backup_ids`） |
| `GET` | `/backups/{id}/download` | 流式取回原件，带 `Content-Length`、`X-Backup-Id`，有原名时带 `Content-Disposition` |
| `GET` | `/backups` | 列出在仓备份（按入仓顺序） |
| `GET` | `/backups/{id}` | 查看单个备份元数据；不存在返回 `404` |
| `GET` | `/storage` | 容量与占用统计 |
| `GET` | `/health` | 健康检查（含统计），供容器健康探针使用 |

状态码：成功 `201`/`200`；备份不存在（含已淘汰）`404`；
即使淘汰全部旧备份仍放不下时 `507 insufficient_storage`；落盘失败 `500 backup_save_failed`。

## 配置（环境变量）

| 变量 | 默认值 | 含义 |
| --- | --- | --- |
| `BACKUP_DATA_DIR` | `/data` | 数据目录（块文件、暂存、清单） |
| `BACKUP_CAPACITY_BYTES` | `10737418240`（10 GiB） | 仓容量上限（字节） |
| `BACKUP_CHUNK_SIZE` | `1048576`（1 MiB） | 定长切块大小（字节） |

## 运行

### Docker Compose（推荐）

```bash
docker compose up -d --build
curl http://localhost:8000/health
```

数据保存在命名卷 `backup-data`（挂载到容器 `/data`）。调整容量/块大小改
`docker-compose.yml` 的 environment 后 `docker compose up -d` 即可。

### 本地

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

### 用法示例

```bash
# 上传，记录返回的 id
curl -s -X POST --data-binary @dump.sql "http://localhost:8000/backups?filename=dump.sql"

# 流式取回
curl -fOJ http://localhost:8000/backups/<id>/download
```

## 持久化与崩溃恢复

- 上传先写入 `tmp/` 暂存块，提交时 `rename` 进分片目录（同文件系统原子移动），
  再更新内存状态并 **fsync 落盘清单**，最后才删除无引用块。
- 清单先写临时文件再 `os.replace` 原子替换，并额外保留一份 `manifest.json.bak`。
- 启动时以清单为准对账：清单引用但文件缺失则启动报错（避免静默丢数据）；
  磁盘上无引用的游离块、残留暂存文件会被清理。

## 目录结构

```
app/
  config.py    # 环境变量配置
  storage.py   # 内容寻址块存储、FIFO 淘汰、在途恢复 pin、清单持久化
  main.py      # FastAPI 路由与流式响应
tests/         # 22 个测试：去重、淘汰、在途恢复、并发上传认领、回滚、重启对账等
Dockerfile
docker-compose.yml
```

## 测试

```bash
pip install -r requirements-dev.txt
pytest -q
```
