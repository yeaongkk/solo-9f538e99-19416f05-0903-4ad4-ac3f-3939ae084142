# PostgreSQL WAL 归档预取与下载服务

备库准备回放归档 WAL 时，先通过 `POST /prefetch`（可在 `/docs` 交互界面直接提交）
告知**时间线、起始 LSN 和预取段数**；服务按 PostgreSQL 段文件名从**只读归档目录**
把连续段读入一个受额度限制的本地缓存，恢复端再按段名下载
（`GET /segments/{segment_name}`）。

## 领域规则

**段名**：PostgreSQL WAL 段文件名为 24 位十六进制（时间线 8 位 + 逻辑日志号 8 位 +
段号 8 位）。单集群段大小固定（`WAL_SEGMENT_SIZE`，1 MiB–1 GiB 的 2 的幂，默认
16 MiB），每 4 GiB LSN 空间含 `4 GiB / 段大小` 个段。预取从包含 `start_lsn` 的段
开始连续编号。

**缓存额度**（单实例，段数可配置 `WAL_CACHE_SEGMENTS`）：

- 段从**开始预读**起就占用一个槽位，直到缓存副本被淘汰。
- 正在下载的缓存段被**钉住**（pin）：一直占额度且不可淘汰，直到传输结束或断开。
- 新预取只能淘汰**空闲**（无下载、非预读中）的 READY 段，按 LRU 顺序；腾不出
  空间时该段标记 `skipped / cache_full`，**跳过**而非等待。
- 下载未缓存的段不占额度：直接从归档流式读出（`X-Cache: MISS`），缓存满了也
  不受影响。

**并发共享**：

- 并发预取同一段只读归档一次：先到者负责读，后来者等待并共享结果（响应为
  `hit`）；`/cache` 的 `archive_reads` 计数器可验证。
- 下载遇到正在预读的段时等待该预读完成，共用其结果（`X-Cache: SHARED`）；
  预读失败则下载得到同样的失败（404/502）。

**失败释放**：归档缺段（`archive_missing`）、长度不符（`size_mismatch`）、读取
失败（`read_error`）时，本次预读占用的额度**立即退回**，该段可稍后重试。

## API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/prefetch` | 提交 `{timeline, start_lsn, segment_count}`，逐段返回 `hit`/`loaded`/`skipped`/`failed` 及原因 |
| GET | `/segments/{segment_name}` | 按段名下载；响应头 `X-Cache: HIT/SHARED/MISS`，404=归档缺段，502=长度不符/读取失败 |
| GET | `/cache` | 缓存占用、逐段状态（含在途下载数）与累计计数器 |
| DELETE | `/cache` | 淘汰全部空闲段（被钉住/预读中的保留） |
| GET | `/config` | 当前配置（段大小、缓存段数、归档/缓存目录、调试延迟） |
| GET | `/health` | 健康检查 |
| GET | `/docs` | Swagger 交互界面（可直接提交预取请求） |

`timeline` 可传十进制整数或十六进制字符串；`start_lsn` 可传 uint64 整数或
PostgreSQL 风格 `"X/Y"` 十六进制文本。

### 示例

```bash
curl -X POST http://127.0.0.1:8000/prefetch \
  -H 'Content-Type: application/json' \
  -d '{"timeline": 1, "start_lsn": "0/03000000", "segment_count": 4}'
# => {"start_segment": "000000010000000000000003", "loaded": 4, ...,
#     "results": [{"segment": "000000010000000000000003", "status": "loaded", ...}, ...]}

curl -OJ http://127.0.0.1:8000/segments/000000010000000000000003
```

## 配置（环境变量）

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `WAL_ARCHIVE_DIR` | `/archive` | 只读 WAL 归档目录 |
| `WAL_CACHE_DIR` | `/data/cache` | 缓存段存放目录（启动时清空，可重建） |
| `WAL_SEGMENT_SIZE` | `16777216` | 集群固定段大小（字节，1 MiB–1 GiB 的 2 的幂） |
| `WAL_CACHE_SEGMENTS` | `8` | 单实例缓存段数额度 |
| `WAL_ARCHIVE_READ_DELAY_MS` | `0` | 调试：每次归档读人为延迟，便于观察预读共享 |
| `WAL_DOWNLOAD_THROTTLE_MS` | `0` | 调试：下载每块延迟，便于观察下载钉住 |

## 本地运行

```bash
pip install -r requirements.txt
# 生成确定性的样例归档（内容可校验：段名+段大小唯一决定全部字节）
python scripts/make_sample_archive.py --dir ./sample_archive --segments 14
WAL_ARCHIVE_DIR=./sample_archive WAL_CACHE_DIR=./data/cache \
  WAL_CACHE_SEGMENTS=4 uvicorn app.main:app --port 8000
# 打开 http://127.0.0.1:8000/docs 提交预取
```

## 测试

```bash
pip install -r requirements-dev.txt
python -m pytest tests/ -q          # 55 个用例：命名/LSN、缓存额度与并发、API、真实 uvicorn 集成
# 对运行中的服务做端到端冒烟（含并发取段、缓存占满、失败释放）
WAL_ARCHIVE_READ_DELAY_MS=300 WAL_DOWNLOAD_THROTTLE_MS=200 ... uvicorn app.main:app &
python scripts/smoke_test.py http://127.0.0.1:8000
```

## Docker Compose

```bash
docker compose up --build -d        # archive-seed 生成样例归档后，API 以只读方式挂载
curl http://127.0.0.1:8000/health
python scripts/smoke_test.py        # 可直接对容器化服务跑冒烟
docker compose down -v              # 同时清空归档与缓存卷
```

## 目录结构

```
app/
  lsn.py             # LSN 解析/格式化、段大小校验（纯函数）
  segments.py        # PostgreSQL 段文件名编解码与连续段枚举（纯函数）
  archive.py         # 只读归档访问：缺段/长度不符/读失败三类错误
  cache.py           # 额度缓存：预读占额、下载钉住、LRU 淘汰、并发共享、失败释放
  config.py          # 环境变量配置
  schemas.py         # Pydantic 请求/响应模型
  sample_archive.py  # 确定性样例归档生成器（docker compose 的 seed 也用它）
  main.py            # FastAPI 路由
tests/               # pytest：纯逻辑 + 缓存并发 + API + 真实服务器集成
scripts/
  make_sample_archive.py  # 生成样例归档
  smoke_test.py           # 端到端冒烟（并发/占满/失败释放）
```
