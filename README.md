# pointwise —— 可随机访问的远程文件本地副本

把一个远程文件按块缓存到本地，支持：

- **随机访问**：按绝对偏移 `pread`，缺哪个块才下载哪个块（HTTP Range 语义）；
- **热点先行、后台补齐**：读者先同步拿到热点块即可开始读，其余块由后台调度器按优先级补齐；
- **版本钉住**：打开瞬间绑定一份不可变清单（manifest）。上游随后发布新版或下线文件，已打开的读者永远读到自己那版，新读者才拿到新版，**新旧读者互不串版**；
- **崩溃恢复三态区分**：重开仓库时扫描盘点 `verified / partial / invalid / missing / orphan`，partial 保留字节支持断点续传，invalid 隔离留证；
- **两种补齐策略可对比**：`fetch_all` 先做本地完整副本 vs 热点块 + 后台按需补齐。

纯 Python 标准库实现，无第三方依赖。

## 架构

```
                 ┌──────────────────────────────────────────────┐
                 │                    Reader                     │
                 │  打开即 pin 版本；pread/seek/read 随机访问     │
                 └───────────────┬──────────────────┬───────────┘
                                 │ 同步取热点/缺块    │ 后台任务
                    ┌────────────▼─────────┐  ┌──────▼──────────────┐
                    │      LocalStore      │  │  PrefetchScheduler  │
                    │ 块状态机/续传/GC/pin  │  │ 优先级队列 + 守护线程 │
                    └────────────┬─────────┘  └─────────────────────┘
                                 │ head() / open_block(range)
                    ┌────────────▼─────────────────────────────┐
                    │  Upstream（接口）                          │
                    │   ├─ SimUpstream   进程内可注入故障的模拟   │
                    │   └─ HttpUpstream  真实 HTTP Range 客户端   │
                    └───────────────────────────────────────────┘
```

### 不可变清单（版本隔离的根基）

每个文件版本对应一份 manifest：定长切块，每块记录偏移、长度、SHA-256；
`version_id` 由全部块哈希再做一次 SHA-256 派生——**内容相同即同指纹，与文件名、版本标签无关**。

manifest 一经生成不可变，原子写入（临时文件 + fsync + rename）本地。
Reader 打开时拿到的是 manifest 的快照对象，之后上游的任何变化都触碰不到它。

### 内容寻址的本地块

```
<root>/
  manifests/<name>/<version_id>.json
  blocks/
    verified/<bucket>/<sha256>                 完整且哈希校验通过，跨版本去重
    partial/<bucket>/<sha256>.<pid>.<n>.part   下载中断，字节保留，可续传
    invalid/<bucket>/<sha256>.<pid>.<n>.<reason>.bad  校验失败/超长，隔离留证
```

块的五种状态：

| 状态 | 含义 | 恢复时的处理 |
| --- | --- | --- |
| `VERIFIED` | 完整、哈希通过，可直接读 | 计数，无清单引用则标 `ORPHAN` 待 GC |
| `PARTIAL` | 下载中断，本地有部分字节 | 保留；重开后续传，Range 从已有字节处开始 |
| `INVALID` | 哈希不符或超长 | 移动到隔离区，需重新下载 |
| `MISSING` | 清单引用但本地没有任何字节 | 清单层面统计，按需补齐 |
| `ORPHAN` | verified 但无任何 manifest 引用 | 不自动删，`gc()` 时回收 |

零字节 partial 没有续传价值，恢复时直接删除。

### 取块与并发

- `LocalStore.ensure_block(manifest, index)`：同进程内同一块的并发请求合并为一次下载，其余线程等待同一事件；
- 下载循环按块内偏移向上游发 `Range`；上游中途断连时已收字节留在 partial，下次调用自动续传；
- 下完先做 SHA-256 校验，通过才 `rename` 进 verified（原子发布），失败则隔离为 invalid；
- 后台 `PrefetchScheduler` 与同步读路径走同一个 `ensure_block`，热点块优先级高于顺序补齐，同块绝不重复下载。

## 快速上手

```python
from pointwise import SimUpstream, LocalStore, Reader

upstream = SimUpstream(block_size=128 * 1024)
upstream.publish("report.bin", data_v1, "v1")
store = LocalStore("./cache", upstream)

# 按需补齐：先拿热点块即可读，其余后台补齐
r = Reader.open(store, "report.bin")
r.prefetch(hot_indices=(r.manifest.block_at(8000),))  # 后台调度器
print(r.pread(64, 8000))                                # 热点立即可读

# 上游发布新版：旧读者仍旧版，新读者才是新版
upstream.publish("report.bin", data_v2, "v2")
old, new = r, Reader.open(store, "report.bin")
assert old.read(-1) == data_v1 and new.read(-1) == data_v2

# 上游下线：已打开读者不受影响；离线按指纹精确重开同一版
upstream.unpublish("report.bin")
again = Reader.open(store, "report.bin", version_id=old.version_id)
```

完整副本策略只需把 `prefetch(background=True)` 换成 `prefetch(background=False)`
（内部即 `fetch_all`，打开后整个版本都在本地）。

## 两种策略对比

运行演示（量化首读延迟、上游请求数与流量，并演示发布/下线/崩溃恢复）：

```bash
python3 -I demo/compare_strategies.py
```

典型输出（20 块、每块模拟 20ms RTT）：

```
指标                       eager 完整副本      lazy 按需补齐
可首读耗时 (ms)                 621.0              44.3
首读时上游请求数                    20                 1
首读时上游流量 (B)                2560               128
最终上游请求数                      20                20
```

- **eager**：首读前付完全部流量与 N 个 RTT，之后完全离线可读，适合小文件或强离线需求；
- **lazy**：首读只要 1 个 RTT、只付热点块流量，其余在后台补齐，适合大文件、热点明显的访问模式；
- 两者的版本隔离与崩溃恢复语义完全一致。

## 测试

```bash
# 隔离模式跑全部 48 个测试（含真实 loopback HTTP 与跨进程恢复）
python3 -I -m unittest discover -s tests -t . -v

# 严格模式：警告也算失败
python3 -I -W error -m unittest discover -s tests -t .
```

测试覆盖：

- 清单切块、内容指纹、原子写入与格式兼容；
- 取块、内容寻址去重、并发合并、GC 与 pin 保护；
- 五态恢复、partial 断点续传、invalid 隔离、orphan 回收；
- Reader 随机访问、版本钉住、离线读、缺块报错；
- 后台预取优先级、去重、失败重提、跨版本并行；
- eager/lazy 两策略下新旧读者互不串版、下线后旧读者可读；
- **真实 HTTP**：loopback 服务端 Range 请求、404 下线映射、服务关停后纯本地读；
- **跨进程**：三个独立 `-I` 子进程模拟“下载崩溃 → 重开盘点 → 续传 → 离线读”。

## 模块说明

| 文件 | 职责 |
| --- | --- |
| `pointwise/manifest.py` | 切块、SHA-256 指纹、不可变 manifest、原子 JSON 写入 |
| `pointwise/upstream.py` | 上游接口与可注入故障（延迟/断流/下线/宕机）的模拟实现 |
| `pointwise/http_upstream.py` | loopback HTTP Range 服务端 + HTTP 上游客户端 |
| `pointwise/store.py` | 块状态机、取块/续传/校验、崩溃恢复、pin 与 GC |
| `pointwise/prefetch.py` | 后台优先级队列调度器 |
| `pointwise/reader.py` | 钉版本的文件式随机访问读者（`pread/seek/read`） |
| `pointwise/exceptions.py` | 异常层次（离线/不可用/版本缺失/块损坏/块缺失） |
