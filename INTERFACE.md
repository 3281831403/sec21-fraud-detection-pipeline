# 固定接口

包名 `fraudpipe`，源码在 `src/fraudpipe/`。所有签名、返回形状、常量名都是契约的一部分，只能改实现，不能改签名与形状。

## 数据形状

规范化记录（dict，键固定）：

```
rid: str      # 标识，幂等键
ts: int       # 事件时间（秒）
acct: str     # 账户，小写
device: str   # 设备，小写
country: str  # 国家，大写
channel: str  # 渠道，小写
amount: int   # 金额，分
label: int    # 0 或 1
```

判定（hit，dict）：`{"rid": str, "flag": bool, "score": float, "keys": [[kind, value], ...]}`。

结果单（report，dict）：`report.FIELDS` 列出的全部字段，外加 `bytes`。

计数口径（meter，dict）：`ingest_ops`、`index_ops`、`query_ops`、`cache_hits`、`cache_misses`、`index_probes`、`rows_seen`、`accepted`、`rejected`、`queries_seen`、`queries_answered`、`queries_rejected`、`entries`。

## `ingest`

- `SCHEMA`, `COUNTRIES`, `CHANNELS`, `MAX_AMOUNT`, `MAX_TS`
- `Rejected(ValueError)`
- `bump(meter, key, n=1)`
- `normalize_record(raw, meter=None) -> dict`
- `ingest_batch(rows, meter=None) -> {"accepted": [record], "rejected": [{"index": int, "reason": str}]}`

## `index`

- `KINDS = ("acct", "device", "country", "channel", "band")`
- `band_of(amount) -> str`，`key_of(kind, record) -> str`
- `Index()`
  - `.add(record, meter=None) -> None`
  - `.examine(kind, value, meter=None) -> {"n": int, "f": int}`
  - `.prior() -> float`
  - `.entries() -> int`，`.keys() -> list`
  - `.dump(meter=None) -> bytes`，`.load(data) -> Index`

## `cache`

- `DEFAULT_CAPACITY = 64`
- `Cache(index, capacity=DEFAULT_CAPACITY)`
  - `.lookup(kind, value, meter=None) -> {"n": int, "f": int} | None`
  - `.store(kind, value, stat, meter=None) -> None`
  - `.peek(kind, value) -> {"n": int, "f": int} | None`
  - `.clear() -> None`，`.entries() -> [(kind, value, n, f)]`，`.dump(meter=None) -> bytes`

## `query`

- `FLAG_BUDGET = 0.20`
- `score_record(index, cache, record, meter=None) -> (float, [[kind, value], ...])`
- `decide(index, cache, records, meter=None) -> [hit, ...]`

## `report`

- `FIELDS`（结果单字段名元组）
- `build(hits, truth=None, metrics=None) -> dict`

## `pipeline`

- `Pipeline()`
  - `.ingest(rows) -> {"accepted": int, "rejected": int}`
  - `.query(rows) -> [hit, ...]`
  - `.snapshot() -> bytes`
  - `.metrics() -> dict`
  - `.report(truth=None) -> dict`
  - `.index` / `.cache` 只读属性
- `run(rows, queries, truth=None) -> {"decisions", "report", "snapshot", "bytes"}`

`truth` 是 `{rid: 0|1}`。

## 允许的改动

只改 `src/fraudpipe/` 下各模块的实现。不得改动 `tests/`、`tools/`、`INTERFACE.md`，不得改动上述签名、常量名与返回形状。