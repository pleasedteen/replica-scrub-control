# 双副本对象服务 · 公开接口说明

服务监听 `http://127.0.0.1:8787`（`PORT` / `DATA_DIR` 可覆盖），所有请求与响应均为 JSON。

## 一、前台对象接口（客户端使用）

### `PUT /objects/{key}`
覆盖写入对象。**只有两份副本都落盘并回读确认后**才返回成功。

请求体：
```json
{ "value": "任意字符串内容" }
```
200 响应：
```json
{
  "key": "alpha",
  "version": 42,
  "token": "9f1c…",            // 本次写入唯一令牌
  "writtenAt": "2026-12-10T21:00:00.000Z",
  "readback": {                // 服务从两份副本各自读回的内容，可分别核对
    "A": { "version": 42, "token": "9f1c…", "body": "任意字符串内容" },
    "B": { "version": 42, "token": "9f1c…", "body": "任意字符串内容" }
  }
}
```
任一副本未确认则返回 500，且不产生成功回执。

### `GET /objects/{key}`
按键读取。返回已回执的最新成功写入的版本：
```json
{ "key": "alpha", "version": 42, "token": "9f1c…", "writtenAt": "…", "value": "…" }
```
不存在返回 404。

### `DELETE /objects/{key}`
从两份副本删除该键并移出目录，返回 `{ "ok": true, "key": "alpha" }`。

## 二、运维接口

### `GET /admin/status` — 总览
```jsonc
{
  "foreground": {                  // 前台请求量与完成情况
    "total": 1234, "completed": 1234, "failed": 0, "inFlight": 0,
    "ratePerSec": 21.9,            // 最近 5 秒实际速率
    "byOp": {
      "read":  { "count": 617, "ok": 617, "failed": 0, "inFlight": 0,
                 "latencyMs": { "p50Ms": 1.2, "p95Ms": 2.8, "p99Ms": 4.1, "maxMs": 9.0, "avgMs": 1.4 } },
      "write": { "count": 617, "ok": 617, "failed": 0, "inFlight": 0,
                 "latencyMs": { "p50Ms": 2.0, "p95Ms": 3.1, "p99Ms": 4.0, "maxMs": 8.0, "avgMs": 2.1 } }
    }
  },
  "replicas": {                    // 两份副本的访问情况，按前台/巡检分列
    "A": {
      "foreground": { "reads": 1400, "writes": 620, "readFailures": 0, "writeFailures": 0, "readsInFlight": 0, … },
      "patrol":     { "reads": 4,    "writes": 0,   "readFailures": 0, "writeFailures": 0, "readsInFlight": 1, … },
      "total":      { … }
    },
    "B": { … }
  },
  "inFlightReads": [               // 当前未完成的介质读取（含已持续时间）
    { "id": 17, "replica": "A", "origin": "patrol", "key": "alpha", "durationMs": 1830 }
  ],
  "longestInFlightRead": { … },    // 最久的一笔，没有则为 null
  "diagnosis": {                   // 区分两种现场
    "foregroundTrafficRising": true,
    "stuckPatrolMediaRead": {      // 巡检已发出一笔长时间未完成的介质读取
      "replica": "A", "key": "alpha", "durationMs": 1830, "note": "…"
    },
    "paused": false
  },
  "patrol": {                      // 巡检进度
    "state": "running",            // idle | running | paused | completed
    "paused": false, "pausedAt": null, "resumedAt": null,
    "pauseCount": 0, "resumeCount": 0, "lastPauseAckMs": null,
    "phase": "reading-primary",    // idle | reading-primary | reading-secondary | verifying | repairing | waiting | paused
    "round": {
      "id": 1, "startedAt": "…", "completedAt": null,
      "total": 4, "checked": 1, "verified": 1, "repaired": 0, "failed": 0,
      "remaining": 3, "currentKey": "beta",
      "repairedKeys": [], "resumedKeys": []
    }
  },
  "storage": {                     // B 盘当前落点与最近的换盘
    "replicaB": {
      "dir": "…/replica-b", "generation": 0, "swapCount": 0,
      "lastSwap": null             // 换盘后：{ swappedAt, previousDir, dir, generation, drained, keysSeeded, patrolEpoch }
    }
  },
  "objects": {                     // 对象级一致性
    "total": 5, "inconsistent": 0,
    "items": [ { "key": "alpha", "latest": { "version": 42, "token": "…", "writtenAt": "…" },
                 "replicas": { "A": { "health": "match", … }, "B": { "health": "differs", … } },
                 "consistent": true } ]
  }
}
```
`health`：`match` / `missing` / `differs` / `unreadable` / `unknown`（尚未巡检）。

> 注：`replicas.*.foreground.reads` 统计的是前台流量在副本介质上的读次数，包含每次写入回执前对两份副本的回读确认（因此约为客户端读请求数的两倍加上写请求数）。判断前台流量本身请以 `foreground.ratePerSec` / `foreground.total` 为准。

**如何区分**：前台流量上涨 → `foreground.ratePerSec` 高、`inFlight` 多但每笔 `durationMs` 都小、`longestInFlightRead` 是前台读取或很年轻；巡检介质读取卡住 → `longestInFlightRead.origin = "patrol"` 且 `durationMs` 持续增长，此时 `diagnosis.stuckPatrolMediaRead` 非空。

### `POST /admin/patrol/run`
开始一轮巡检。请求体可选 `{ "keys": ["alpha", "beta"] }`，缺省巡检全部对象。返回 `202 { "accepted": true, "roundId": 1 }`；已有轮次在跑或已暂停时返回 409。

### `POST /admin/patrol/pause`
在线暂停巡检。请求体可选 `{ "ackBudgetMs": 500 }`（等待在途修复写落定的上限）。
```json
{
  "ok": true, "paused": true, "alreadyPaused": false,
  "pausedAt": "…", "quiescent": true, "ackMs": 1.13,
  "inFlightPatrolReads": [ { "id": 17, "replica": "A", "key": "alpha", "durationMs": 1830 } ]
}
```
保证：**回执发出后**巡检不再发起任何介质操作，也不更改副本；正在介质上的读取允许返回，其结果被丢弃，恢复后重做该对象。`inFlightPatrolReads` 当场报告，不等待。

### `POST /admin/patrol/resume`
恢复巡检。返回 `{ "ok": true, "paused": false, "resumedAt": "…" }`。恢复后本轮继续完成尚未核验/修复的对象，包括暂停前已发起读取但未核验完的对象。

### `POST /admin/replicas/B/swap` — 在线更换 B 盘
值班员发现旧 B 的巡检读迟迟不返回时，用它把第二副本 B 换到一块空盘上。别名：`POST /admin/replica-b/swap`、`POST /admin/disk/swap`。

请求体（均可选）：
```jsonc
{
  "dir": "/path/to/empty-dir",  // 接管 B 的空目录；省略则服务自动新建一个临时空目录
  "pausePatrol": true           // 缺省 true：未暂停时自动暂停；显式 false 则要求先手动暂停
}
```
响应：
```jsonc
{
  "ok": true, "replica": "B", "swapped": true,
  "oldDir": "…/replica-b",       // 换下的旧目录，回执后服务不再引用，可直接移走
  "dir": "…/empty-dir",          // 新的 B 目录
  "generation": 2,               // 目录代次，每次换盘 +1
  "keysSeeded": 5,               // 从目录（已回执最新写入）预置到新盘的对象数
  "keysQueuedForPatrol": ["alpha"], // 本轮已核验过、需在新盘上重核验的对象
  "patrolEpoch": 1,
  "drainedForeground": true,     // 旧盘上的前台写已排空
  "cancelledSlowReads": 1,       // 旧盘上被提前释放的注入慢读
  "ackMs": 46.6,
  "safeToRemoveOldDir": true     // true 表示此刻可移走旧盘（等价于 drainedForeground）
}
```
语义与保证：
- **需要巡检暂停**（或自动暂停）。暂停后巡检不再发起介质操作，旧盘上还未返回的慢读不会拖住换盘。
- **新盘立即成为完整副本**：每个键的最新“已回执成功写入”（目录中的版本，含正文）在切换前写入新盘并回读确认，因此在旧 B 上已损坏/丢失的对象，新 B 上也是正确的正文；与并发覆盖竞态的部分在切换前按目录再校正一次。
- **切换与前台写互斥**：换盘在一把存储闸门内完成，切换前已在途的前台写先完成，切换后新写落到新盘，任何一笔成功写入都不会被拆到两块盘上。
- **回执即可移走旧盘**：回执时服务已不再引用旧目录、旧盘上的前台操作也已排空（`safeToRemoveOldDir: true`），可直接 `rm -rf` 旧目录；即使旧盘的巡检读原本还要等 8 秒也不影响。
- **原轮次继续**：换盘不终止正在跑的巡检轮次；本轮已核验过的对象会排入重核验队列，恢复后同一进程、同一轮次内对新盘完成核验与缺失副本修复。
- 换盘期间与换盘前后，按 key 的前台小对象读写不受影响（仍走目录与两块盘的既有路径）。

失败情形：目录非空返回 409；`dir` 非字符串返回 400；巡检暂停未确认且 `pausePatrol:false` 返回 409。

### `GET /admin/replicas/{A|B}/objects/{key}`
单独核对某一份副本的实际文件内容：
```json
{ "replica": "B", "key": "alpha", "exists": true, "corrupt": false,
  "version": 42, "token": "9f1c…", "writtenAt": "…", "value": "…" }
```
用于“两份副本可分别核对”。不存在返回 404。

## 三、演练辅助接口

| 接口 | 作用 |
| --- | --- |
| `POST /admin/inject/slow-read` | `{ "key", "replica": "A"\|"B", "origin": "patrol"\|"foreground", "ms", "remaining"? }`，让下一次匹配的介质读取延迟 `ms` 毫秒返回。 |
| `POST /admin/inject/tamper` | `{ "key", "replica", "mode": "delete" }` 删除副本文件；或 `{ "mode": "raw", "raw": "…" }` 写入坏内容，用于制造不一致。 |
| `POST /admin/inject/clear` | 清空所有注入延迟。 |
| `GET /admin/health` | 进程存活、pid、数据目录、运行时长。 |

## 四、语义要点

- **写回执**：两份副本各自写入并回读确认后才返回 200，回执中的 `readback.A` / `readback.B` 分别为两份副本读回的内容。
- **版本与覆盖**：每个键有单调递增 `version` 和唯一 `token`；每次成功写入版本 +1。
- **巡检基准**：巡检以主副本 A 为参照，修复 B（A 若缺失也一并补齐）；修复目标取“最新成功写入”（目录中的已回执版本），因此在巡检与客户端覆盖同一对象时，修复结果一定等于该键最新成功写入的版本。巡检核验/修复与前台写入共用按 key 的互斥锁，修复不会覆盖更新的写入。
- **暂停契约**：暂停标志同步生效，巡检的每一次介质读/写都在同一同步时机检查该标志；暂停回执前等待已开始的本地副本写落定。故“暂停回执 → 恢复”之间：无新增介质操作，无副本变更。
