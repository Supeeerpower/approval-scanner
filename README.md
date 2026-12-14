# BSC Approval Scanner

Streams ERC-20 `Approval` events from BNB Smart Chain (chain id 56) into MongoDB. Infura HTTP endpoints are rotated, rate limits back off, and a local checkpoint moves only after each block chunk has been acknowledged. The process writes as it goes: one RPC response and one bounded Mongo batch are in memory at a time.

The event is `Approval(address indexed owner, address indexed spender, uint256 value)`.

```text
topic0 0x8c5be1e5ebec7d5bd14f71427d1e84f3dd0314c0f7b2291e5b200ac8c7c3b925
```

## What you need

- Node.js 22 or newer
- A MongoDB database the process can write to (local or Atlas)
- One or more Infura project ids with BNB Smart Chain enabled

This tool only reads public logs (`eth_chainId`, `eth_blockNumber`, `eth_getLogs`, and optionally `eth_getBlockByNumber`) and writes them locally. It does not send transactions.

## Setup

```bash
cp .env.example .env
npm install
```

Edit `.env`:

```bash
INFURA_BSC_URLS=https://bsc-mainnet.infura.io/v3/PROJECT_A,https://bsc-mainnet.infura.io/v3/PROJECT_B
MONGODB_URI=mongodb://USER:PASSWORD@localhost:27017/?authSource=admin
START_BLOCK=45000000
```

You can list project ids instead of full URLs. They expand with `INFURA_BSC_URL_TEMPLATE` (default `https://bsc-mainnet.infura.io/v3/{PROJECT_ID}`).

```bash
INFURA_PROJECT_IDS=PROJECT_A,PROJECT_B
```

If both are set, the scanner uses the combined list and drops exact duplicates. Project ids stay in the environment. A `config.json` value named `endpoints`, `mongo.uri`, or `mongoUri` is ignored.

`MONGODB_AUTH_SOURCE` is appended when the URI does not already contain `authSource`.

```bash
MONGODB_URI=mongodb://USER:PASSWORD@localhost:27017
MONGODB_AUTH_SOURCE=admin
MONGODB_DB=bsc_approvals
```

Check the mocked path before using a real key:

```bash
npm test
npm run smoke
```

## Tokens

`config.json` is the token list. These are the shipped BSC addresses:

| Symbol | Name | Address | Decimals |
| --- | --- | --- | --- |
| USDT | BSC-USD | `0x55d398326f99059fF775485246999027B3197955` | 18 |
| USDC | Binance-Peg USDC | `0x8AC76a51cc950d9822D68b83fE1Ad97B32Cd580d` | 18 |
| WBNB | Wrapped BNB | `0xbb4CdB9CBd36B01bD1cBaEBF2De08d9173bc095c` | 18 |
| BTCB | Binance-Peg BTCB (WBTC peg) | `0x7130d2A12B9BCbFAe4f2634d864A1Ee1Ce3Ead9c` | 18 |
| DAI | Binance-Peg DAI | `0x1aF3f329E8BE154074D8769D1fFa4Ee0270eD6a4` | 18 |

DAI is the EIP-55 form of `0x1af3f329e8be154074d8769d1ffa4ee0270ed6a4`.

BTCB is the standard BTC peg on BSC. The file also has a disabled `WBTC` entry. Paste a bridged WBTC address there and set `"enabled": true` when you want that contract scanned next to BTCB. Empty or `"enabled": false` entries are skipped.

`decimals` is used only to fill `amountDecimal`. The raw uint256 is always stored in `amount` as a decimal string.

Override the whole list without editing the file:

```bash
TOKENS_JSON='[{"symbol":"USDT","address":"0x55d398326f99059fF775485246999027B3197955","decimals":18}]'
```

## Commands

```bash
# Live tail. With an empty database this starts at block 149268 (or START_BLOCK),
# scans to the confirmed head, then keeps following.
npm start
npm run follow

# One historical pass. --from overrides the default start when nothing is tracked.
# The Mongo cursor still wins when scanner_state or stored events already exist.
npm run scan -- --from 45000000 --to 45020000
npm run scan -- --to latest

# Delete local files and restart the Mongo cursor at the start block.
# Approval collections are left in place; upserts cover the overlap.
npm run scan -- --reset --from 149268
```

`npm start` does not need `--from`. The resume order is:

1. `scanner_state` in MongoDB (`lastCompletedBlock`). The next chunk starts at that block + 1.
2. Otherwise the highest `blockNumber` stored in any partition of the configured tokens. One indexed `findOne` per collection, not a scan of the events.
3. Otherwise `START_BLOCK`, which defaults to **149268**.

`--to` / `END_BLOCK` is the last block of a historical scan. `latest` or an empty end block means the confirmed head (`tip - confirmations`). Follow mode ignores an end block and stays on the confirmed head.

## How a chunk is scanned

One scanner walks a single block cursor for every configured token. There is no per-token loop. Each chunk is exactly one `eth_getLogs` call, then each log is routed by `log.address` (case-insensitive) into that token's collection.

Default mode `LOG_FILTER_MODE=address_list` sends every enabled token in the address list:

```json
{
  "address": ["0x55d3...USDT", "0x8AC7...USDC", "0xbb4C...WBNB", "0x7130...BTCB", "0x1aF3...DAI"],
  "topics": ["0x8c5be1e5ebec7d5bd14f71427d1e84f3dd0314c0f7b2291e5b200ac8c7c3b925"],
  "fromBlock": "0x...",
  "toBlock": "0x..."
}
```

`LOG_FILTER_MODE=topic_only` omits `address` and asks for every Approval on BSC in that window. Logs whose address is not one of the configured tokens are dropped locally. That response includes every other token's approvals, so it is much larger, the adaptive chunker shrinks more often, and the backfill usually spends more Infura credits than `address_list`. Leave the default in place.

The cursor is one global document in `scanner_state` (`_id: "global"`): `lastCompletedBlock` and `chunkSize`. It advances only after every bulk write for that chunk is acknowledged. There is no per-token checkpoint.

From block 149268 through block 50,000,000 is 49,850,733 blocks. At the default 2,000-block window, `address_list` is **24,926** `eth_getLogs` calls for all five tokens together. A per-token loop would be about five times that, **124,630** calls. `topic_only` is still one call per chunk, but each call returns far more logs, so too-large errors shrink the window and the call count climbs well above 24,926. That is why `topic_only` usually costs more.

At `MAX_RPS=4` on one Infura project, 24,926 calls take a bit under two hours, plus retries. Each call spends quota. Extra project ids raise `GLOBAL_MAX_RPS` (default `MAX_RPS` times the number of URLs). If a window is too large or times out, the chunk is halved and later grows back after quiet responses (two small chunks, then double, never above `CHUNK_SIZE`).

`FETCH_TIMESTAMPS=false` forces `TIMESTAMP_MODE=none`. The default `TIMESTAMP_MODE=interpolate` loads the chunk's first and last block in one `eth_getBlockByNumber` batch (`hydrated: false`) and fills every other event by linear interpolation, rounded to the nearest second. The previous chunk's last anchor is reused, so a steady backfill is about one block header per chunk. If that gap crosses a block-time change, a midpoint is fetched until the anchors are at most `TIMESTAMP_ANCHOR_SPACING` blocks apart (default 2,000) or the midpoint already matches the line. Each document stores `timestampSource` of `exact` (the event block is an anchor) or `interpolated`. `TIMESTAMP_MODE=exact` still reads every block that contains an event. `none` stores a null timestamp. Interpolation always produces a timestamp, so those events stay in the monthly collection. `{symbol}_undated` is only used for `none`, or when the anchor fetch fails after retries.

## Infura credit budget

Free Infura bills about 255 credits for each `eth_getLogs` and 80 for each `eth_blockNumber` or `eth_getBlockByNumber`. A batch is billed per inner call. The free plan is 3,000,000 credits per day and 500 credits per second, one key per account, shared across the whole account, resetting at 00:00 UTC.

A backfill from block 149268 through 50,000,000 is about 24,926 chunks. Interpolated timestamps are about 255 + 80 credits per chunk, roughly 0.8 billion credits for the whole range. Exact timestamps on nearly every block are about 7–12 billion credits for the same range. The startup log prints a per-chunk and per-day estimate for the mode you configured.

Follow mode with `interpolate` and a 12 second poll is about 1–2 million credits per day once the cursor is near the tip: one `eth_getLogs` and one anchor per new chunk, plus `eth_blockNumber` only while caught up. That fits on one free key. While the scanner is more than one chunk behind, it does not poll the head and spends the credits on `eth_getLogs` instead.

## MongoDB

Database default: `bsc_approvals`.

### Partition strategy

Collections are **monthly, one series per token**:

```text
USDT_2026_12
USDC_2026_12
WBNB_2026_12
BTCB_2026_12
DAI_2026_12
```

The month comes from the block timestamp in UTC. A chunk that crosses midnight on the 1st is split across the two month collections. Events whose timestamp could not be loaded go to `{symbol}_undated`.

This is the default because Approval volume is large and a monthly collection keeps indexes bounded, can be archived or dropped on its own, and runs on one MongoDB node. A single forever-growing `USDT` collection would want a sharded cluster before the indexes and write rate become uncomfortable.

Set a different layout in `config.json` or the environment:

| Partition | Env | Collection pattern | Example |
| --- | --- | --- | --- |
| monthly (default) | `MONGODB_PARTITION=monthly` | `{symbol}_{yyyy}_{mm}` | `USDT_2026_12` |
| weekly | `MONGODB_PARTITION=weekly` | `{symbol}_{yyyy}_w{ww}` | `USDT_2026_w50` |
| one collection per token | `MONGODB_PARTITION=none` | `{symbol}` | `USDT`, `USDC`, `WBNB`, `BTCB`, `DAI` |

`{yyyy}` on weekly partitions is the ISO week-year. Override the pattern with `MONGODB_COLLECTION_PATTERN` or `mongo.collectionPattern`. Names are limited to letters, digits, and underscores.

`FETCH_TIMESTAMPS=true` (the default) loads block timestamps in batches of `TIMESTAMP_BATCH_SIZE` so the month is real. Set it to `false` only when you accept the `_undated` collection.

### Document

Camel case. `amount` is the raw uint256 as a decimal string, because the value can exceed `Number.MAX_SAFE_INTEGER`. `amountDecimal` is the same value divided by `10^decimals`, also as a string.

```json
{
  "spender": "0x2222222222222222222222222222222222222222",
  "owner": "0x1111111111111111111111111111111111111111",
  "amount": "1000000000000000000",
  "amountDecimal": "1",
  "blockNumber": 45001000,
  "timestamp": "2026-12-14T00:00:00.000Z",
  "transactionHash": "0xabc...",
  "logIndex": 3
}
```

`timestamp` is a BSON Date. Inserts are idempotent: `bulkWrite` uses `updateOne` + `$setOnInsert` + `upsert`, `ordered: false`, with a unique index on `(transactionHash, logIndex)`. A resumed chunk writes the same approvals again and leaves the existing documents in place.

### Indexes

Created once per collection, the first time that collection is written:

| Name | Key |
| --- | --- |
| `uniq_tx_log` | `{ transactionHash: 1, logIndex: 1 }` unique |
| `owner_block` | `{ owner: 1, blockNumber: 1 }` |
| `spender_block` | `{ spender: 1, blockNumber: 1 }` |
| `block_number` | `{ blockNumber: 1 }` |
| `timestamp` | `{ timestamp: 1 }` |

### Batches

`MONGODB_BATCH_SIZE` (default 500) is the largest array held for a collection. `MONGODB_FLUSH_MS` (default 2000) flushes a partial batch on a timer. Every chunk also flushes before the checkpoint moves. The in-memory map only holds those open batches (usually one or two months).

### Queries

```javascript
use bsc_approvals

db.USDT_2026_12.find({ owner: "0x1111111111111111111111111111111111111111" })
  .sort({ blockNumber: -1 })
  .limit(20)

db.USDT_2026_12.find({
  spender: "0x2222222222222222222222222222222222222222",
  blockNumber: { $gte: 45000000, $lte: 45100000 }
})

db.USDT_2026_12.find({
  timestamp: {
    $gte: ISODate("2026-12-01T00:00:00Z"),
    $lt: ISODate("2027-01-01T00:00:00Z")
  }
})
```

A range that crosses months reads each collection. Names for a UTC range are `{symbol}_{yyyy}_{mm}` from the start month through the end month. The helper `collectionNamesForRange` in `src/persist/mongoPartitions.js` builds that list.

### When a month needs a cluster

Keep monthly collections until one of them saturates a node. Then shard that collection:

```javascript
sh.enableSharding("bsc_approvals")
sh.shardCollection("bsc_approvals.USDT_2026_12", { blockNumber: 1 })
```

`{ blockNumber: 1 }` matches range scans and keeps a token's history in order. If the hot query is an owner lookup spread across the whole history of one huge month, use `{ owner: "hashed", blockNumber: 1 }` instead. The unique key `{ transactionHash: 1, logIndex: 1 }` has to be prefixed by the shard key for a unique index on a sharded collection, so add `blockNumber` to that index before sharding if you still want uniqueness enforced by the cluster. The application upsert already dedupes on `(transactionHash, logIndex)`.

## Checkpoint and resume

MongoDB collection `scanner_state` (document `_id: "global"`) is the cursor: `lastCompletedBlock`, `chunkSize`, `chainId`, and `updatedAt`. `data/checkpoint.json` mirrors that cursor for the optional NDJSON byte length. The file is written to a temp path, fsynced, and renamed. The scan reads the Mongo document first.

`npm start` resolves the cursor in this order:

1. `scanner_state.lastCompletedBlock` when that field is present.
2. The maximum `blockNumber` across each configured token's partition collections (`USDT_2026_12`, `USDT_undated`, and the same pattern for the other tokens). Each collection contributes one indexed read of its newest block, not a full collection scan.
3. `START_BLOCK` when both of the above are empty. The default is 149268.

The next request starts at that block + 1. A cursor that is already at or past the confirmed head waits there. If the confirmed head falls behind the cursor, the scanner logs that and leaves the cursor in place.

Order for each chunk:

1. One `eth_getLogs` for every token address and the Approval topic.
2. Optional timestamp batches.
3. Mongo `bulkWrite` until every batch in the chunk is acknowledged.
4. Optional NDJSON append and fsync.
5. `scanner_state` update, then the local checkpoint file. A failed NDJSON commit throws before this step, so the cursor stays put.

A crash before the `scanner_state` update leaves the old cursor. The next run repeats the chunk. Mongo upserts ignore rows already stored. If the state document is missing but approval documents exist, resume uses the highest stored `blockNumber`. If NDJSON was appended and the local checkpoint was not, the next start truncates the file back to `ndjsonBytes`.

Run the same command to resume. `START_BLOCK` and `--from` apply only when Mongo has no cursor and no approval documents. `--reset` deletes the local data directory and the `scanner_state` document, then starts at `START_BLOCK` again. Approval collections stay; the unique index covers the replay.

SIGINT and SIGTERM cancel the in-flight HTTP call. The checkpoint moves only after that chunk's Mongo batches are acknowledged. A stop during `eth_getLogs` or the timestamp batches leaves the cursor on the previous block, and the next run fetches the chunk again. A second signal stops the process immediately; the next start truncates a torn NDJSON tail and upserts any Mongo batch that was already acknowledged.

Shallow reorgs are kept outside the scan window by `CONFIRMATIONS` (default 15). If the confirmed head falls behind the checkpoint, the scanner logs that and leaves the checkpoint in place.

## Rate limits and chunk size

| Knob | Default | Meaning |
| --- | --- | --- |
| `MAX_RPS` | 4 | Sustained requests per endpoint |
| `GLOBAL_MAX_RPS` | `MAX_RPS * endpoints` | Cap across all keys |
| `MAX_CONCURRENT` | 2 | In-flight HTTP calls, including timestamp batches |
| `MAX_ATTEMPTS` | 5 | Tries for one RPC call across endpoints |
| `BACKOFF_BASE_MS` | 500 | First backoff, then doubles |
| `BACKOFF_CAP_MS` | 30000 | Ceiling, including jitter (0–20%) |
| `CIRCUIT_FAILURE_THRESHOLD` | 3 | Consecutive failures before an endpoint is cooled down |
| `CIRCUIT_COOLDOWN_MS` | 30000 | How long a tripped endpoint is skipped |
| `RATE_LIMIT_COOLDOWN_MS` | 2000 | Base pause for HTTP 429 when the response has no `Retry-After`. The same key then waits 2s, 4s, 8s, and so on. A `Retry-After` header is used as given. |
| `QUOTA_COOLDOWN_MS` | until next 00:00 UTC | How long a key stays disabled after HTTP 402, an Infura credit or daily-quota error, or a 401/403 project-id rejection. Unset means the next UTC midnight plus up to 5 seconds of jitter. The scan keeps using the other keys. If every key is disabled, the process waits until the earliest re-enable time and continues from the last committed checkpoint. SIGINT and SIGTERM during that wait stop the process without moving the checkpoint. |
| `REQUEST_TIMEOUT_MS` | 20000 | Per-request timeout |
| `CHUNK_SIZE` | 2000 | `eth_getLogs` block window |
| `MIN_CHUNK_SIZE` | 10 | Smallest window before the scan stops on a range error |
| `POLL_INTERVAL_MS` | 12000 | Follow-mode pause when caught up. While more than one chunk behind, follow mode does not call `eth_blockNumber`. |
| `MAX_BODY_BYTES` | 33554432 | Largest `eth_getLogs` body kept; larger bodies shrink the window |

A 429 parks that endpoint. With no `Retry-After`, repeated 429s on the same key wait exponentially instead of a fixed 2 seconds. HTTP 402, `Payment Required`, daily credit errors, and JSON-RPC `-32005` quota errors disable that key until `QUOTA_COOLDOWN_MS` (by default the next 00:00 UTC). A 401 or 403 that names an invalid project id disables that key the same way. The chunk is tried again on the next healthy key and does not consume a `MAX_ATTEMPTS` slot. When every key is disabled, the process logs the earliest re-enable time, waits, and resumes from the last committed checkpoint. A bad Mongo configuration or a non-endpoint fatal response still exits non-zero. Provider errors such as "more than 10000 results" or "query timeout" shrink the window by half, then grow it again after quiet chunks. The chunk cursor advances only after the Mongo ack and the checkpoint rename.

Logs are JSON via pino (pretty when stdout is a terminal). Each committed chunk records the endpoint label (host and index, never the project id), block range, event count, and latency. `data/metrics.json` is the current process only: request counts per endpoint, chunks, events, shrinks, and circuit state. It is rewritten on each run.

Redirects are rejected so a project id in the URL path is not forwarded.

## Optional file sinks

MongoDB is the store the checkpoint waits on. NDJSON and SQLite are off unless you turn them on.

```bash
NDJSON=true
SQLITE=true
```

| Path | Contents |
| --- | --- |
| `data/approvals.ndjson` | One JSON object per approval. `value` is the uint256 string. |
| `data/approvals.sqlite` | Same rows, `INSERT OR IGNORE` on `(transaction_hash, log_index)` |
| `data/checkpoint.json` | Resume cursor |
| `data/metrics.json` | Counters for this process |

NDJSON lines are written to a temp file and appended after fsync. The file is a stream, not an array accumulated in RAM. With `SQLITE=true` the NDJSON file is written too, and both commit with the chunk.

## Memory

Peak use is one `eth_getLogs` body (capped by `MAX_BODY_BYTES`, and by Infura's result limit) plus a Mongo batch of at most `MONGODB_BATCH_SIZE` documents per open month. There is no map of historical approvals. Deduping is the Mongo unique index and, when enabled, the SQLite primary key. The only long-lived set is the names of collections that already have indexes, one entry per token per month.

Tokens are scanned one after another so a second token does not allocate another log body.

## Logs and progress

```bash
LOG_LEVEL=info
LOG_PRETTY=false   # force JSON even on a terminal
```

On a terminal the scanner also prints a single updating status line to stderr.

## Tests

`npm test` uses a mocked RPC and a mocked Mongo driver. It does not call Infura or a database. It covers log decoding, the chunk planner, endpoint rotation and backoff, Mongo partition names and bounded batches, checkpoint ordering, resume, and the CLI's missing-config errors.

```bash
npm test
npm run smoke
npm run dry-run
```
