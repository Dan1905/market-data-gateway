# candle-service

A separate consumer of the gateway's `normalized-market-data` topic. It turns trades into
one-minute OHLCV candles and publishes them to `candles-1m`.

It exists to show the gateway's topic contract working for a real consumer, while the
gateway itself stays pure middleware. It depends only on the published contract
(`../src/main/resources/static/asyncapi.yaml`), never on the gateway's classes. Its own
output contract is [`asyncapi.yaml`](asyncapi.yaml).

Plain Java 21 with the Kafka client and Jackson, and no Spring, so it stays small next to
the gateway and Redpanda on a 1 GB instance.

## What a candle is

```json
{"exchange":"KRAKEN","symbol":"BTC-USD","interval":"1m",
 "openTime":"2026-12-14T14:16:00Z","closeTime":"2026-12-14T14:17:00Z",
 "open":46903.6,"high":46911.2,"low":46898.1,"close":46907.0,
 "volume":1.84467320,"quoteVolume":86524.103841700,"trades":114,"backfilledTrades":0}
```

The key is `KRAKEN:BTC-USD:2026-12-14T14:16:00Z`. The topic is **compacted**, so the latest
record for a key is the candle: read it as a table, not a stream.

## The three things that make it correct

| Problem | What happens |
|---|---|
| **Repeated trades.** The gateway delivers at least once (producer retries, DLQ replays). | Each candle remembers the `eventId`s it has counted; a repeat changes nothing. |
| **Late trades.** Gap recovery delivers missed trades minutes later, flagged `backfilled`. | The candle stays open for corrections for `CANDLE_RETENTION` (1 h). A late trade marks it changed and it is republished, corrected. Open and close come from execution time, then trade id, never arrival order. |
| **Restarts.** Candles live in memory. | No offsets are kept. On start it re-reads the last hour of trades, rebuilds the candles, and publishes **nothing** until it has caught up. Resuming from an offset would publish half a minute's candle over the full one. |

Every field is a pure function of the distinct trades in the minute, so publishing a candle
again is always safe. Prices and volumes are `BigDecimal` from end to end.

## Configuration (environment variables)

| Variable | Default | Meaning |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:19092` | broker |
| `INPUT_TOPIC` / `OUTPUT_TOPIC` | `normalized-market-data` / `candles-1m` | |
| `CANDLE_RETENTION` | `PT1H` | correction window, and how far back a start re-reads (max `PT23H`: the input keeps 24 h) |
| `PUBLISH_INTERVAL` | `PT1S` | at most one publish per changed candle per interval |
| `CLOCK_SKEW_MARGIN` | `PT1M` | extra re-read on start, for venue clocks ahead of the broker's |
| `OUTPUT_PARTITIONS` / `OUTPUT_REPLICATION` / `OUTPUT_RETENTION` | `3` / `1` / `P7D` | used when it creates the output topic |
| `HTTP_PORT` | `8080` | `/health` and `/metrics` (Prometheus text), inside the container only |

Metrics: `candles_trades_total{result=added|duplicate|too_late|invalid}`,
`candles_published_total`, `candles_publish_failures_total`, `candles_open`,
`candles_warming_up`.

## Build and test

```bash
mvn clean verify          # 23 unit + 5 Testcontainers tests, 85% line coverage gate (needs Docker)
mvn clean test            # unit only
make candles              # (repo root, stack running) tail the candles topic
```

It runs in the compose stack as `candle-service`, with no published port.

## Measured

- **Live** (all three venues, BTC): about 80 MB, about 1% of a core.
- **Restart in the middle of a minute, on live data:** 6,162 candle versions were published,
  and no candle's trade count ever went down. It rebuilt 12 candles in under 2 s before
  publishing.
- **Peak:** 500,000 trades in the correction window (about 5× the live rate), 20 symbols:
  **99 MB** under the 112 MB limit, with no out-of-memory kill and every trade counted. The
  first version took 123 MB. Storing seen ids as raw longs (`UuidSet`) in place of
  `HashSet<UUID>`, plus a 40 MB heap, brought it down.

## Limits, on purpose

- **One instance.** It reads every partition itself (`assign`, no consumer group). Two
  would publish every candle twice: harmless on a compacted topic, but pointless. Scaling
  out would mean splitting symbols between instances.
- A trade more than `CANDLE_RETENTION` late is counted as `too_late` and not applied: past
  that point it can no longer be checked against the trades already counted.
