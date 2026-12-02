# Session 10 — Streaming and Change Data Capture

**Syllabus:** topic 2 (queues) + topic 7 (CDC) · **Layer:** Bronze/Silver (streaming)

## Goal

Students understand queue and CDC concepts and can implement them locally.

## Theory (~40 min)

- **Event streaming:** event, topic, producer, consumer, **offset, ordering, partitioning,
  idempotence, replay**, at-least/exactly-once. Kafka / Event Hub / Redpanda.
- **CDC:** INSERT/UPDATE/DELETE, before/after image, log-based vs. query-based, Debezium.

## Practice (~45 min): start the final project

There is **no fill-in exercise** this session. The streaming and CDC code in `src/eshop/streaming/`
and `src/eshop/cdc/` is complete: run it, read it, and compare it with the lecture.

```bash
uv run eshop stream        # produce events → consume by offset → consume again (0 = idempotent)
uv run eshop silver        # if needed (CDC seeds from Silver orders)
uv run eshop cdc-demo      # apply insert/update/delete to a Delta table
```

Then use the rest of the time to **start your final project**: [FINAL-PROJECT.md](FINAL-PROJECT.md).

1. Pick a ticket: **ESHOP-101 Product reviews** or **ESHOP-102 Product returns**.
2. `uv run eshop datagen` and look at your raw file (`data/raw/reviews.csv` or `returns.csv`) in DuckDB.
   Find the problems the ticket lists.
3. Register the source in `src/eshop/ingestion/sources.yml` and land it in Bronze (`uv run eshop ingest`).
4. Write `contracts/<table>.yml` and check in Dagster that `<table>_contract` appears and passes.

## Deliverable / checkpoint

- The streaming and CDC demos run (`eshop stream`, `eshop cdc-demo`); the final project is started
  (the new source lands in Bronze, its contract check passes).
- **checkpoint-10** = this state (the reference code; no student changes).
