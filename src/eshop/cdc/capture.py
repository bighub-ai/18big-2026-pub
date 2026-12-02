"""Session 10 – Change Data Capture applied to a Delta target.

A change feed carries INSERT/UPDATE/DELETE operations from a source system. We apply it to a Delta
table: upserts via MERGE, deletes via a predicate delete. Delta's ACID log makes this safe.
"""

from __future__ import annotations

import shutil
from pathlib import Path

import polars as pl
from deltalake import DeltaTable, write_deltalake

from eshop.config import settings


def apply_cdc(changes: pl.DataFrame, target: Path) -> dict:
    """Apply a change feed (columns of the table + `op` in I/U/D) to a Delta table."""
    dt = DeltaTable(str(target))
    # A change feed mixes operations. Route inserts/updates to a MERGE, deletes to a delete.
    upserts = changes.filter(pl.col("op").is_in(["I", "U"])).drop("op")
    deletes = changes.filter(pl.col("op") == "D")

    if upserts.height:
        (
            dt.merge(
                source=upserts.to_arrow(),
                predicate="t.order_id = s.order_id",
                source_alias="s",
                target_alias="t",
            )
            .when_matched_update_all()
            .when_not_matched_insert_all()
            .execute()
        )

    for oid in deletes["order_id"].to_list():
        dt.delete(f"order_id = {oid}")

    return {"upserts": upserts.height, "deletes": deletes.height}


def demo_cdc() -> dict:
    """Seed a small Delta orders table from Silver, then apply an insert/update/delete feed."""
    # read the current Silver orders (Delta) and keep a compact schema
    from eshop.silver.delta_io import read_delta

    orders = read_delta(settings.silver_dir / "orders").select(
        ["order_id", "customer_id", "status"]
    )
    target = settings.silver_dir / "orders_cdc"
    if target.exists():
        shutil.rmtree(target)
    write_deltalake(str(target), orders.to_arrow(), mode="overwrite")
    before = read_delta(target).height

    existing = orders.sort("order_id")
    upd_id = int(existing["order_id"][0])
    del_id = int(existing["order_id"][1])
    new_id = int(existing["order_id"].max()) + 1

    changes = pl.DataFrame(
        {
            "order_id": [upd_id, del_id, new_id],
            "customer_id": [1, 1, 1],
            "status": ["SHIPPED", "CANCELLED", "NEW"],
            "op": ["U", "D", "I"],
        }
    )
    stats = apply_cdc(changes, target)

    after = read_delta(target)
    return {
        "before": before,
        "after": after.height,
        "deleted_gone": after.filter(pl.col("order_id") == del_id).height == 0,
        "inserted_present": after.filter(pl.col("order_id") == new_id).height == 1,
        "updated_status": after.filter(pl.col("order_id") == upd_id)["status"].item(),
        **stats,
    }
