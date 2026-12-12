"""PySpark Bronze -> Silver -> Gold Batch ETL pipeline for QuickCart."""

from __future__ import annotations

import json
import logging
import os
import sys
import shutil
from pathlib import Path

import numpy as np
import pandas as pd

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

try:
    from pyspark.sql import SparkSession, functions as F
    from pyspark.sql.types import DoubleType, StringType
    from pyspark.sql.window import Window
except ImportError:
    SparkSession = None
    F = DoubleType = StringType = Window = None

from backend.bronze_sink import seed_bronze_from_raw
from backend.config import BRONZE_DIR, DATA_DIR, GOLD_DIR, SILVER_DIR
from backend.geo import haversine_km, latlon_to_h3

logging.basicConfig(level=logging.INFO, format="%(asctime)s [batch-etl] %(message)s")
logger = logging.getLogger(__name__)


def _read_bronze_table(name: str) -> pd.DataFrame:
    root = BRONZE_DIR / name
    paths = ([root / "seed_history.parquet"] if (root / "seed_history.parquet").exists() else [])
    paths += sorted(root.glob("date=*/*.parquet"))
    frames = [pd.read_parquet(path) for path in paths]
    return pd.concat(frames, ignore_index=True, sort=False) if frames else pd.DataFrame()


def _write_local_parquet(frame: pd.DataFrame, target: Path) -> None:
    # Match Spark's overwrite behavior for generated Silver/Gold tables.
    if target.exists():
        shutil.rmtree(target)
    target.mkdir(parents=True, exist_ok=True)
    frame.to_parquet(target / "part-00000.parquet", index=False)


def _run_local_pandas_etl() -> dict:
    """Windows-friendly equivalent for environments without optional PySpark."""
    stores = pd.read_parquet(BRONZE_DIR / "stores_reference" / "seed_history.parquet")
    orders = _read_bronze_table("order_events")
    inventory = _read_bronze_table("inventory_events")
    bronze_orders_count = len(orders)
    bronze_inventory_count = len(inventory)
    products = pd.read_parquet(BRONZE_DIR / "product_catalogue" / "seed_history.parquet")
    items = pd.read_parquet(BRONZE_DIR / "order_items" / "seed_history.parquet")

    orders = orders.dropna(subset=["order_id", "store_id", "cart_value"]).copy()
    orders["order_id"] = orders["order_id"].astype(str)
    if "customer_id" in orders:
        orders["customer_id"] = orders["customer_id"].astype(str)
    orders = orders[orders["cart_value"].astype(float) >= 0].copy()
    orders["event_ts"] = pd.to_datetime(orders["timestamp"], utc=True, errors="coerce", format="mixed")
    orders = orders.dropna(subset=["event_ts"])
    placed_at = orders[orders["status"] == "placed"].groupby("order_id")["event_ts"].min()
    orders["event_epoch_ms"] = pd.to_numeric(orders.get("event_epoch_ms", pd.Series(index=orders.index)), errors="coerce")
    orders = orders.sort_values(["order_id", "event_ts", "event_epoch_ms"], kind="stable").drop_duplicates(["order_id"], keep="last")
    orders["status_event_ts"] = orders["event_ts"]
    orders["event_ts"] = orders["order_id"].map(placed_at).fillna(orders["event_ts"])
    orders["date"] = orders["event_ts"].dt.date.astype(str)
    orders["hour"] = orders["event_ts"].dt.hour
    orders["lat"] = pd.to_numeric(orders["lat"], errors="coerce")
    orders["lon"] = pd.to_numeric(orders["lon"], errors="coerce")
    orders["h3_index"] = [latlon_to_h3(lat, lon) for lat, lon in zip(orders["lat"], orders["lon"])]
    store_cols = stores[["store_id", "lat", "lon", "capacity"]].rename(columns={"lat":"store_lat", "lon":"store_lon", "capacity":"store_capacity"})
    orders = orders.merge(store_cols, on="store_id", how="left")
    orders["distance_km"] = [haversine_km(a,b,c,d) for a,b,c,d in zip(orders["lat"],orders["lon"],orders["store_lat"],orders["store_lon"])]
    for flag in ("weather_flag", "festival_flag"):
        if flag not in orders: orders[flag] = 0
        orders[flag] = pd.to_numeric(orders[flag], errors="coerce").fillna(0)
    orders["est_delivery_sec"] = (165 + orders["distance_km"]*55 + (orders["weather_flag"]==1)*115 + (orders["festival_flag"]==1)*60).round(1)
    orders["sla_met"] = ((orders["status"]=="delivered") & (orders["est_delivery_sec"]<=600)).astype(int)
    _write_local_parquet(orders, SILVER_DIR / "orders")

    if not items.empty and not products.empty:
        silver_items = items[items["qty"]>0].merge(products[["sku","product_name","aisle","department","unit_price_est"]],on="sku",how="left")
    else:
        silver_items = items
    _write_local_parquet(silver_items, SILVER_DIR / "order_items")

    if not inventory.empty:
        inventory = inventory.dropna(subset=["store_id","sku","reason"]).copy()
        for id_col in ("event_id", "order_id"):
            if id_col in inventory:
                inventory[id_col] = inventory[id_col].map(lambda value: str(value) if pd.notna(value) else None)
        inventory = inventory[inventory["reason"].isin(["sale","restock","damage","return"])].copy()
        bronze_inventory_valid_count = len(inventory)
        if "event_id" in inventory.columns:
            identified = inventory[inventory["event_id"].notna()].drop_duplicates("event_id")
            unlabelled = inventory[inventory["event_id"].isna()]
            inventory = pd.concat([unlabelled, identified], ignore_index=True, sort=False)
        silver_inventory_count = len(inventory)
        inventory["event_ts"] = pd.to_datetime(inventory["timestamp"], utc=True, errors="coerce", format="mixed")
        inventory = inventory.dropna(subset=["event_ts"])
        inventory["date"] = inventory["event_ts"].dt.date.astype(str)
        inventory["hour"] = inventory["event_ts"].dt.hour
    if "event_id" not in inventory.columns:
        bronze_inventory_valid_count = len(inventory)
        silver_inventory_count = len(inventory)
    _write_local_parquet(inventory, SILVER_DIR / "inventory_events")

    hourly = orders.groupby(["date","hour","store_id"],as_index=False).agg(
        total_orders=("order_id","size"),
        delivered_orders=("status",lambda v:int((v=="delivered").sum())),
        cancelled_orders=("status",lambda v:int((v=="cancelled").sum())),
        revenue=("cart_value","sum"), avg_cart_value=("cart_value","mean"),
        weather_flag=("weather_flag","max"), festival_flag=("festival_flag","max"),
    )
    hourly[["revenue","avg_cart_value"]]=hourly[["revenue","avg_cart_value"]].round(2)
    hourly=hourly.sort_values(["date","hour","store_id"])
    _write_local_parquet(hourly,GOLD_DIR/"store_hourly_metrics")

    inv=inventory.copy()
    if not inv.empty:
        inv["qty_change"]=pd.to_numeric(inv["qty_change"],errors="coerce").fillna(0)
        inv["abs_qty"]=inv["qty_change"].abs()
        stock=inv.groupby(["date","store_id"],as_index=False).agg(
            total_inv_events=("sku","size"),
            units_sold=("abs_qty",lambda v:float(v[inv.loc[v.index,"reason"]=="sale"].sum())),
            units_restocked=("qty_change",lambda v:float(v[inv.loc[v.index,"reason"]=="restock"].sum())),
            units_damaged=("abs_qty",lambda v:float(v[inv.loc[v.index,"reason"]=="damage"].sum())),
            units_returned=("qty_change",lambda v:float(v[inv.loc[v.index,"reason"]=="return"].sum())),
        )
        stock["stockout_risk_pct"] = np.where(stock["units_sold"]>0,np.maximum(0,(stock["units_sold"]-stock["units_restocked"])/stock["units_sold"]*100),0).round(2)
    else:
        stock=pd.DataFrame(columns=["date","store_id","total_inv_events","units_sold","units_restocked","units_damaged","units_returned","stockout_risk_pct"])
    _write_local_parquet(stock,GOLD_DIR/"stockout_rate")

    completed=orders[orders["status"].isin(["delivered","cancelled"])]
    sla=completed.groupby(["date","store_id"],as_index=False).agg(
        completed_orders=("order_id","size"),sla_met_orders=("sla_met","sum"),
        avg_delivery_sec=("est_delivery_sec","mean"),p95_delivery_sec=("est_delivery_sec",lambda v:float(np.percentile(v,95))),
    )
    sla[["avg_delivery_sec","p95_delivery_sec"]]=sla[["avg_delivery_sec","p95_delivery_sec"]].round(1)
    sla["sla_adherence_pct"]=(sla["sla_met_orders"]/sla["completed_orders"].clip(lower=1)*100).round(2)
    _write_local_parquet(sla,GOLD_DIR/"sla_adherence")
    summary={"bronze_orders":bronze_orders_count,"silver_orders":len(orders),"dedup_dropped_orders":max(0,bronze_orders_count-len(orders)),"bronze_inventory_events":bronze_inventory_count,"silver_inventory_events":len(inventory),"dedup_dropped_inventory_events":max(0,bronze_inventory_count-len(inventory)),"gold_store_hourly_rows":len(hourly),"gold_stockout_rows":len(stock),"gold_sla_rows":len(sla),"engine":"pandas-local-fallback"}
    (GOLD_DIR/"data_quality_report.json").write_text(json.dumps(summary,indent=2),encoding="utf-8")
    logger.info("Local batch ETL completed: %s",summary)
    return summary


def run_batch_etl() -> dict:
    """Use PySpark when installed, otherwise run the equivalent local Windows ETL."""
    if SparkSession is None:
        if not (BRONZE_DIR / "order_events" / "seed_history.parquet").exists():
            seed_bronze_from_raw()
        return _run_local_pandas_etl()
    # Ensure Bronze seed exists
    if not (BRONZE_DIR / "order_events" / "seed_history.parquet").exists():
        seed_bronze_from_raw()

    spark = (
        SparkSession.builder.appName("QuickCart-Batch-ETL")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.driver.memory", "1500m")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        # --- BRONZE READ ---
        # Read historical seed + any live date= partitions separately and union cleanly
        bronze_orders_hist = spark.read.parquet(str(BRONZE_DIR / "order_events" / "seed_history.parquet"))
        live_order_dirs = list((BRONZE_DIR / "order_events").glob("date=*"))
        if live_order_dirs:
            live_orders = spark.read.parquet(*[str(p) for p in live_order_dirs])
            common_cols = [c for c in bronze_orders_hist.columns if c in live_orders.columns]
            bronze_orders = bronze_orders_hist.select(common_cols).unionByName(
                live_orders.select(common_cols), allowMissingColumns=True
            )
        else:
            bronze_orders = bronze_orders_hist

        bronze_items = spark.read.parquet(str(BRONZE_DIR / "order_items" / "seed_history.parquet"))
        bronze_inv_hist = spark.read.parquet(str(BRONZE_DIR / "inventory_events" / "seed_history.parquet"))
        live_inv_dirs = list((BRONZE_DIR / "inventory_events").glob("date=*"))
        if live_inv_dirs:
            live_inv = spark.read.parquet(*[str(p) for p in live_inv_dirs])
            common_inv = [c for c in bronze_inv_hist.columns if c in live_inv.columns]
            bronze_inv = bronze_inv_hist.select(common_inv).unionByName(
                live_inv.select(common_inv), allowMissingColumns=True
            )
        else:
            bronze_inv = bronze_inv_hist

        bronze_stores = spark.read.parquet(str(BRONZE_DIR / "stores_reference" / "seed_history.parquet"))
        bronze_prods = spark.read.parquet(str(BRONZE_DIR / "product_catalogue" / "seed_history.parquet"))

        bronze_orders_count = bronze_orders.count()
        bronze_inv_count = bronze_inv.count()
        # The live sink is at-least-once. Deduplicate only live rows that carry
        # an event_id; historical rows have no such identifier.
        if "event_id" in bronze_inv.columns:
            identified = bronze_inv.filter(F.col("event_id").isNotNull()).dropDuplicates(["event_id"])
            unlabelled = bronze_inv.filter(F.col("event_id").isNull())
            bronze_inv = unlabelled.unionByName(identified, allowMissingColumns=True)
        silver_inventory_count = bronze_inv.count()

        # --- SILVER LAYER (cleaning, deduplication, enrichment, H3) ---
        h3_udf = F.udf(lambda la, lo: latlon_to_h3(float(la), float(lo)), StringType())
        dist_udf = F.udf(
            lambda la1, lo1, la2, lo2: haversine_km(float(la1), float(lo1), float(la2), float(lo2)),
            DoubleType(),
        )

        placed_times = (
            bronze_orders.filter(F.col("status") == "placed")
            .withColumn("_placed_at", F.to_timestamp("timestamp"))
            .groupBy("order_id")
            .agg(F.min("_placed_at").alias("order_placed_at"))
        )
        silver_orders = (
            bronze_orders.filter(
                F.col("order_id").isNotNull()
                & F.col("store_id").isNotNull()
                & (F.col("cart_value") >= 0)
            )
            .withColumn("event_ts", F.to_timestamp("timestamp"))
            .filter(F.col("event_ts").isNotNull())
            .withColumn(
                "_latest_status",
                F.row_number().over(
                    Window.partitionBy("order_id").orderBy(F.col("event_ts").desc(), F.col("event_epoch_ms").desc_nulls_last())
                ),
            )
            .filter(F.col("_latest_status") == 1)
            .drop("_latest_status")
            .withColumn("status_event_ts", F.col("event_ts"))
            .join(placed_times, on="order_id", how="left")
            .withColumn("event_ts", F.coalesce(F.col("order_placed_at"), F.col("status_event_ts")))
            .drop("order_placed_at")
            .withColumn("date", F.to_date("event_ts"))
            .withColumn("hour", F.hour("event_ts"))
            .withColumn("h3_index", h3_udf(F.col("lat"), F.col("lon")))
            .join(
                bronze_stores.select(
                    "store_id",
                    F.col("lat").alias("store_lat"),
                    F.col("lon").alias("store_lon"),
                    F.col("capacity").alias("store_capacity"),
                ),
                on="store_id",
                how="left",
            )
            .withColumn(
                "distance_km",
                dist_udf(F.col("lat"), F.col("lon"), F.col("store_lat"), F.col("store_lon")),
            )
            .withColumn(
                "est_delivery_sec",
                F.round(
                    F.lit(165.0)
                    + F.col("distance_km") * F.lit(55.0)
                    + F.when(F.col("weather_flag") == 1, 115.0).otherwise(0.0)
                    + F.when(F.col("festival_flag") == 1, 60.0).otherwise(0.0),
                    1,
                ),
            )
            .withColumn("sla_met", F.when((F.col("status") == "delivered") & (F.col("est_delivery_sec") <= 600.0), 1).otherwise(0))
        )
        silver_orders.write.mode("overwrite").parquet(str(SILVER_DIR / "orders"))

        silver_items = bronze_items.filter(F.col("qty") > 0).join(
            bronze_prods.select("sku", "product_name", "aisle", "department", "unit_price_est"),
            on="sku",
            how="left",
        )
        silver_items.write.mode("overwrite").parquet(str(SILVER_DIR / "order_items"))

        silver_inv = (
            bronze_inv.filter(
                F.col("store_id").isNotNull()
                & F.col("sku").isNotNull()
                & F.col("reason").isin("sale", "restock", "damage", "return")
            )
            .withColumn("event_ts", F.to_timestamp("timestamp"))
            .withColumn("date", F.to_date("event_ts"))
            .withColumn("hour", F.hour("event_ts"))
        )
        silver_inv.write.mode("overwrite").parquet(str(SILVER_DIR / "inventory_events"))

        silver_orders_count = silver_orders.count()

        # --- GOLD LAYER ---
        # 1. Daily/Hourly orders and revenue by store and hour
        gold_store_hourly = (
            silver_orders.groupBy("date", "hour", "store_id")
            .agg(
                F.count("*").alias("total_orders"),
                F.sum(F.when(F.col("status") == "delivered", 1).otherwise(0)).alias("delivered_orders"),
                F.sum(F.when(F.col("status") == "cancelled", 1).otherwise(0)).alias("cancelled_orders"),
                F.round(F.sum("cart_value"), 2).alias("revenue"),
                F.round(F.avg("cart_value"), 2).alias("avg_cart_value"),
                F.max("weather_flag").alias("weather_flag"),
                F.max("festival_flag").alias("festival_flag"),
            )
            .orderBy("date", "hour", "store_id")
        )
        gold_store_hourly.write.mode("overwrite").parquet(str(GOLD_DIR / "store_hourly_metrics"))

        # 2. Stock-out & damage rate per store and date
        gold_stockout = (
            silver_inv.groupBy("date", "store_id")
            .agg(
                F.count("*").alias("total_inv_events"),
                F.sum(F.when(F.col("reason") == "sale", F.abs("qty_change")).otherwise(0)).alias("units_sold"),
                F.sum(F.when(F.col("reason") == "restock", F.col("qty_change")).otherwise(0)).alias("units_restocked"),
                F.sum(F.when(F.col("reason") == "damage", F.abs("qty_change")).otherwise(0)).alias("units_damaged"),
                F.sum(F.when(F.col("reason") == "return", F.col("qty_change")).otherwise(0)).alias("units_returned"),
            )
            .withColumn(
                "stockout_risk_pct",
                F.round(
                    F.when(
                        F.col("units_sold") > 0,
                        F.greatest(F.lit(0.0), (F.col("units_sold") - F.col("units_restocked")) / F.col("units_sold") * 100.0),
                    ).otherwise(0.0),
                    2,
                ),
            )
            .orderBy("date", "store_id")
        )
        gold_stockout.write.mode("overwrite").parquet(str(GOLD_DIR / "stockout_rate"))

        # 3. SLA adherence per store and date
        gold_sla = (
            silver_orders.filter(F.col("status").isin("delivered", "cancelled"))
            .groupBy("date", "store_id")
            .agg(
                F.count("*").alias("completed_orders"),
                F.sum("sla_met").alias("sla_met_orders"),
                F.round(F.avg("est_delivery_sec"), 1).alias("avg_delivery_sec"),
                F.round(F.expr("percentile_approx(est_delivery_sec, 0.95)"), 1).alias("p95_delivery_sec"),
            )
            .withColumn(
                "sla_adherence_pct",
                F.round(F.col("sla_met_orders") / F.greatest(F.lit(1), F.col("completed_orders")) * 100.0, 2),
            )
            .orderBy("date", "store_id")
        )
        gold_sla.write.mode("overwrite").parquet(str(GOLD_DIR / "sla_adherence"))

        # 4. Data quality & pipeline audit summary
        dq_summary = {
            "bronze_orders": bronze_orders_count,
            "silver_orders": silver_orders_count,
            "dedup_dropped_orders": max(0, bronze_orders_count - silver_orders_count),
            "bronze_inventory_events": bronze_inv_count,
            "silver_inventory_events": silver_inventory_count,
            "dedup_dropped_inventory_events": max(0, bronze_inv_count - silver_inventory_count),
            "gold_store_hourly_rows": gold_store_hourly.count(),
            "gold_stockout_rows": gold_stockout.count(),
            "gold_sla_rows": gold_sla.count(),
        }
        with open(GOLD_DIR / "data_quality_report.json", "w", encoding="utf-8") as fh:
            json.dump(dq_summary, fh, indent=2)

        logger.info("Batch ETL completed: %s", dq_summary)
        return dq_summary
    finally:
        spark.stop()


if __name__ == "__main__":
    run_batch_etl()
