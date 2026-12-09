"""Small helpers so the notebook stays focused on the streaming logic."""
import shutil
from pathlib import Path

import psycopg2
import psycopg2.extras
from pyspark.sql import SparkSession

KAFKA = "kafka:9092"
LAKE = "/data"
PG = dict(host="postgres", dbname="shop", user="lab", password="lab")


def get_spark():
    return (
        SparkSession.builder.appName("lab1")
        .master("local[4]")
        .config("spark.driver.memory", "2g")
        .config("spark.scheduler.mode", "FAIR")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def stop_all(spark):
    for q in spark.streams.active:
        q.stop()


def reset_lab(spark):
    """Stop queries and delete lab output so you can restart from scratch."""
    stop_all(spark)
    for sub in ("silver", "chk", "lab2", "lab3"):
        shutil.rmtree(Path(LAKE) / sub, ignore_errors=True)
    conn = psycopg2.connect(**PG)
    try:
        with conn, conn.cursor() as cur:
            cur.execute("TRUNCATE revenue_per_minute")
    finally:
        conn.close()


def _poll(check, what, timeout):
    import time

    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if check():
                return True
        except Exception:
            pass
        time.sleep(3)
    print(f"Nothing in {what} after {timeout}s: is the simulator running? Check the Spark UI (http://localhost:4040)")
    return False


def wait_for_delta(spark, path, min_rows=200, timeout=150):
    return _poll(lambda: spark.read.format("delta").load(path).count() >= min_rows, path, timeout)


def wait_for_pg(table="revenue_per_minute", timeout=150):
    return _poll(lambda: len(pg_query(f"SELECT 1 FROM {table} LIMIT 1")) > 0, table, timeout)


def wait_for_topic(spark, topic, timeout=150):
    def has_messages():
        df = (
            spark.read.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA)
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .load()
        )
        return df.limit(1).count() > 0

    return _poll(has_messages, f"topic {topic}", timeout)


def wait_for_rows(spark, table, timeout=120):
    """Wait until a memory-sink table has rows (the first micro-batch can take a while)."""
    import time

    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if spark.table(table).count() > 0:
                return True
        except Exception:
            pass
        time.sleep(3)
    print(f"No rows in {table} after {timeout}s: check the Spark UI (http://localhost:4040)")
    return False


def kafka_peek(spark, topic, n=5, contains=None):
    from pyspark.sql import functions as F

    df = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .load()
        .selectExpr("CAST(key AS STRING) AS key", "CAST(value AS STRING) AS value", "partition", "offset")
    )
    if contains:
        df = df.filter(F.col("value").contains(contains))
    print(f"{topic}: {df.count()} messages, showing the last {n}")
    df.orderBy(F.col("offset").desc()).limit(n).show(truncate=False)


def pg_query(sql):
    import pandas as pd

    conn = psycopg2.connect(**PG)
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            cols = [d[0] for d in cur.description]
            return pd.DataFrame(cur.fetchall(), columns=cols)
    finally:
        conn.close()


def upsert_revenue(batch_df, batch_id):
    """foreachBatch sink: needs columns window, category, revenue, orders."""
    rows = [
        (r.window.start, r.window.end, r.category, float(r.revenue), int(r.orders))
        for r in batch_df.collect()
    ]
    if not rows:
        return
    conn = psycopg2.connect(**PG)
    try:
        with conn, conn.cursor() as cur:
            psycopg2.extras.execute_values(
                cur,
                "INSERT INTO revenue_per_minute (window_start, window_end, category, revenue, orders) "
                "VALUES %s ON CONFLICT (window_start, category) DO UPDATE SET "
                "window_end = EXCLUDED.window_end, revenue = EXCLUDED.revenue, orders = EXCLUDED.orders",
                rows,
            )
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Lab 2: controlled events (JSON files) so you can predict exactly what Spark does
# ---------------------------------------------------------------------------
_lab2 = {"dir": None, "n": 0, "log": []}
_seen = {}


def lab2_new_run(spark):
    """Stop all queries and start a clean input folder. Returns (input_path, checkpoint_path)."""
    import time

    stop_all(spark)
    run = Path(LAKE) / "lab2" / str(int(time.time() * 1000))
    (run / "in").mkdir(parents=True)
    _lab2.update(dir=run, n=0, log=[])
    return str(run / "in"), str(run / "chk")


def lab2_send(events):
    """Drop one file of events. Each event: (event_id, "HH:MM:SS") or (event_id, "HH:MM:SS", amount)."""
    import json
    import os

    _lab2["n"] += 1
    lines = []
    for e in events:
        event_id, hhmmss = e[0], e[1]
        amount = e[2] if len(e) > 2 else 10.0
        lines.append(
            json.dumps(
                {"event_id": event_id, "event_time": f"2026-01-01T{hhmmss}Z", "user_id": "u1", "amount": amount}
            )
        )
    target = _lab2["dir"] / "in" / f"batch_{_lab2['n']:03d}.json"
    tmp = target.with_name("." + target.name)  # Spark ignores files starting with a dot
    tmp.write_text("\n".join(lines) + "\n", encoding="utf-8")
    os.replace(tmp, target)


def lab2_sink(batch_df, batch_id):
    """foreachBatch sink: remembers what each micro-batch emitted so lab2_run can print it."""
    rows = batch_df.collect()
    if rows:
        _lab2["log"].append((batch_id, rows))


def _fmt_row(row):
    parts = []
    for key, value in row.asDict().items():
        if value is None:
            continue
        if key == "window":
            parts.append(f"window {value.start:%H:%M}-{value.end:%H:%M}")
        elif hasattr(value, "strftime"):
            parts.append(f"{key}={value:%H:%M:%S}")
        else:
            parts.append(f"{key}={value}")
    return "  ".join(parts)


def lab2_stats(q):
    """Totals read from the query progress: watermark, max event time seen, state rows, rows dropped as late."""
    st = _seen.setdefault(q.id, {"last": -1, "dropped": 0, "max": None, "wm": None, "state": 0})
    for p in q.recentProgress:
        if p["batchId"] <= st["last"]:
            continue
        st["last"] = p["batchId"]
        ops = p.get("stateOperators") or []
        st["dropped"] += sum(o.get("numRowsDroppedByWatermark", 0) for o in ops)
        st["state"] = sum(o.get("numRowsTotal", 0) for o in ops)
        et = p.get("eventTime") or {}
        st["max"] = max(filter(None, [st["max"], et.get("max")]), default=None)
        st["wm"] = et.get("watermark") or st["wm"]
    return st


def _clock(ts):
    return ts[11:19] if ts else "-"


def _stats_line(q):
    st = lab2_stats(q)
    return (
        f"max event time {_clock(st['max'])} | watermark {_clock(st['wm'])} | "
        f"state rows {st['state']} | dropped as late so far {st['dropped']}"
    )


def lab2_run(q):
    """Process everything sent so far, then print what was emitted and the watermark/state numbers."""
    import time

    q.processAllAvailable()
    time.sleep(3)  # lets the extra micro-batch that applies the new watermark run
    q.processAllAvailable()
    log = list(_lab2["log"])
    _lab2["log"].clear()
    if not log:
        print("emitted: nothing")
    for batch_id, rows in log:
        for line in sorted(_fmt_row(r) for r in rows):
            print(f"emitted (batch {batch_id}): {line}")
    print(_stats_line(q))


def lab2_watch(q, seconds=60, every=10):
    """Print the watermark, state size and late-dropped rows of a running query."""
    import time

    end = time.time() + seconds
    while time.time() < end:
        time.sleep(every)
        print(_stats_line(q))


# ---------------------------------------------------------------------------
# Lab 3: storage formats, partitioning, cache, small files
# ---------------------------------------------------------------------------
LAB3 = f"{LAKE}/lab3"


def lab3_make_data(spark, rows=2_000_000):
    """Write `rows` generated click events as JSON in /data/lab3/json (once). Same data for everyone."""
    from pyspark.sql import functions as F

    path = f"{LAB3}/json"
    if (Path(path) / "_SUCCESS").exists():
        print(f"{path} already exists, nothing to do")
        return path

    def pick(values, modulo):
        return F.element_at(F.array(*[F.lit(v) for v in values]), (F.col("id") % modulo + 1).cast("int"))

    df = (
        spark.range(rows)
        .withColumn("event_id", F.concat(F.lit("e"), F.col("id").cast("string")))
        .withColumn("user_id", F.concat(F.lit("u"), (F.col("id") % 5000).cast("string")))
        .withColumn("category", pick(["books", "games", "home", "sport", "toys", "music"], 6))
        .withColumn("country", pick(["FR", "DE", "ES", "IT", "UK"], 5))
        .withColumn("event_type", pick(["view", "view", "view", "cart", "purchase"], 5))
        .withColumn("amount", F.round(F.rand(1) * 100, 2))
        .withColumn("event_time", F.expr("timestamp'2026-12-01 00:00:00' + make_interval(0, 0, 0, 0, 0, 0, id % 604800)"))
        .withColumn("day", F.to_date("event_time"))
        .drop("id")
    )
    df.write.mode("overwrite").json(path)
    print(f"wrote {rows} events to {path}")
    return path


def lab3_size_mb(path):
    """Total size of a folder in MB."""
    total = sum(f.stat().st_size for f in Path(path).rglob("*") if f.is_file())
    if not Path(path).exists():
        raise FileNotFoundError(f"{path} does not exist: did you finish the TODO above?")
    return round(total / 1e6, 1)


def lab3_files(path, suffix=""):
    """Number of data files (name ends with `suffix`) in a folder tree."""
    return sum(1 for f in Path(path).rglob("*") if f.is_file() and f.name.endswith(suffix) and not f.name.startswith((".", "_")))


def lab3_time(fn, runs=3):
    """Run fn `runs` times and return the best time in seconds (the first run is slower: disk and JVM warm up)."""
    import time

    best = None
    for _ in range(runs):
        start = time.time()
        result = fn()
        took = time.time() - start
        if result is Ellipsis:
            raise NotImplementedError("A TODO is still `...`: replace it")
        best = took if best is None else min(best, took)
    return round(best, 2)


# ---------------------------------------------------------------------------
# Lab 4: Bronze / Silver / Gold with Delta (controlled order events)
# ---------------------------------------------------------------------------
LAB4 = f"{LAKE}/lab4"
_LAB4_CATEGORIES = ["books", "games", "home", "sport", "toys", "music"]


def lab4_reset(spark):
    """Stop queries and start from an empty /data/lab4."""
    stop_all(spark)
    spark.catalog.clearCache()
    shutil.rmtree(LAB4, ignore_errors=True)
    Path(LAB4).mkdir(parents=True)


def _lab4_event(i, status, hour, factor=1):
    import json

    return json.dumps(
        {
            "order_id": f"o{i:04d}",
            "user_id": f"u{i % 50}",
            "category": _LAB4_CATEGORIES[i % 6],
            "status": status,
            "amount": float((10 + (i * 7) % 90) * factor),
            "updated_at": f"2026-12-09T{hour:02d}:{i // 60:02d}:{i % 60:02d}Z",
        }
    )


def lab4_lines(n):
    """Raw JSON lines of batch n (1, 2 or 3), as they would arrive from Kafka. Deterministic."""
    if n == 1:
        lines = [_lab4_event(i, "created", 9) for i in range(1, 901)]
        lines += [_lab4_event(i, "created", 9) for i in range(1, 101)]  # 100 exact duplicates
        bad = ['{"order_id": "o9001", "status": "created"', "garbage", '{"user_id": "u1", "amount": 5.0}'] * 5
    elif n == 2:
        lines = [_lab4_event(i, "paid", 10) for i in range(1, 401)]  # 400 orders get paid
        lines += [_lab4_event(i, "created", 11) for i in range(901, 1201)]  # 300 new orders
        lines += [_lab4_event(i, "created", 9) for i in range(1, 6)]  # 5 retransmitted old events
        bad = ['{"order_id": "o9002", "amount": "N/A", "status": "paid", "updated_at": "2026-12-09T10:00:00Z"}'] * 5
    elif n == 3:
        lines = [_lab4_event(i, "paid", 12, factor=100) for i in range(401, 701)]  # amounts in cents: producer bug
        lines += [_lab4_event(i, "created", 9) for i in range(6, 11)]  # 5 stale events for orders already paid
        bad = []
    else:
        raise ValueError("batch must be 1, 2 or 3")
    # Spread the malformed lines among the good ones, deterministically.
    out = []
    step = max(1, len(lines) // (len(bad) + 1))
    for k, line in enumerate(lines):
        out.append(line)
        if bad and (k + 1) % step == 0:
            out.append(bad.pop())
    out.extend(bad)
    return out


def lab4_batch(spark, n):
    """Batch n as a DataFrame with columns raw (the JSON line, untouched) and batch."""
    rows = [(line, n) for line in lab4_lines(n)]
    return spark.createDataFrame(rows, "raw string, batch int")


# ---------------------------------------------------------------------------
# Lab 5: serving (dashboard, API with a cache, alert consumer)
# ---------------------------------------------------------------------------
_lab5 = {"server": None}


def _lab5_clicks(spark):
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    schema = T.StructType(
        [
            T.StructField("event_id", T.StringType()),
            T.StructField("event_time", T.TimestampType()),
            T.StructField("user_id", T.StringType()),
            T.StructField("session_id", T.StringType()),
            T.StructField("event_type", T.StringType()),
            T.StructField("product_id", T.StringType()),
            T.StructField("category", T.StringType()),
            T.StructField("country", T.StringType()),
            T.StructField("amount", T.DoubleType()),
        ]
    )
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("subscribe", "clicks")
        .option("startingOffsets", "latest")
        .load()
    )
    return (
        raw.select(F.from_json(F.col("value").cast("string"), schema).alias("e"))
        .select("e.*")
        .filter(F.col("event_time").isNotNull())
    )


def lab5_start_kpi(spark):
    """Streaming query: purchases per minute and category from Kafka into the Postgres table revenue_per_minute."""
    import time

    from pyspark.sql import functions as F

    kpi = (
        _lab5_clicks(spark)
        .filter(F.col("event_type") == "purchase")
        .withWatermark("event_time", "2 minutes")
        .groupBy(F.window("event_time", "1 minute"), "category")
        .agg(F.sum("amount").alias("revenue"), F.count("*").alias("orders"))
    )
    return (
        kpi.writeStream.outputMode("update")
        .trigger(processingTime="5 seconds")
        .foreachBatch(upsert_revenue)
        .option("checkpointLocation", f"{LAKE}/chk/lab5_kpi_{int(time.time())}")
        .queryName("lab5_kpi")
        .start()
    )


def lab5_start_alerts(spark):
    """Streaming query: purchases above 1500 are published as JSON on the Kafka topic alerts."""
    import time

    from pyspark.sql import functions as F

    high = _lab5_clicks(spark).filter((F.col("event_type") == "purchase") & (F.col("amount") > 1500))
    out = high.select(
        F.col("user_id").alias("key"),
        F.to_json(F.struct("event_id", "event_time", "user_id", "category", "amount")).alias("value"),
    )
    return (
        out.writeStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("topic", "alerts")
        .trigger(processingTime="5 seconds")
        .option("checkpointLocation", f"{LAKE}/chk/lab5_alerts_{int(time.time())}")
        .queryName("lab5_alerts")
        .start()
    )


def lab5_serve(fn, port=8000):
    """Serve fn(path, params) -> dict as JSON on http://localhost:8000 (a background thread of this notebook)."""
    import json
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from urllib.parse import parse_qs, urlparse

    lab5_stop_api()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            url = urlparse(self.path)
            try:
                body, code = json.dumps(fn(url.path, {k: v[0] for k, v in parse_qs(url.query).items()})), 200
            except Exception as e:  # the API must answer even when the handler is wrong
                body, code = json.dumps({"error": f"{type(e).__name__}: {e}"}), 500
            data = body.encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    _lab5["server"] = server
    print(f"API on http://localhost:{port}")


def lab5_stop_api():
    if _lab5["server"] is not None:
        _lab5["server"].shutdown()
        _lab5["server"].server_close()
        _lab5["server"] = None


def lab5_consume(handle, seconds=60, from_offsets=None):
    """Read the topic alerts for `seconds` and call handle(alert_dict) for each message.

    By default it starts at the end of the topic (only new alerts). Pass the offsets returned by a
    previous call to replay the same messages. Returns the start offsets (partition -> offset)."""
    import json
    import time

    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer({"bootstrap.servers": KAFKA, "group.id": f"lab5-{int(time.time() * 1000)}", "enable.auto.commit": False})
    if from_offsets is None:
        from_offsets = {p: consumer.get_watermark_offsets(TopicPartition("alerts", p))[1] for p in range(3)}
    consumer.assign([TopicPartition("alerts", p, o) for p, o in from_offsets.items()])
    end = time.time() + seconds
    try:
        while time.time() < end:
            msg = consumer.poll(1.0)
            if msg is None or msg.error():
                continue
            handle(json.loads(msg.value()))
    finally:
        consumer.close()
    return from_offsets
