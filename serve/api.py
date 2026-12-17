"""GET /risk/{user_id}, backed by Redis then Postgres."""

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

import psycopg2
import redis


REDIS = redis.Redis(host="redis", port=6379, decode_responses=True)
PG = dict(host="postgres", dbname="shop", user="lab", password="lab")


def ensure_table():
    conn = psycopg2.connect(**PG)
    try:
        with conn, conn.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS fraud_per_user (
                    window_start TIMESTAMP NOT NULL,
                    window_end TIMESTAMP NOT NULL,
                    user_id TEXT NOT NULL,
                    purchases BIGINT NOT NULL,
                    amount_sum DOUBLE PRECISION NOT NULL,
                    fraud_score INTEGER NOT NULL,
                    updated_at TIMESTAMP NOT NULL DEFAULT now(),
                    PRIMARY KEY (window_start, user_id)
                )
                """
            )
    finally:
        conn.close()


def postgres_score(user_id):
    conn = psycopg2.connect(**PG)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT fraud_score, purchases, amount_sum
                FROM fraud_per_user
                WHERE user_id = %s
                ORDER BY window_start DESC
                LIMIT 1
                """,
                (user_id,),
            )
            row = cur.fetchone()
    finally:
        conn.close()

    if row is None:
        return {
            "user_id": user_id,
            "fraud_score": 0,
            "purchases": 0,
            "amount_sum": 0.0,
        }
    return {
        "user_id": user_id,
        "fraud_score": int(row[0]),
        "purchases": int(row[1]),
        "amount_sum": round(float(row[2]), 2),
    }


def risk_score(user_id):
    key = f"risk:{user_id}"
    cached = REDIS.get(key)
    if cached is not None:
        return json.loads(cached), "hit"

    value = postgres_score(user_id)
    REDIS.set(key, json.dumps(value), ex=60)
    return value, "miss"


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        parts = urlparse(self.path).path.strip("/").split("/")
        if len(parts) == 2 and parts[0] == "risk":
            value, cache = risk_score(parts[1])
            body = dict(value, cache=cache)
            status = 200
        else:
            body = {"error": "unknown path"}
            status = 404

        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    ensure_table()
    print("Risk API listening on port 8000")
    ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
