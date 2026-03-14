"""
storage.py
Persistence layer.
- PostgreSQL: wallet_edges table (graph storage)
- Redis:      cluster cache + rate limiting
"""

import os
import json
import logging
from typing import Optional
from datetime import timedelta

logger = logging.getLogger(__name__)

# ── Optional imports (fail gracefully if not installed) ──────────────────
try:
    import psycopg2
    import psycopg2.extras
    HAS_PG = True
except ImportError:
    HAS_PG = False
    logger.warning("psycopg2 not installed — PostgreSQL storage disabled")

try:
    import redis
    HAS_REDIS = True
except ImportError:
    HAS_REDIS = False
    logger.warning("redis not installed — caching disabled")


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS wallet_edges (
    id           BIGSERIAL PRIMARY KEY,
    from_wallet  TEXT      NOT NULL,
    to_wallet    TEXT      NOT NULL,
    token        TEXT      NOT NULL,
    token_symbol TEXT,
    amount       NUMERIC,
    usd_value    NUMERIC,
    timestamp    BIGINT    NOT NULL,
    signature    TEXT      UNIQUE,
    tx_type      TEXT,
    program      TEXT,
    created_at   TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_we_from    ON wallet_edges (from_wallet);
CREATE INDEX IF NOT EXISTS idx_we_to      ON wallet_edges (to_wallet);
CREATE INDEX IF NOT EXISTS idx_we_token   ON wallet_edges (token);
CREATE INDEX IF NOT EXISTS idx_we_ts      ON wallet_edges (timestamp);
"""


class Storage:
    """
    Thin wrapper around PostgreSQL + Redis.
    Both are optional — tool works without them (in-memory only).
    """

    def __init__(
        self,
        pg_dsn:    Optional[str] = None,
        redis_url: Optional[str] = None,
    ):
        self.pg    = None
        self.cache = None

        # PostgreSQL
        if HAS_PG:
            dsn = pg_dsn or os.environ.get("DATABASE_URL")
            if dsn:
                try:
                    self.pg = psycopg2.connect(dsn)
                    self._init_schema()
                    logger.info("PostgreSQL connected")
                except Exception as e:
                    logger.warning(f"PostgreSQL connect failed: {e}")

        # Redis
        if HAS_REDIS:
            url = redis_url or os.environ.get("REDIS_URL")
            if url:
                try:
                    self.cache = redis.from_url(url, decode_responses=True)
                    self.cache.ping()
                    logger.info("Redis connected")
                except Exception as e:
                    logger.warning(f"Redis connect failed: {e}")

    # ── PostgreSQL ────────────────────────────────────────────────────────

    def save_edges(self, edges: list) -> int:
        """Bulk upsert WalletEdge list. Returns number of rows inserted."""
        if not self.pg:
            return 0

        rows = [
            (
                e.from_wallet, e.to_wallet, e.token,
                e.token_symbol, e.amount, e.usd_value,
                e.timestamp, e.signature, e.tx_type, e.program,
            )
            for e in edges
        ]

        sql = """
            INSERT INTO wallet_edges
              (from_wallet, to_wallet, token, token_symbol, amount,
               usd_value, timestamp, signature, tx_type, program)
            VALUES %s
            ON CONFLICT (signature) DO NOTHING
        """

        try:
            with self.pg.cursor() as cur:
                psycopg2.extras.execute_values(cur, sql, rows)
            self.pg.commit()
            logger.debug(f"Saved {len(rows)} edges to PostgreSQL")
            return len(rows)
        except Exception as e:
            self.pg.rollback()
            logger.error(f"save_edges failed: {e}")
            return 0

    def get_edges_for_wallet(self, wallet: str, limit: int = 5000) -> list[dict]:
        """Load all edges touching a wallet from the DB."""
        if not self.pg:
            return []

        sql = """
            SELECT from_wallet, to_wallet, token, token_symbol,
                   amount, timestamp, signature, tx_type, program
            FROM wallet_edges
            WHERE from_wallet = %s OR to_wallet = %s
            ORDER BY timestamp DESC
            LIMIT %s
        """
        try:
            with self.pg.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(sql, (wallet, wallet, limit))
                return [dict(row) for row in cur.fetchall()]
        except Exception as e:
            logger.error(f"get_edges_for_wallet failed: {e}")
            return []

    # ── Redis cache ───────────────────────────────────────────────────────

    def cache_cluster(self, wallet: str, data: dict, ttl_sec: int = 300) -> None:
        if not self.cache:
            return
        key = f"cluster:{wallet}"
        try:
            self.cache.setex(key, ttl_sec, json.dumps(data))
        except Exception as e:
            logger.debug(f"cache_cluster failed: {e}")

    def get_cached_cluster(self, wallet: str) -> Optional[dict]:
        if not self.cache:
            return None
        key = f"cluster:{wallet}"
        try:
            raw = self.cache.get(key)
            return json.loads(raw) if raw else None
        except Exception:
            return None

    def rate_limit_check(self, api_key: str, max_per_hour: int = 100) -> bool:
        """
        Returns True if the API key is within rate limit.
        Uses Redis INCR + TTL pattern.
        """
        if not self.cache:
            return True     # no Redis → no rate limit
        key = f"rl:{api_key}"
        try:
            count = self.cache.incr(key)
            if count == 1:
                self.cache.expire(key, 3600)   # 1 hour window
            return count <= max_per_hour
        except Exception:
            return True

    # ── internal ──────────────────────────────────────────────────────────

    def _init_schema(self) -> None:
        with self.pg.cursor() as cur:
            cur.execute(SCHEMA_SQL)
        self.pg.commit()
        logger.debug("Schema initialized")
