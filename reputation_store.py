"""
reputation_store.py
Lightweight reputation cache.
Stores cluster outcomes + per-wallet activity history in SQLite
(no external DB required — works out of the box for OSS users).

Schemas:
  cluster_history  — cluster_id, token, outcome, timestamp
  wallet_history   — wallet, token, entry_ts, buy_rank_pct, token_outcome
"""

import os
import json
import sqlite3
import logging
from dataclasses import dataclass
from typing import Optional

logger = logging.getLogger(__name__)

DEFAULT_DB = os.path.expanduser("~/.wallet-analyzer/reputation.db")


@dataclass
class ClusterRecord:
    cluster_id:  str
    token:       str
    outcome:     str          # "rug" | "success" | "unknown"
    wallet_count: int
    funding_overlap: float
    timestamp:   int

@dataclass
class WalletRecord:
    wallet:         str
    token:          str
    entry_ts:       int
    buy_rank_pct:   float     # 0.0 = earliest buyer, 1.0 = latest
    token_outcome:  str       # "rug" | "success" | "unknown"


@dataclass
class WalletReputation:
    wallet:            str
    tokens_bought:     int
    avg_entry_pct:     float   # avg buy_rank_pct — lower = consistently early
    rug_exposure_pct:  float   # fraction of tokens that rugged
    alpha_score:       float   # 0–1: low entry + low rug = high alpha
    top_tokens:        list[str]


@dataclass
class ClusterReputation:
    cluster_id:    str
    tokens_seen:   int
    rugs:          int
    successes:     int
    rug_rate:      float


class ReputationStore:
    """
    SQLite-backed reputation store.
    Zero config — creates DB at ~/.wallet-analyzer/reputation.db on first use.

    Usage:
        store = ReputationStore()
        store.record_cluster(cluster_id, token, outcome, ...)
        rep = store.get_wallet_reputation(wallet)
    """

    def __init__(self, db_path: str = DEFAULT_DB):
        os.makedirs(os.path.dirname(db_path), exist_ok=True)
        self.conn = sqlite3.connect(db_path, check_same_thread=False)
        self._init_schema()
        logger.info(f"ReputationStore: {db_path}")

    # ── write ─────────────────────────────────────────────────────────────

    def record_cluster(
        self,
        cluster_id:      str,
        token:           str,
        outcome:         str = "unknown",
        wallet_count:    int = 0,
        funding_overlap: float = 0.0,
        timestamp:       int = 0,
    ) -> None:
        self.conn.execute("""
            INSERT INTO cluster_history
              (cluster_id, token, outcome, wallet_count, funding_overlap, timestamp)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT (cluster_id, token) DO UPDATE SET
              outcome = excluded.outcome
        """, (cluster_id, token, outcome, wallet_count, round(funding_overlap, 4), timestamp))
        self.conn.commit()

    def record_wallet_buy(
        self,
        wallet:         str,
        token:          str,
        entry_ts:       int,
        buy_rank_pct:   float = 0.5,
        token_outcome:  str   = "unknown",
    ) -> None:
        self.conn.execute("""
            INSERT INTO wallet_history
              (wallet, token, entry_ts, buy_rank_pct, token_outcome)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT (wallet, token) DO UPDATE SET
              buy_rank_pct  = excluded.buy_rank_pct,
              token_outcome = excluded.token_outcome
        """, (wallet, token, entry_ts, round(buy_rank_pct, 4), token_outcome))
        self.conn.commit()

    def update_token_outcome(self, token: str, outcome: str) -> None:
        """Batch-update outcome for all records touching a token."""
        self.conn.execute(
            "UPDATE wallet_history  SET token_outcome = ? WHERE token = ?", (outcome, token))
        self.conn.execute(
            "UPDATE cluster_history SET outcome = ?       WHERE token = ?", (outcome, token))
        self.conn.commit()

    # ── read ──────────────────────────────────────────────────────────────

    def get_wallet_reputation(self, wallet: str) -> Optional[WalletReputation]:
        rows = self.conn.execute("""
            SELECT token, entry_ts, buy_rank_pct, token_outcome
            FROM wallet_history WHERE wallet = ?
            ORDER BY entry_ts DESC
        """, (wallet,)).fetchall()

        if not rows:
            return None

        tokens        = [r[0] for r in rows]
        avg_entry     = sum(r[2] for r in rows) / len(rows)
        rug_count     = sum(1 for r in rows if r[3] == "rug")
        rug_pct       = rug_count / len(rows)
        # alpha = early entry + low rug exposure
        alpha         = round((1 - avg_entry) * (1 - rug_pct), 3)

        return WalletReputation(
            wallet           = wallet,
            tokens_bought    = len(rows),
            avg_entry_pct    = round(avg_entry, 3),
            rug_exposure_pct = round(rug_pct, 3),
            alpha_score      = alpha,
            top_tokens       = tokens[:5],
        )

    def get_cluster_reputation(self, cluster_id: str) -> Optional[ClusterReputation]:
        rows = self.conn.execute("""
            SELECT outcome FROM cluster_history WHERE cluster_id = ?
        """, (cluster_id,)).fetchall()

        if not rows:
            return None

        outcomes  = [r[0] for r in rows]
        rugs      = outcomes.count("rug")
        successes = outcomes.count("success")
        rug_rate  = rugs / len(outcomes) if outcomes else 0.0

        return ClusterReputation(
            cluster_id  = cluster_id,
            tokens_seen = len(outcomes),
            rugs        = rugs,
            successes   = successes,
            rug_rate    = round(rug_rate, 3),
        )

    def list_known_wallets(self, min_tokens: int = 3) -> list[str]:
        rows = self.conn.execute("""
            SELECT wallet, COUNT(*) as cnt
            FROM wallet_history GROUP BY wallet
            HAVING cnt >= ?
            ORDER BY cnt DESC
        """, (min_tokens,)).fetchall()
        return [r[0] for r in rows]

    # ── schema ────────────────────────────────────────────────────────────

    def _init_schema(self) -> None:
        self.conn.executescript("""
            CREATE TABLE IF NOT EXISTS cluster_history (
                cluster_id      TEXT,
                token           TEXT,
                outcome         TEXT DEFAULT 'unknown',
                wallet_count    INTEGER DEFAULT 0,
                funding_overlap REAL    DEFAULT 0,
                timestamp       INTEGER DEFAULT 0,
                PRIMARY KEY (cluster_id, token)
            );

            CREATE TABLE IF NOT EXISTS wallet_history (
                wallet          TEXT,
                token           TEXT,
                entry_ts        INTEGER,
                buy_rank_pct    REAL DEFAULT 0.5,
                token_outcome   TEXT DEFAULT 'unknown',
                PRIMARY KEY (wallet, token)
            );

            CREATE INDEX IF NOT EXISTS idx_wh_wallet ON wallet_history (wallet);
            CREATE INDEX IF NOT EXISTS idx_ch_cluster ON cluster_history (cluster_id);
        """)
        self.conn.commit()
