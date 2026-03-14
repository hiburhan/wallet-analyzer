"""
helius_client.py  v9

Fixes:
  1. SCARD-in-loop → Redis ZSET with timestamp score, cap via ZCARD check once per TX batch
  2. Bloom filter logic inverted: skip HGET only when bloom says EXISTS (not on miss)
  3. Adaptive chunk race condition → threading.Lock protects _chunk_size mutations
  4. _prune_tx docstring corrected: events IS kept
  5. Funding source extraction: extract_funding_wallet() per TX
     + FundingMap built during ingest for cluster/bundle detection
"""

import os
import time
import gzip
import base64
import logging
import threading
from typing   import Optional, Generator
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, Future, as_completed

import requests

try:
    import orjson as _json_lib
    def _dumps(obj) -> str: return _json_lib.dumps(obj).decode()
    def _loads(s):           return _json_lib.loads(s)
    _JSON_BACKEND = "orjson"
except ImportError:
    import json as _json_lib
    def _dumps(obj) -> str: return _json_lib.dumps(obj, separators=(',', ':'))
    def _loads(s):           return _json_lib.loads(s)
    _JSON_BACKEND = "stdlib-json"

logger = logging.getLogger(__name__)

# ── Constants ─────────────────────────────────────────────────────────────
HELIUS_BASE      = "https://api.helius.xyz/v0"
DEFAULT_LIMIT    = 100
MAX_TX           = 5000
RETRY_MAX        = 3
RETRY_DELAY      = 1.5
THROTTLE_SEC     = 0.15
REQUEST_MIN_SEC  = 0.05
FETCH_WORKERS    = 6

MAX_TOKEN_WALLETS  = 2000
CHUNK_SIZE_MIN     = 50
CHUNK_SIZE_MAX     = 120
CHUNK_SIZE_INIT    = 100
CHUNK_LATENCY_TARGET = 1.5

TX_CACHE_TTL     = 86400     # 24h — TX history is immutable
SIG_CACHE_TTL    = 1800      # 30 min — sig-level cache
ACT_CACHE_TTL    = 1800
TOK_CACHE_TTL    = 900
NBR_CACHE_TTL    = 3600

TX_CACHE_PREFIX  = "wallet_tx_cache:"
SIG_BUCKET_PFX   = "tx_sig_bucket:"
ACT_CACHE_PREFIX = "wallet_activity:"
TOK_ZSET_PREFIX  = "token_wallets_z:"    # ZSET: member=wallet, score=timestamp
TOK_CACHE_PREFIX = "token_activity:"
NBR_CACHE_PREFIX = "wallet_neighbors:"
PROG_CACHE_KEY   = "program_labels"

# Fields kept after pruning. events IS kept (for type/DEX detection).
# Drops: logMessages, meta, innerInstructions.
TX_KEEP_FIELDS = {
    "signature", "timestamp", "type", "source", "feePayer",
    "nativeTransfers", "tokenTransfers", "accountData",
    "instructions", "events",
}

_BUILTIN_PROG_LABELS: dict[str, str] = {
    "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P": "pump.fun",
    "675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8": "raydium_amm",
    "JUP6LkbZbjS1jKKwapdHNy74zcZ3tLUZoi5QNyVTaV4": "jupiter_v6",
    "whirLbMiicVdio4qvUfM5KAg6Ct8VwpYzGff3uctyCc":  "orca_whirlpool",
    "9W959DqEETiGZocYWCQPaJ6sBmUzgfxXfqGeTEdp3aQP": "orca_v1",
    "DjVE6JNiYqPL2QXyCUUh8rNjHrbz9hXHNYt99MQ59qw1": "orca_v2",
}

LAMPORTS = 1_000_000_000


def _gz_encode(data) -> str:
    return base64.b64encode(gzip.compress(_dumps(data).encode())).decode()

def _gz_decode(blob: str):
    return _loads(gzip.decompress(base64.b64decode(blob)))


class HeliusClient:

    def __init__(self, api_key: str | None = None, redis_url: str | None = None):
        self.api_key = api_key or os.environ.get("HELIUS_API_KEY")
        if not self.api_key:
            raise ValueError("HELIUS_API_KEY not set")

        logger.info(f"HeliusClient init — JSON backend: {_JSON_BACKEND}")

        self.session = requests.Session()
        self.session.headers.update({"Content-Type": "application/json"})
        self._last_request: float = 0.0
        self._current_delay: float = REQUEST_MIN_SEC

        # Fix 3: lock protects _chunk_size from concurrent mutation
        self._chunk_size: int = CHUNK_SIZE_INIT
        self._chunk_lock = threading.Lock()

        self._redis = None
        self._bloom_available = False
        url = redis_url or os.environ.get("REDIS_URL")
        if url:
            try:
                import redis as _r
                self._redis = _r.from_url(url, decode_responses=True)
                self._redis.ping()
                logger.info("HeliusClient: Redis enabled")
                self._bloom_available = self._check_bloom()
            except Exception as e:
                logger.warning(f"Redis unavailable: {e}")

        self._prog_labels: dict[str, str] = dict(_BUILTIN_PROG_LABELS)
        self._load_prog_labels()

    # ── Bloom filter ──────────────────────────────────────────────────────

    def _check_bloom(self) -> bool:
        try:
            self._redis.execute_command("BF.EXISTS", "__test__", "__test__")
            logger.info("Bloom filter available (RedisBloom)")
            return True
        except Exception:
            logger.debug("RedisBloom not available — using hash bucket only")
            return False

    def _bloom_exists(self, sig: str) -> bool:
        """Returns True if bloom filter says sig has been seen before."""
        if not self._redis or not self._bloom_available:
            return False
        try:
            return bool(self._redis.execute_command("BF.EXISTS", "tx_sigs_bloom", sig))
        except Exception:
            return False

    def _bloom_add(self, sig: str) -> None:
        if not self._redis or not self._bloom_available:
            return
        try:
            self._redis.execute_command("BF.ADD", "tx_sigs_bloom", sig)
        except Exception:
            pass

    # ── Hash bucket sig cache ─────────────────────────────────────────────

    @staticmethod
    def _sig_bucket(sig: str) -> tuple[str, str]:
        bucket = sig[-2:] if len(sig) >= 2 else "00"
        return f"{SIG_BUCKET_PFX}{bucket}", sig

    def _sig_cache_get_many(self, sigs: list[str]) -> tuple[dict[str, dict], list[str]]:
        """
        Pipeline HGET across hash buckets.

        Fix 2 (bloom logic): we only use bloom as a positive-existence hint.
        If bloom says EXISTS → try HGET (likely a hit, skip if miss).
        If bloom says NOT EXISTS (or bloom unavailable) → add to missing directly.
        This avoids false-negative skips when bloom hasn't been populated yet.
        """
        if not self._redis or not sigs:
            return {}, list(sigs)

        # Partition: bloom_candidates get HGET, definite_missing skip straight to fetch
        bloom_candidates: list[str] = []
        definite_missing: list[str] = []

        for sig in sigs:
            if self._bloom_available:
                if self._bloom_exists(sig):
                    bloom_candidates.append(sig)   # bloom says seen → try HGET
                else:
                    definite_missing.append(sig)   # bloom says unseen → skip HGET
            else:
                bloom_candidates.append(sig)       # no bloom → always try HGET

        cached: dict[str, dict] = {}
        missing: list[str] = list(definite_missing)

        if bloom_candidates:
            # Group by bucket for pipeline HGET
            buckets: dict[str, list[str]] = defaultdict(list)
            for sig in bloom_candidates:
                bkey, _ = self._sig_bucket(sig)
                buckets[bkey].append(sig)

            try:
                pipe = self._redis.pipeline()
                ordered: list[str] = []
                for bkey, bsigs in buckets.items():
                    for sig in bsigs:
                        pipe.hget(bkey, sig)
                        ordered.append(sig)
                results = pipe.execute()
            except Exception as e:
                logger.debug(f"Pipeline get error: {e}")
                return {}, list(sigs)

            for sig, raw in zip(ordered, results):
                if raw:
                    try:
                        cached[sig] = _gz_decode(raw)
                    except Exception:
                        missing.append(sig)
                else:
                    missing.append(sig)

        if cached:
            logger.debug(f"Sig cache: {len(cached)} hits, {len(missing)} misses "
                         f"({len(definite_missing)} skipped via bloom)")
        return cached, missing

    def _sig_cache_set_many(self, txs: list[dict]) -> None:
        """Pipeline HSET + bloom add."""
        if not self._redis or not txs:
            return
        try:
            pipe = self._redis.pipeline()
            for tx in txs:
                sig = tx.get("signature")
                if not sig:
                    continue
                pruned  = self._prune_tx(tx)
                encoded = _gz_encode(pruned)
                bkey, field = self._sig_bucket(sig)
                pipe.hset(bkey, field, encoded)
                pipe.expire(bkey, SIG_CACHE_TTL)
                self._bloom_add(sig)
            pipe.execute()
        except Exception as e:
            logger.debug(f"Pipeline set error: {e}")

    # ── ZSET token wallets index ──────────────────────────────────────────

    # Lua script: atomic ZCARD-check + ZADD in one round-trip
    # KEYS[1] = zset key, ARGV[1] = cap, ARGV[2] = score, ARGV[3] = member, ARGV[4] = ttl
    _LUA_ZADD_CAPPED = """
local key   = KEYS[1]
local cap   = tonumber(ARGV[1])
local score = tonumber(ARGV[2])
local mem   = ARGV[3]
local ttl   = tonumber(ARGV[4])
local card  = redis.call('ZCARD', key)
if card < cap then
    redis.call('ZADD', key, 'NX', score, mem)
    redis.call('EXPIRE', key, ttl)
    return 1
end
return 0
"""

    def _get_lua_script(self):
        """Lazily register Lua script and cache sha."""
        if not hasattr(self, "_lua_sha"):
            try:
                self._lua_sha = self._redis.script_load(self._LUA_ZADD_CAPPED)
            except Exception:
                self._lua_sha = None
        return self._lua_sha

    def index_token_wallets(self, txs: list[dict]) -> None:
        """
        Build token_wallets_z:<mint> ZSET via Lua atomic cap.
        One round-trip per wallet entry: ZCARD + ZADD in single Lua script.
        Falls back to two-phase pipeline if Lua unavailable.
        """
        if not self._redis or not txs:
            return

        # Group wallet→earliest_ts per token across this batch
        token_entries: dict[str, dict[str, int]] = defaultdict(dict)
        for tx in txs:
            ts        = tx.get("timestamp") or 0
            fee_payer = tx.get("feePayer", "")
            for tt in tx.get("tokenTransfers", []) or []:
                mint   = tt.get("mint")
                wallet = tt.get("toUserAccount") or tt.get("fromUserAccount") or fee_payer
                if not mint or not wallet:
                    continue
                existing = token_entries[mint].get(wallet)
                if existing is None or ts < existing:
                    token_entries[mint][wallet] = ts

        if not token_entries:
            return

        lua_sha = self._get_lua_script() if self._redis else None

        try:
            pipe = self._redis.pipeline()
            if lua_sha:
                # Atomic path: Lua handles ZCARD + ZADD in one call
                for mint, wallets_ts in token_entries.items():
                    key = f"{TOK_ZSET_PREFIX}{mint}"
                    for wallet, ts in wallets_ts.items():
                        pipe.evalsha(
                            lua_sha, 1, key,
                            str(MAX_TOKEN_WALLETS), str(ts), wallet, str(TOK_CACHE_TTL)
                        )
            else:
                # Fallback: two-phase pipeline (ZCARD then ZADD)
                for mint in token_entries:
                    pipe.zcard(f"{TOK_ZSET_PREFIX}{mint}")
                zcards = pipe.execute()
                pipe = self._redis.pipeline()
                for mint, zcard in zip(token_entries.keys(), zcards):
                    if zcard >= MAX_TOKEN_WALLETS:
                        continue
                    key = f"{TOK_ZSET_PREFIX}{mint}"
                    for wallet, ts in token_entries[mint].items():
                        pipe.zadd(key, {wallet: ts}, nx=True)
                    pipe.expire(key, TOK_CACHE_TTL)
            pipe.execute()
        except Exception as e:
            logger.debug(f"token ZSET index error: {e}")

    def get_token_wallets(self, mint: str, limit: int = MAX_TOKEN_WALLETS) -> set[str]:
        """
        Return earliest `limit` buyers of a token (by timestamp score).
        O(log N + M) ZRANGE — orders of magnitude cheaper than full SET scan.
        """
        if not self._redis:
            return set()
        try:
            members = self._redis.zrange(f"{TOK_ZSET_PREFIX}{mint}", 0, limit - 1)
            return set(members)
        except Exception:
            return set()

    def get_token_early_buyers(self, mint: str, window_sec: int = 30) -> list[tuple[str, int]]:
        """
        Return (wallet, timestamp) pairs that bought within `window_sec`
        of the very first buyer. Used by bundle detector for tight windows.
        """
        if not self._redis:
            return []
        try:
            key = f"{TOK_ZSET_PREFIX}{mint}"
            # Get first buyer timestamp
            first = self._redis.zrange(key, 0, 0, withscores=True)
            if not first:
                return []
            first_ts = int(first[0][1])
            # All buyers within window
            entries = self._redis.zrangebyscore(
                key, first_ts, first_ts + window_sec, withscores=True
            )
            return [(w, int(ts)) for w, ts in entries]
        except Exception:
            return []

    # ── TX pruning ────────────────────────────────────────────────────────

    @staticmethod
    def _prune_tx(tx: dict) -> dict:
        """
        Retain fields needed by tx_parser, program extraction, and event classification.
        Drops: logMessages, meta, innerInstructions (not needed for analysis).
        NOTE: 'events' and 'instructions' ARE kept — see TX_KEEP_FIELDS.
        """
        return {k: v for k, v in tx.items() if k in TX_KEEP_FIELDS}

    # ── gz cache ──────────────────────────────────────────────────────────

    def _gz_set(self, key: str, data, ttl: int) -> None:
        if not self._redis:
            return
        try:
            self._redis.setex(key, ttl, _gz_encode(data))
        except Exception as e:
            logger.debug(f"gz_set {key[:30]}: {e}")

    def _gz_get(self, key: str) -> Optional[object]:
        if not self._redis:
            return None
        try:
            raw = self._redis.get(key)
            if raw:
                return _gz_decode(raw)
        except Exception as e:
            logger.debug(f"gz_get {key[:30]}: {e}")
        return None

    # ── adaptive chunk (thread-safe) ──────────────────────────────────────

    def _adaptive_chunk(self) -> int:
        with self._chunk_lock:
            return self._chunk_size

    def _record_chunk_latency(self, elapsed: float) -> None:
        """Thread-safe chunk size adjustment."""
        with self._chunk_lock:
            if elapsed < CHUNK_LATENCY_TARGET * 0.7:
                self._chunk_size = min(self._chunk_size + 5, CHUNK_SIZE_MAX)
            elif elapsed > CHUNK_LATENCY_TARGET * 1.3:
                self._chunk_size = max(self._chunk_size - 10, CHUNK_SIZE_MIN)

    # ── throttle ──────────────────────────────────────────────────────────

    def _throttle(self) -> None:
        elapsed = time.time() - self._last_request
        if elapsed < self._current_delay:
            time.sleep(self._current_delay - elapsed)
        self._last_request = time.time()

    def _on_429(self) -> None:
        self._current_delay = min(self._current_delay * 2, 2.0)
        logger.warning(f"429 → throttle={self._current_delay:.2f}s")
        time.sleep(self._current_delay)

    def _on_success(self) -> None:
        if self._current_delay > REQUEST_MIN_SEC:
            self._current_delay = max(self._current_delay * 0.9, REQUEST_MIN_SEC)

    # ── HTTP ──────────────────────────────────────────────────────────────

    def _get(self, path: str, params: dict) -> list | dict:
        params["api-key"] = self.api_key
        url = f"{HELIUS_BASE}/{path}"
        for attempt in range(1, RETRY_MAX + 1):
            try:
                self._throttle()
                r = self.session.get(url, params=params, timeout=20)
                if r.status_code == 429:
                    self._on_429()
                    continue
                r.raise_for_status()
                self._on_success()
                return r.json()
            except requests.RequestException as e:
                logger.warning(f"GET {path} attempt {attempt}: {e}")
                if attempt < RETRY_MAX:
                    time.sleep(RETRY_DELAY * attempt)
        raise RuntimeError(f"Helius GET {path} failed after {RETRY_MAX} retries")

    def _post(self, path: str, payload: dict) -> list | dict:
        url = f"{HELIUS_BASE}/{path}?api-key={self.api_key}"
        for attempt in range(1, RETRY_MAX + 1):
            try:
                self._throttle()
                r = self.session.post(url, json=payload, timeout=30)
                if r.status_code == 429:
                    self._on_429()
                    continue
                r.raise_for_status()
                self._on_success()
                return r.json()
            except requests.RequestException as e:
                logger.warning(f"POST {path} attempt {attempt}: {e}")
                if attempt < RETRY_MAX:
                    time.sleep(RETRY_DELAY * attempt)
        raise RuntimeError(f"Helius POST {path} failed after {RETRY_MAX} retries")

    # ── program labels ────────────────────────────────────────────────────

    def _load_prog_labels(self) -> None:
        cached = self._gz_get(PROG_CACHE_KEY)
        if cached and isinstance(cached, dict):
            self._prog_labels.update(cached)

    def save_prog_label(self, program_id: str, label: str) -> None:
        self._prog_labels[program_id] = label
        existing = self._gz_get(PROG_CACHE_KEY) or {}
        existing[program_id] = label
        self._gz_set(PROG_CACHE_KEY, existing, 86400 * 30)

    def label_program(self, pid: str) -> str:
        return self._prog_labels.get(pid, pid[:8])

    # ── funding source extraction ─────────────────────────────────────────

    @staticmethod
    def extract_funding_wallet(tx: dict) -> Optional[str]:
        """
        Find the wallet that funded the fee payer of this transaction.
        Looks for incoming native SOL transfers to feePayer from outside.
        Returns funder address or None.
        """
        fee_payer = tx.get("feePayer", "")
        if not fee_payer:
            return None
        for nt in tx.get("nativeTransfers", []) or []:
            if nt.get("toUserAccount") == fee_payer:
                funder = nt.get("fromUserAccount", "")
                if funder and funder != fee_payer:
                    return funder
        return None

    def build_funding_map(self, txs: list[dict]) -> dict[str, str]:
        """
        Build wallet → direct_funder mapping.
        Returns: {wallet: funder} — first funder seen per wallet.
        """
        funding: dict[str, str] = {}
        for tx in txs:
            fee_payer = tx.get("feePayer", "")
            funder    = self.extract_funding_wallet(tx)
            if fee_payer and funder and fee_payer not in funding:
                funding[fee_payer] = funder
        return funding

    @staticmethod
    def trace_root_funder(
        wallet:      str,
        funding_map: dict[str, str],
        depth:       int = 4,
    ) -> str:
        """
        Recursively trace through funding chain to find root funder.

        Bundlers often use intermediate wallets:
          funding_wallet → intermediate → sniper_wallet

        By walking the chain we surface the true operator wallet.

        Returns root funder, or `wallet` itself if no chain found.
        """
        current = wallet
        for _ in range(depth):
            parent = funding_map.get(current)
            if not parent or parent == current:
                break
            current = parent
        return current

    def build_root_funding_map(
        self,
        txs:   list[dict],
        depth: int = 4,
    ) -> dict[str, str]:
        """
        Build wallet → ROOT_funder mapping by tracing chains up to `depth`.
        Clusters sharing the same root funder = likely same operator.
        """
        direct = self.build_funding_map(txs)
        return {
            wallet: self.trace_root_funder(wallet, direct, depth)
            for wallet in direct
        }

    def build_dex_fingerprint(self, txs: list[dict]) -> dict[str, float]:
        """
        Build DEX usage fingerprint for a wallet's transactions.
        Returns {dex_label: fraction_of_swaps}.

        Sniper pattern:  pump.fun >> 0.8
        MEV pattern:     jito + jupiter
        Organic trader:  mixed distribution
        """
        dex_counts: dict[str, int] = defaultdict(int)
        total_swaps = 0

        for tx in txs:
            if tx.get("type") != "SWAP":
                continue
            total_swaps += 1
            for ix in tx.get("instructions", []) or []:
                label = self._prog_labels.get(ix.get("programId", ""), "")
                if label:
                    dex_counts[label] += 1
                    break   # count once per swap TX

        if not total_swaps:
            return {}

        return {
            dex: round(count / total_swaps, 3)
            for dex, count in sorted(dex_counts.items(), key=lambda x: -x[1])
        }

    # ── signatures ───────────────────────────────────────────────────────

    def get_signatures(
        self,
        wallet: str,
        limit:  int = DEFAULT_LIMIT,
        before: Optional[str] = None,
    ) -> list[dict]:
        """Paginate with real prefetch: page N+1 submitted before page N processing ends."""
        all_sigs: list[dict] = []
        cursor = before

        def _fetch_page(cur: Optional[str]) -> list[dict]:
            p: dict = {"address": wallet, "limit": limit}
            if cur:
                p["before"] = cur
            result = self._get("addresses/transactions", p)
            return result if isinstance(result, list) else []

        with ThreadPoolExecutor(max_workers=2) as ex:
            next_future: Optional[Future] = ex.submit(_fetch_page, cursor)

            while len(all_sigs) < MAX_TX and next_future:
                page = next_future.result()
                if not page:
                    break

                all_sigs.extend(page)

                if len(page) < limit or len(all_sigs) >= MAX_TX:
                    next_future = None
                    break

                next_cursor = page[-1]["signature"]
                next_future = ex.submit(_fetch_page, next_cursor)  # prefetch immediately
                time.sleep(THROTTLE_SEC)

        logger.info(f"get_signatures({wallet[:8]}…): {len(all_sigs)}")
        return all_sigs

    # ── enhanced TX ──────────────────────────────────────────────────────

    def get_enhanced_transactions(self, signatures: list[str]) -> list[dict]:
        """Parallel chunks + pipeline cache + timestamp sort + token ZSET index."""
        if not signatures:
            return []

        cached_map, missing = self._sig_cache_get_many(signatures)

        if not missing:
            results = list(cached_map.values())
            results.sort(key=lambda x: x.get("timestamp") or 0)
            return results

        chunk_sz = self._adaptive_chunk()
        chunks   = [missing[i:i + chunk_sz] for i in range(0, len(missing), chunk_sz)]
        fetched: list[dict] = []

        def _fetch_chunk(chunk: list[str]) -> list[dict]:
            t0     = time.time()
            batch  = self._post("transactions", {"transactions": chunk})
            result = [tx for tx in (batch or []) if tx is not None]
            self._record_chunk_latency(time.time() - t0)
            return result

        if len(chunks) == 1:
            fetched = _fetch_chunk(chunks[0])
        else:
            with ThreadPoolExecutor(max_workers=FETCH_WORKERS) as ex:
                futures = {ex.submit(_fetch_chunk, c): c for c in chunks}
                for fut in as_completed(futures):
                    try:
                        fetched.extend(fut.result())
                    except Exception as e:
                        logger.warning(f"Chunk fetch error: {e}")

        self._sig_cache_set_many(fetched)
        self.index_token_wallets(fetched)    # build ZSET index as side-effect

        results = list(cached_map.values()) + fetched
        results.sort(key=lambda x: x.get("timestamp") or 0)

        logger.info(f"get_enhanced_transactions: {len(results)} TX "
                    f"({len(cached_map)} cached, {len(fetched)} fetched, "
                    f"chunk_sz={self._chunk_size})")
        return results

    # ── wallet-level ──────────────────────────────────────────────────────

    def get_wallet_transactions(self, wallet: str) -> list[dict]:
        cached = self._gz_get(f"{TX_CACHE_PREFIX}{wallet}")
        if cached is not None:
            return cached
        sigs_raw = self.get_signatures(wallet)
        if not sigs_raw:
            return []
        sig_strings = [s["signature"] for s in sigs_raw if s.get("err") is None]
        txs = self.get_enhanced_transactions(sig_strings)
        self._gz_set(f"{TX_CACHE_PREFIX}{wallet}", txs, TX_CACHE_TTL)
        return txs

    def iter_wallet_transactions(
        self,
        wallet: str,
        limit:  int = DEFAULT_LIMIT,
    ) -> Generator[dict, None, None]:
        """Streaming generator with incremental cache write per page."""
        cache_key = f"{TX_CACHE_PREFIX}{wallet}"
        cached = self._gz_get(cache_key)
        if cached is not None:
            for tx in cached:
                yield tx
            return

        accumulated: list[dict] = []
        total_sigs = 0
        cursor = None

        while total_sigs < MAX_TX:
            params: dict = {"address": wallet, "limit": limit}
            if cursor:
                params["before"] = cursor

            sig_batch = self._get("addresses/transactions", params)
            if not sig_batch:
                break

            valid_sigs = [s["signature"] for s in sig_batch if s.get("err") is None]
            total_sigs += len(sig_batch)

            if valid_sigs:
                enhanced = self.get_enhanced_transactions(valid_sigs)
                accumulated.extend(enhanced)
                self._gz_set(cache_key, accumulated, TX_CACHE_TTL)
                for tx in enhanced:
                    yield tx

            if len(sig_batch) < limit or total_sigs >= MAX_TX:
                break
            cursor = sig_batch[-1]["signature"]
            time.sleep(THROTTLE_SEC)

    def get_token_transactions(self, token_mint: str, limit: int = 100) -> list[dict]:
        sig_batch = self._get("addresses/transactions", {"address": token_mint, "limit": limit})
        if not sig_batch:
            return []
        valid_sigs = [s["signature"] for s in sig_batch if s.get("err") is None]
        return self.get_enhanced_transactions(valid_sigs)

    # ── strategic caches ──────────────────────────────────────────────────

    def cache_wallet_neighbors(self, wallet: str, neighbors: list[str]) -> None:
        self._gz_set(f"{NBR_CACHE_PREFIX}{wallet}", neighbors, NBR_CACHE_TTL)

    def get_wallet_neighbors(self, wallet: str) -> Optional[list[str]]:
        r = self._gz_get(f"{NBR_CACHE_PREFIX}{wallet}")
        return r if isinstance(r, list) else None

    def cache_token_activity(self, mint: str, data: dict) -> None:
        self._gz_set(f"{TOK_CACHE_PREFIX}{mint}", data, TOK_CACHE_TTL)

    def get_token_activity(self, mint: str) -> Optional[dict]:
        r = self._gz_get(f"{TOK_CACHE_PREFIX}{mint}")
        return r if isinstance(r, dict) else None

    # ── program labels ────────────────────────────────────────────────────

    def _load_prog_labels(self) -> None:
        cached = self._gz_get(PROG_CACHE_KEY)
        if cached and isinstance(cached, dict):
            self._prog_labels.update(cached)

    # ── wallet type classification ────────────────────────────────────────

    def _classify_wallet_type(self, txs: list[dict]) -> str:
        """
        Multi-signal wallet classification with DEX fingerprint.

        Signals:
          - pump.fun dominance → sniper
          - Jito + jupiter → MEV bot
          - fast-buy timing (consecutive TX ≤3s)
          - NFT events → NFT sniper
          - Mixed raydium/jupiter → organic trader

        Returns: sniper | mev_bot | nft_sniper | bundle | organic_trader | unknown
        """
        swap_count  = 0
        nft_count   = 0
        mev_signals = 0
        timestamps: list[int] = []
        dex_counts: dict[str, int] = defaultdict(int)

        for tx in txs:
            events = tx.get("events") or {}
            if events.get("swap"):
                swap_count += 1
            if events.get("nft"):
                nft_count += 1

            for ix in tx.get("instructions", []) or []:
                pid   = ix.get("programId", "")
                label = self._prog_labels.get(pid, "")
                if label:
                    dex_counts[label] += 1
                if "JitoTip" in pid or pid.startswith("T1p"):
                    mev_signals += 1

            if ts := tx.get("timestamp"):
                timestamps.append(ts)

        total     = max(len(txs), 1)
        total_dex = max(sum(dex_counts.values()), 1)

        pumpfun_ratio  = dex_counts.get("pump.fun",    0) / total_dex
        jito_ratio     = mev_signals / total
        jupiter_ratio  = dex_counts.get("jupiter_v6",  0) / total_dex
        raydium_ratio  = dex_counts.get("raydium_amm", 0) / total_dex

        fast_pairs = 0
        if len(timestamps) >= 5:
            timestamps.sort()
            fast_pairs = sum(
                1 for i in range(len(timestamps) - 1)
                if timestamps[i+1] - timestamps[i] <= 3
            )
        fast_buy_ratio = fast_pairs / max(len(timestamps), 1)

        scores: dict[str, float] = {
            "mev_bot":        jito_ratio * 3.0 + jupiter_ratio * 0.5,
            "nft_sniper":     (nft_count / total) * 3.0,
            "sniper":         pumpfun_ratio * 2.5 + fast_buy_ratio * 2.0,
            "bundle":         fast_buy_ratio * 1.5 + pumpfun_ratio * 1.0
                              + (swap_count / total) * 0.5,
            "organic_trader": (raydium_ratio + jupiter_ratio) * 1.5
                              + (swap_count / total) * 0.5,
        }

        top = max(scores, key=lambda k: scores[k])
        return top if scores[top] >= 0.4 else "unknown"

    # ── wallet summary ────────────────────────────────────────────────────

    def get_wallet_summary(self, wallet: str) -> dict:
        cache_key = f"{ACT_CACHE_PREFIX}{wallet}"
        cached = self._gz_get(cache_key)
        if cached:
            return cached

        txs = self.get_wallet_transactions(wallet)
        if not txs:
            return {}

        swaps       = 0
        tokens:     set[str]    = set()
        buy_sol:    list[float] = []
        sell_sol:   list[float] = []
        timestamps: list[int]   = []
        prog_count: dict[str, int] = defaultdict(int)

        for tx in txs:
            if tx.get("timestamp"):
                timestamps.append(tx["timestamp"])

            if tx.get("type") == "SWAP":
                swaps += 1
                is_buy = is_sell = False

                for tt in tx.get("tokenTransfers", []) or []:
                    mint = tt.get("mint")
                    if mint:
                        tokens.add(mint)
                    if tt.get("toUserAccount") == wallet:
                        is_buy = True
                    elif tt.get("fromUserAccount") == wallet:
                        is_sell = True

                for nt in tx.get("nativeTransfers", []) or []:
                    amt = nt.get("amount", 0) / LAMPORTS
                    if amt < 0.001:
                        continue
                    if nt.get("fromUserAccount") == wallet and is_buy:
                        buy_sol.append(amt)
                    elif nt.get("toUserAccount") == wallet and is_sell:
                        sell_sol.append(amt)

            for ix in tx.get("instructions", []) or []:
                pid = ix.get("programId", "")
                if pid:
                    prog_count[pid] += 1

        top_progs = [
            self.label_program(pid)
            for pid, _ in sorted(prog_count.items(), key=lambda x: -x[1])[:3]
        ]

        wallet_type = self._classify_wallet_type(txs)

        # Fix 3: median buy size (outlier-resistant vs mean)
        sorted_buys  = sorted(buy_sol)
        n            = len(sorted_buys)
        median_buy   = (sorted_buys[n // 2] if n % 2
                        else ((sorted_buys[n//2 - 1] + sorted_buys[n//2]) / 2)
                        ) if n > 0 else 0.0

        summary = {
            "wallet":           wallet,
            "tx_count":         len(txs),
            "swaps":            swaps,
            "tokens_traded":    len(tokens),
            "wallet_type":      wallet_type,
            "avg_buy_size":     round(sum(buy_sol)  / max(len(buy_sol),  1), 4),
            "median_buy_size":  round(median_buy, 4),
            "avg_sell_size":    round(sum(sell_sol) / max(len(sell_sol), 1), 4),
            "buy_count":        len(buy_sol),
            "sell_count":       len(sell_sol),
            "buy_sol_total":    round(sum(buy_sol),  4),
            "sell_sol_total":   round(sum(sell_sol), 4),
            "first_seen":       min(timestamps) if timestamps else None,
            "last_seen":        max(timestamps) if timestamps else None,
            "top_programs":     top_progs,
        }

        self._gz_set(cache_key, summary, ACT_CACHE_TTL)
        return summary
