"""
price_context.py
DexScreener integration — fetch token price history to add context:
  "wallet bought before 3.2x move"

Public API (no key required).
"""

import time
import logging
import requests
from dataclasses import dataclass
from typing import Optional

logger = logging.getLogger(__name__)

DEXSCREENER_BASE  = "https://api.dexscreener.com/latest/dex"
THROTTLE_SEC      = 0.3     # DexScreener is public but be polite


@dataclass
class TokenPrice:
    token:         str
    symbol:        str
    price_usd:     float
    price_change_h1:  float     # % change last 1h
    price_change_h24: float     # % change last 24h
    volume_h24:    float
    liquidity_usd: float
    fetched_at:    int           # unix ts


@dataclass
class BuyContext:
    """Price context for a specific wallet buy."""
    wallet:         str
    token:          str
    buy_ts:         int
    buy_amount:     float
    price_at_buy:   Optional[float]
    price_now:      Optional[float]
    multiplier:     Optional[float]    # price_now / price_at_buy
    label:          str                # "bought before 3.2x" etc.


class PriceContext:
    """
    Fetch current token price from DexScreener and compute
    price context for wallet buy events.

    Usage:
        pc     = PriceContext()
        prices = pc.get_token_price(token_mint)
        ctx    = pc.enrich_buys(buy_edges, token_mint)
    """

    def __init__(self):
        self.session = requests.Session()
        self._cache: dict[str, TokenPrice] = {}
        self._last_req: float = 0.0

    def _throttle(self) -> None:
        elapsed = time.time() - self._last_req
        if elapsed < THROTTLE_SEC:
            time.sleep(THROTTLE_SEC - elapsed)
        self._last_req = time.time()

    def get_token_price(self, token_mint: str) -> Optional[TokenPrice]:
        """Fetch current price data for a Solana token from DexScreener."""
        if token_mint in self._cache:
            cached = self._cache[token_mint]
            if time.time() - cached.fetched_at < 60:    # 60s TTL
                return cached

        self._throttle()
        url = f"{DEXSCREENER_BASE}/tokens/{token_mint}"
        try:
            r = self.session.get(url, timeout=10)
            r.raise_for_status()
            data = r.json()
        except Exception as e:
            logger.warning(f"DexScreener fetch failed for {token_mint[:8]}: {e}")
            return None

        pairs = data.get("pairs") or []
        if not pairs:
            return None

        # Pick the pair with highest liquidity (most authoritative price)
        best = max(pairs, key=lambda p: float(p.get("liquidity", {}).get("usd", 0) or 0))

        price = TokenPrice(
            token          = token_mint,
            symbol         = best.get("baseToken", {}).get("symbol", "?"),
            price_usd      = float(best.get("priceUsd") or 0),
            price_change_h1  = float((best.get("priceChange") or {}).get("h1",  0) or 0),
            price_change_h24 = float((best.get("priceChange") or {}).get("h24", 0) or 0),
            volume_h24     = float((best.get("volume") or {}).get("h24", 0) or 0),
            liquidity_usd  = float((best.get("liquidity") or {}).get("usd", 0) or 0),
            fetched_at     = int(time.time()),
        )
        self._cache[token_mint] = price
        return price

    def enrich_buys(self, buy_edges: list, token_mint: str) -> list[BuyContext]:
        """
        For each buy edge on a token, compute multiplier vs current price.
        buy_edges: list of WalletEdge with token == token_mint.
        Returns list of BuyContext sorted by buy_ts.
        """
        price_now = self.get_token_price(token_mint)
        if not price_now or price_now.price_usd == 0:
            return []

        # We don't have historical OHLCV from DexScreener free tier,
        # so we use current price and rank buys by timestamp.
        # The earliest buyer "bought before" all later price moves.
        buys = sorted(buy_edges, key=lambda e: e.timestamp)
        if not buys:
            return []

        t_first = buys[0].timestamp
        t_last  = buys[-1].timestamp
        span    = max(t_last - t_first, 1)

        contexts: list[BuyContext] = []
        for edge in buys:
            # Estimate relative entry position 0-1 in the buy window
            position = (edge.timestamp - t_first) / span
            # Proxy: earlier buyer = bigger potential gain
            # We can't know actual price-at-buy without OHLCV,
            # so we flag early buyers and note current px change
            if position <= 0.1:
                px_change = price_now.price_change_h24
                mult      = 1 + px_change / 100 if px_change else None
                if mult and mult > 1:
                    label = f"bought ~{mult:.1f}x before current price"
                else:
                    label = "early buyer (top 10%)"
            else:
                mult  = None
                label = f"entry rank {position:.0%}"

            contexts.append(BuyContext(
                wallet       = edge.from_wallet,
                token        = token_mint,
                buy_ts       = edge.timestamp,
                buy_amount   = edge.amount,
                price_at_buy = None,          # requires OHLCV (premium data)
                price_now    = price_now.price_usd,
                multiplier   = mult,
                label        = label,
            ))

        return contexts

    def format_price_summary(self, token_mint: str) -> str:
        """One-line price summary for CLI output."""
        p = self.get_token_price(token_mint)
        if not p:
            return "price: unavailable"
        sign = "+" if p.price_change_h24 >= 0 else ""
        return (
            f"${p.price_usd:.6f}  "
            f"24h: {sign}{p.price_change_h24:.1f}%  "
            f"liq: ${p.liquidity_usd:,.0f}  "
            f"vol: ${p.volume_h24:,.0f}"
        )
