"""
graph_builder.py
Build adjacency list from WalletEdges, then BFS-traverse to discover
connected wallet clusters.
"""

from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import Optional
import logging

from tx_parser import WalletEdge

logger = logging.getLogger(__name__)

BFS_DEPTH   = 4       # sweet spot: deep enough, cheap enough
MAX_WALLETS = 500     # hard cap — prevent runaway on whale wallets / hub nodes


@dataclass
class WalletCluster:
    cluster_id:       str
    wallets:          list[str]
    edges:            list[dict]           # serialized WalletEdge dicts
    edge_count:       int
    funding_overlap:  float                # 0–1
    common_funders:   list[str]
    token_context:    Optional[str] = None # token mint if cluster is token-specific

    def summary(self) -> dict:
        return {
            "cluster_id":      self.cluster_id,
            "wallet_count":    len(self.wallets),
            "edge_count":      self.edge_count,
            "funding_overlap": round(self.funding_overlap, 3),
            "common_funders":  self.common_funders[:5],   # top 5
            "token_context":   self.token_context,
        }


class GraphBuilder:
    """
    1. ingest(edges)         — load WalletEdge list into adjacency structure
    2. bfs(start, depth)     — explore reachable wallets from a seed
    3. cluster(wallets)      — group wallets by shared funding source
    4. find_clusters(seed)   — full pipeline: BFS → cluster
    """

    def __init__(self):
        # adjacency: wallet → list of (neighbor, edge)
        self.adj: dict[str, list[tuple[str, WalletEdge]]] = defaultdict(list)
        self.all_edges: list[WalletEdge] = []

    def ingest(self, edges: list[WalletEdge]) -> None:
        self.all_edges.extend(edges)
        for e in edges:
            if e.from_wallet and e.to_wallet:
                self.adj[e.from_wallet].append((e.to_wallet, e))
                self.adj[e.to_wallet].append((e.from_wallet, e))   # undirected
        logger.info(f"Graph: {len(self.adj)} nodes, {len(self.all_edges)} edges")

    def ingest_neighbor_hints(self, wallet: str, neighbors: list[str]) -> None:
        """
        Pre-populate adjacency stubs from neighbor cache.
        No edges attached — just ensures BFS can reach these wallets
        without a full RPC re-fetch when cache is warm.
        """
        for n in neighbors:
            if n not in self.adj:
                self.adj[n]  # touch to create empty list
                self.adj[wallet]  # ensure bidirectional stub
        logger.debug(f"Neighbor hints loaded: {len(neighbors)} for {wallet[:8]}…")

    def bfs(self, start: str, depth: int = BFS_DEPTH) -> set[str]:
        """
        BFS from `start` wallet up to `depth` hops.
        Returns set of reachable wallet addresses.
        """
        visited: set[str] = {start}
        queue: deque[tuple[str, int]] = deque([(start, 0)])

        while queue:
            node, d = queue.popleft()
            if d >= depth:
                continue
            for neighbor, _ in self.adj.get(node, []):
                if neighbor not in visited:
                    visited.add(neighbor)
                    queue.append((neighbor, d + 1))
                    if len(visited) >= MAX_WALLETS:
                        logger.warning(
                            f"BFS explosion protection: stopped at {MAX_WALLETS} wallets "
                            f"(seed {start[:8]}…). Use --depth 3 to reduce scope."
                        )
                        return visited

        logger.debug(f"BFS from {start[:8]}…: {len(visited)} nodes at depth {depth}")
        return visited

    def cluster(
        self,
        wallets: set[str],
        token_filter: Optional[str] = None,
    ) -> list[WalletCluster]:
        """
        Group wallets by shared direct funding source (one hop incoming SOL/token).
        Returns list of WalletCluster objects.
        """
        # map wallet → set of wallets that funded it (incoming transfers)
        funders: dict[str, set[str]] = defaultdict(set)
        for e in self.all_edges:
            if e.to_wallet in wallets and e.from_wallet in wallets:
                funders[e.to_wallet].add(e.from_wallet)

        # find wallets that share a common funder
        funder_to_wallets: dict[str, set[str]] = defaultdict(set)
        for wallet, fdr_set in funders.items():
            for fdr in fdr_set:
                funder_to_wallets[fdr].add(wallet)
                funder_to_wallets[fdr].add(fdr)

        # merge overlapping groups (union-find style)
        groups = self._merge_groups(list(funder_to_wallets.values()))

        # singletons that didn't cluster → their own group of 1
        clustered = set().union(*groups) if groups else set()
        for w in wallets:
            if w not in clustered:
                groups.append({w})

        # build WalletCluster objects
        clusters: list[WalletCluster] = []
        for idx, group in enumerate(groups):
            group_list = sorted(group)
            relevant_edges = [
                e for e in self.all_edges
                if e.from_wallet in group and e.to_wallet in group
                and (token_filter is None or e.token == token_filter)
            ]

            # funding_overlap = fraction of wallets sharing ≥1 funder
            shared = sum(1 for w in group_list if len(funders.get(w, set()) & group) > 0)
            overlap = shared / len(group_list) if group_list else 0

            common = self._common_funders(group_list, funders)

            clusters.append(WalletCluster(
                cluster_id      = f"cluster_{idx:03d}",
                wallets         = group_list,
                edges           = [e.to_dict() for e in relevant_edges],
                edge_count      = len(relevant_edges),
                funding_overlap = overlap,
                common_funders  = common,
                token_context   = token_filter,
            ))

        clusters.sort(key=lambda c: (c.funding_overlap, len(c.wallets)), reverse=True)
        logger.info(f"cluster(): {len(clusters)} clusters from {len(wallets)} wallets")
        return clusters

    def find_clusters(
        self,
        seed_wallet: str,
        depth: int = BFS_DEPTH,
        token_filter: Optional[str] = None,
    ) -> list[WalletCluster]:
        """Full pipeline: BFS from seed → cluster."""
        reachable = self.bfs(seed_wallet, depth)
        return self.cluster(reachable, token_filter)

    # ── helpers ───────────────────────────────────────────────────────────

    def _merge_groups(self, groups: list[set[str]]) -> list[set[str]]:
        merged: list[set[str]] = []
        for g in groups:
            absorbed = False
            for m in merged:
                if m & g:
                    m.update(g)
                    absorbed = True
                    break
            if not absorbed:
                merged.append(set(g))
        # second pass to collapse any newly touching groups
        changed = True
        while changed:
            changed = False
            new_merged: list[set[str]] = []
            for g in merged:
                absorbed = False
                for m in new_merged:
                    if m & g:
                        m.update(g)
                        absorbed = True
                        changed = True
                        break
                if not absorbed:
                    new_merged.append(g)
            merged = new_merged
        return merged

    def _common_funders(
        self, wallets: list[str], funders: dict[str, set[str]]
    ) -> list[str]:
        """Return funders that funded ≥2 wallets in this group."""
        wallet_set = set(wallets)
        funder_count: dict[str, int] = defaultdict(int)
        for w in wallets:
            for f in funders.get(w, set()):
                if f not in wallet_set:     # external funder only
                    funder_count[f] += 1
        return [f for f, c in sorted(funder_count.items(), key=lambda x: -x[1]) if c >= 2]
