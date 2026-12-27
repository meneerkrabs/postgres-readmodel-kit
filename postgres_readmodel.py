"""Dependency-free building blocks for PostgreSQL read models. MIT, 2026 meneerkrabs."""
from __future__ import annotations

import math
import re
import threading
from collections import OrderedDict
from pathlib import Path
from time import monotonic


def read_sql(path: Path, *, legacy=False) -> str:
    """Read a file or concatenate a nonempty directory of ordered SQL chunks."""
    if legacy and not path.exists() and path.with_suffix('.sql').exists():
        path = path.with_suffix('.sql')
    if path.is_dir():
        chunks = sorted(p for p in path.glob('*.sql') if p.is_file())
        if not chunks:
            raise FileNotFoundError(f'no SQL chunks found in {path}')
        return '\n\n'.join(chunk.read_text(encoding='utf-8') for chunk in chunks)
    return path.read_text(encoding='utf-8')


def open_once(pool, lock, is_open, mark_open, acquire_timeout=None, *, error=TimeoutError):
    """Serialize lazy pool startup, leaving failed opens retryable."""
    if is_open():
        return pool
    acquired = lock.acquire() if acquire_timeout is None else lock.acquire(timeout=acquire_timeout)
    if not acquired:
        raise error('pool initialization exceeded acquisition budget')
    try:
        if not is_open():
            pool.open(wait=False)
            mark_open()
    finally:
        lock.release()
    return pool


def checkout(factory, configured_timeout, acquire_timeout=None, *, clock=monotonic, error=TimeoutError):
    """Return a pool connection context. Only explicit budgets charge startup."""
    if acquire_timeout is None:
        return factory().connection(timeout=configured_timeout)
    if not math.isfinite(acquire_timeout) or acquire_timeout <= 0:
        raise ValueError('acquire_timeout must be finite and positive')
    timeout = min(acquire_timeout, configured_timeout)
    deadline = clock() + timeout
    pool = factory(acquire_timeout=timeout)
    remaining = deadline - clock()
    if remaining <= 0:
        raise error('pool initialization exceeded acquisition budget')
    return pool.connection(timeout=remaining)


def page_cost(page: dict) -> int:
    items = page.get('items')
    return max(1, len(items)) if isinstance(items, (list, tuple)) else 1


class PageCache:
    """Thread-safe LRU for immutable-by-convention result pages, keyed by revision."""

    def __init__(self, ttl, max_items, max_entries, *, clock=monotonic):
        self.ttl = ttl
        self.max_items = max_items
        self.max_entries = max_entries
        self.clock = clock
        self.entries = OrderedDict()
        self.items = 0
        self._lock = threading.Lock()

    def get(self, key):
        with self._lock:
            cached = self.entries.get(key)
            if cached is None:
                return None
            timestamp, page = cached
            if self.clock() - timestamp <= self.ttl:
                self.entries.move_to_end(key)
                return page
            del self.entries[key]
            self.items -= page_cost(page)
            return None

    def store(self, key, page: dict) -> dict:
        if self.ttl <= 0:
            return page
        with self._lock:
            previous = self.entries.pop(key, None)
            if previous is not None:
                self.items -= page_cost(previous[1])
            self.entries[key] = (self.clock(), page)
            self.items += page_cost(page)
            while self.entries and (self.items > self.max_items or len(self.entries) > self.max_entries):
                _, (_, victim) = self.entries.popitem(last=False)
                self.items -= page_cost(victim)
            if not self.entries:
                self.items = 0
        return page


def quote_identifier(name: str) -> str:
    if not re.fullmatch(r"[a-z_][a-z0-9_]*", name):
        raise ValueError(f"unsafe PostgreSQL identifier: {name!r}")
    return f'"{name}"'


def get_table_stats(conn) -> list[tuple[str, int, int, float]]:
    """Return (table_name, dead_tuples, live_tuples, dead_pct) per table."""
    cur = conn.execute(
        """
        SELECT relname,
               COALESCE(n_dead_tup, 0) AS dead,
               COALESCE(n_live_tup, 0) AS live,
               CASE WHEN COALESCE(n_live_tup, 0) > 0
                    THEN round(100.0 * COALESCE(n_dead_tup, 0) / n_live_tup, 1)
                    ELSE 0 END AS dead_pct
        FROM pg_stat_user_tables
        WHERE schemaname = 'public'
        ORDER BY n_dead_tup DESC
        """
    )
    return [(r[0], r[1], r[2], float(r[3])) for r in cur.fetchall()]
