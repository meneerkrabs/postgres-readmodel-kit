import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock

from postgres_readmodel import PageCache, read_sql, checkout, open_once


class CacheTests(unittest.TestCase):
    def test_lru_and_replacement(self):
        cache = PageCache(30, 4, 2)
        cache.store('a', {'items': [1, 2]})
        cache.store('b', {})
        self.assertIsNotNone(cache.get('a'))
        cache.store('c', {'items': []})
        self.assertIsNone(cache.get('b'))
        self.assertEqual(cache.items, 3)
        cache.store('a', {})
        self.assertEqual(cache.items, 2)
        cache.store('c', {})
        cache.store('d', {})
        self.assertIsNone(cache.get('a'))

    def test_budget_and_oversize_recovery(self):
        cache = PageCache(30, 3, 10)
        for key in range(2):
            cache.store(key, {'items': (1, 2)})
        self.assertIsNone(cache.get(0))
        self.assertEqual(cache.items, 2)
        cache.store(3, {'items': list(range(4))})
        self.assertEqual(cache.items, 0)
        cache.store(4, {})
        self.assertEqual(cache.get(4), {})

    def test_ttl_boundary_expiry_and_disabled(self):
        cache = PageCache(10, 5, 5, clock=Mock(side_effect=[0, 10, 11]))
        page = {'items': [1]}
        self.assertIs(cache.store(1, page), page)
        self.assertIs(cache.get(1), page)
        self.assertIsNone(cache.get(1))
        self.assertEqual(cache.items, 0)
        disabled = PageCache(0, 5, 5)
        disabled.store(1, page)
        self.assertEqual(disabled.items, 0)


class SchemaTests(unittest.TestCase):
    def test_file_directory_and_legacy_fallback(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / 'schema'
            path.with_suffix('.sql').write_text('legacy')
            with self.assertRaises(FileNotFoundError):
                read_sql(path)
            self.assertEqual(read_sql(path, legacy=True), 'legacy')
            path.mkdir()
            (path / 'ignore.sql').mkdir()
            with self.assertRaises(FileNotFoundError):
                read_sql(path, legacy=True)
            (path / '20.sql').write_text('second')
            (path / '10.sql').write_text('first')
            self.assertEqual(read_sql(path), 'first\n\nsecond')
            self.assertEqual(read_sql(path / '20.sql'), 'second')


class AcquisitionTests(unittest.TestCase):
    def test_default_and_bounded(self):
        factory = Mock()
        checkout(factory, 5)
        factory.assert_called_once_with()
        factory.return_value.connection.assert_called_once_with(timeout=5)
        checkout(factory, 0.8, 2, clock=Mock(side_effect=[100, 100.1]))
        factory.assert_called_with(acquire_timeout=0.8)
        self.assertAlmostEqual(factory.return_value.connection.call_args.kwargs['timeout'], 0.7)

    def test_invalid_or_exhausted(self):
        factory = Mock()
        for value in (0, -1, float('inf'), float('nan')):
            with self.assertRaises(ValueError):
                checkout(factory, 5, value)
        factory.assert_not_called()
        with self.assertRaises(TimeoutError):
            checkout(factory, 5, 1, clock=Mock(side_effect=[0, 1]))
        factory.return_value.connection.assert_not_called()

    def test_first_open_contention_and_retry(self):
        from threading import Lock
        lock = Lock()
        pool = Mock()
        with lock, self.assertRaises(TimeoutError):
            open_once(pool, lock, lambda: False, lambda: None, 0.001)
        pool.open.assert_not_called()
        ready = []
        pool.open.side_effect = [RuntimeError, None]
        def start():
            return open_once(pool, lock, lambda: bool(ready), lambda: ready.append(True))
        with self.assertRaises(RuntimeError):
            start()
        self.assertFalse(ready)
        self.assertIs(start(), pool)
        self.assertIs(start(), pool)
        self.assertEqual(pool.open.call_count, 2)
