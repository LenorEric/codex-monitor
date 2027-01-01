import json
import sqlite3
import unittest
from contextlib import contextmanager
from types import SimpleNamespace
from unittest import mock

import monitor_packages
from monitor_cloud import CloudError
from test_support_webdav import MemoryWebDav


class PackageSyncTests(unittest.TestCase):
    def manager(self, *received):
        db = sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        db.execute('CREATE TABLE package_receipts(destination TEXT, machine TEXT, package TEXT)')
        db.executemany('INSERT INTO package_receipts VALUES(?,?,?)', [('destination', machine, package) for machine, package in received])

        @contextmanager
        def transaction():
            yield db

        store = SimpleNamespace(index=SimpleNamespace(transaction=transaction), machine_id='local', import_package=mock.Mock())
        destination = mock.patch.object(monitor_packages, 'destination', return_value='destination')
        destination.start()
        self.addCleanup(destination.stop)
        return SimpleNamespace(_usage_data=store, _optional_remote_list=mock.Mock(return_value=[]))

    def test_catalog_finds_unlisted_packages_after_database_loss(self):
        received, missing = 'a' * 64, 'b' * 64
        manager = self.manager(('remote', received))
        client = MemoryWebDav()
        monitor_packages.PackageCatalog(client).add([('remote', received), ('local', missing)])
        with mock.patch.object(monitor_packages, '_descriptor', return_value={}) as descriptor, mock.patch.object(monitor_packages, 'records', return_value=[{'row': {}}]):
            result = monitor_packages.fetch(manager, client, object())
        self.assertEqual(result['packagesDownloaded'], 1)
        self.assertEqual(descriptor.call_args.args[2:], ('local', missing))
        manager._usage_data.import_package.assert_called_once_with('destination', 'local', missing, [{'row': {}}])

    def test_backfills_listed_packages_and_unlisted_receipts(self):
        received, listed = 'a' * 64, 'b' * 64
        manager = self.manager(('unlisted', received))
        manager._optional_remote_list.side_effect = [['remote'], [listed + '.enc']]
        client = MemoryWebDav()
        with mock.patch.object(monitor_packages, '_descriptor', return_value={}), mock.patch.object(monitor_packages, 'records', return_value=[]):
            result = monitor_packages.fetch(manager, client, object())
        self.assertEqual(result['packagesDownloaded'], 1)
        self.assertEqual(monitor_packages.PackageCatalog(client).entries, {('unlisted', received), ('remote', listed)})

    def test_catalog_page_rollover_recovers_from_interrupted_link(self):
        client = MemoryWebDav()
        first, second = ('remote', 'a' * 64), ('remote', 'b' * 64)
        with mock.patch.object(monitor_packages, 'CATALOG_PAGE_SIZE', 1):
            monitor_packages.PackageCatalog(client).add([first])
            put = client.put

            def fail_link(path, data, **kwargs):
                if path == monitor_packages._catalog_path(0):
                    raise CloudError('offline', 502)
                return put(path, data, **kwargs)

            with mock.patch.object(client, 'put', side_effect=fail_link), self.assertRaises(CloudError):
                monitor_packages.PackageCatalog(client).add([second])
            self.assertEqual(monitor_packages.PackageCatalog(client).entries, {first})
            monitor_packages.PackageCatalog(client).add([second])
            self.assertEqual(monitor_packages.PackageCatalog(client).entries, {first, second})
            client.delete(monitor_packages._catalog_path(1))
            with self.assertRaises(CloudError):
                monitor_packages.PackageCatalog(client)

    def test_indexed_missing_descriptor_is_a_download_failure(self):
        manager = self.manager()
        client = MemoryWebDav()
        monitor_packages.PackageCatalog(client).add([('remote', 'a' * 64)])
        with self.assertRaisesRegex(CloudError, 'Indexed usage package descriptor is missing'):
            monitor_packages.fetch(manager, client, mock.Mock())

    def test_upload_retry_waits_for_catalog_before_clearing_buffer(self):
        manager = self.manager()
        store = manager._usage_data
        client = MemoryWebDav()
        box = SimpleNamespace(encrypt=lambda purpose, data: data, decrypt=lambda purpose, data, *args: data)
        store.buffer_status = lambda: {}
        with store.index.transaction() as db:
            db.execute('CREATE TABLE processing_meta(name TEXT PRIMARY KEY, value TEXT)')
            db.execute('CREATE TABLE upload_buffer(seq INTEGER, arrived INTEGER, data TEXT)')
            db.execute('INSERT INTO upload_buffer VALUES(1, 1, ?)', ('{"row":{"occurredAt":"2026-01-01T00:00:00Z"}}',))
        def get_meta(db, key):
            row = db.execute('SELECT value FROM processing_meta WHERE name=?', (key,)).fetchone()
            return json.loads(row[0]) if row else None

        store.index.get = get_meta
        store.index.put = lambda db, key, value: db.execute('INSERT OR REPLACE INTO processing_meta VALUES(?, ?)', (key, json.dumps(value)))
        put = client.put

        def fail_catalog(path, data, **kwargs):
            if path == monitor_packages._catalog_path(0):
                raise CloudError('offline', 502)
            return put(path, data, **kwargs)

        with mock.patch.object(client, 'put', side_effect=fail_catalog), self.assertRaises(CloudError):
            monitor_packages.push(manager, client, box)
        with store.index.transaction() as db:
            package = store.index.get(db, 'uploadAttempt')['package']
            self.assertEqual(db.execute('SELECT COUNT(*) FROM upload_buffer').fetchone()[0], 1)
        with mock.patch.object(monitor_packages, 'publish') as publish:
            self.assertEqual(monitor_packages.push(manager, client, box)['packagesUploaded'], 1)
            publish.assert_not_called()
        self.assertEqual(monitor_packages.PackageCatalog(client).entries, {('local', package)})
        with store.index.transaction() as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM upload_buffer').fetchone()[0], 0)
            self.assertIsNone(store.index.get(db, 'uploadAttempt'))

    def test_upload_still_runs_when_download_fails(self):
        with mock.patch.object(monitor_packages, 'fetch', side_effect=ValueError('offline')), mock.patch.object(monitor_packages, 'push', return_value={'packagesUploaded': 1}) as push:
            with self.assertRaisesRegex(CloudError, 'partially completed'):
                monitor_packages.sync(object(), object(), object())
        push.assert_called_once()


if __name__ == '__main__':
    unittest.main()
