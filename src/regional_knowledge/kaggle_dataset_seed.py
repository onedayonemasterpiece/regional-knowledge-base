"""One-time nonempty PG checkpoint into Kaggle, using the existing restore owner.

This seed preserves the accepted prefix. Publication is an intermediate receipt;
only the subsequent native Dataset restore can establish product readiness.
"""
from dataclasses import dataclass
from contextlib import asynccontextmanager
import asyncio
import base64
import hashlib
import http.client
import json
import logging
import os
import shutil
import sqlite3
import stat
import tempfile
from urllib.parse import urlsplit

from .kaggle_dataset_publisher import KaggleDatasetPublisher, DatasetPublicationError, DatasetUpload
from .kaggle_dataset_tickets import DatasetSnapshotTicketIssuer
from .kaggle_pg_snapshot_native import BlobRef, SnapshotError, encode, sha, validate_versions

_LOG = logging.getLogger(__name__)


@dataclass
class PreparedControlFile:
    """Private disk-backed control artifact with its exact upload identity."""

    file: object
    size: int
    sha256: str
    object_count: int = 0

    def chunks(self, chunk_size=1024 * 1024):
        self.file.seek(0)
        while chunk := self.file.read(chunk_size):
            yield chunk

    def close(self):
        self.file.close()


@dataclass(frozen=True)
class DatasetSeedConfig:
    provider_ref: str
    operation_key: str
    versions: dict

    def __post_init__(self):
        validate_versions(self.versions)
        if type(self.operation_key) is not str or not 1 <= len(self.operation_key.encode()) <= 256:
            raise ValueError('stable Dataset seed operation required')

    @classmethod
    def from_wire(cls, value):
        if type(value) is not dict or set(value) != set(cls.__dataclass_fields__):
            raise ValueError('exact Dataset seed configuration required')
        return cls(**value)


def _put_control(grant, data):
    if isinstance(data, PreparedControlFile):
        size, digest = data.size, data.sha256
        if (size, digest) != (grant.size, grant.sha256):
            raise DatasetPublicationError('dataset_control_upload_bytes_changed')

        def verified_chunks():
            actual_digest = hashlib.sha256()
            actual_size = 0
            for chunk in data.chunks():
                actual_size += len(chunk)
                if actual_size > size:
                    raise DatasetPublicationError('dataset_control_upload_bytes_changed')
                actual_digest.update(chunk)
                yield chunk
            if (actual_size, actual_digest.hexdigest()) != (size, digest):
                raise DatasetPublicationError('dataset_control_upload_bytes_changed')

        body = verified_chunks()
    elif type(data) is bytes:
        size, digest = len(data), sha(data)
        if (size, digest) != (grant.size, grant.sha256):
            raise DatasetPublicationError('dataset_control_upload_bytes_changed')
        view = memoryview(data)
        body = (view[offset:offset + 1024 * 1024] for offset in range(0, size, 1024 * 1024))
    else:
        raise TypeError('bytes or prepared disk-backed control file required')
    parsed = urlsplit(grant.url)
    connection = http.client.HTTPSConnection(parsed.hostname, timeout=30)
    try:
        path = parsed.path + ('?' + parsed.query if parsed.query else '')
        connection.request('PUT', path, body=body,
            headers={'Content-Length': str(size), 'Content-Type': 'application/octet-stream'})
        response = connection.getresponse()
        if response.status not in (200, 201, 204):
            _LOG.warning('dataset_control_upload state=failed bytes=%s http_status=%s', size, response.status)
            raise DatasetPublicationError('dataset_control_upload_pending')
    except (OSError, http.client.HTTPException) as exc:
        _LOG.warning('dataset_control_upload state=failed bytes=%s error_type=%s', size, type(exc).__name__)
        raise DatasetPublicationError('dataset_control_upload_pending') from None
    finally:
        connection.close()


class SourceDatasetSeed:
    def binding_current(self,binding):
        return self.startup.binding_current(binding)

    def __init__(self, startup, config, publisher):
        self.startup, self.config, self.publisher = startup, config, publisher
        self.queue = startup.config.queue
        self.tickets = DatasetSnapshotTicketIssuer(self.queue, publisher,
            current=self.binding_current, writer_guard=startup.config.writer_owner)
        with self.queue.connect() as db:
            db.execute('''CREATE TABLE IF NOT EXISTS rkb_dataset_seed(
                operation_key TEXT PRIMARY KEY, provider_ref TEXT NOT NULL,
                state TEXT NOT NULL, package_json TEXT, version INTEGER)''')
            row = db.execute('SELECT * FROM rkb_dataset_seed WHERE operation_key=?', (config.operation_key,)).fetchone()
            if row is None:
                db.execute("INSERT INTO rkb_dataset_seed VALUES(?,?,'pending',NULL,NULL)",
                    (config.operation_key, config.provider_ref))
            elif row['provider_ref'] != config.provider_ref:
                raise DatasetPublicationError('dataset_seed_operation_changed')

    def published(self):
        with self.queue.connect(write=False) as db:
            row=db.execute('SELECT state FROM rkb_dataset_seed WHERE operation_key=?', (self.config.operation_key,)).fetchone()
        return row is not None and row['state']=='published'

    def _prefix_ready(self,proof):
        return (proof is not None and proof.current() and not proof.pending
            and proof.accepted_sequence==proof.applied_sequence
            and proof.accepted_sequence==self.startup.config.spool._source_covered_sequence)

    def _control(self,physical,proof):return physical._control(proof)

    async def _prepare_prefix(self,proof):pass

    # The one-time first seed still owns the full intake barrier. Only the
    # work-cycle subclass permits concurrent application under a physical
    # WAL-consistent backup, with a short protected prefix selection below.
    concurrent_capture=False

    @asynccontextmanager
    async def capture_guard(self,binding):
        async with self.startup.config.spool._lock:
            yield

    @asynccontextmanager
    async def prefix_guard(self,binding):
        yield

    async def _capture(self,physical,bridge,binding,sequence):
        return await physical.native.capture(binding,versions=dict(self.config.versions),expected_sequence=sequence)

    async def _journal_control(self):
        """Build the recovery manifest incrementally in a private disk spool.

        The previous implementation retained every object plus its base64 and
        final JSON copies in MCP memory. Large recovery journals could therefore
        OOM-kill the owner after the expensive PG archive had already uploaded.
        S3 listing order is not assumed; object keys are ordered on disk.
        """
        store = self.startup.config.spool.journal.store
        temp_dir = self.queue.path.parent
        try:
            directory = temp_dir.stat()
            free_bytes = shutil.disk_usage(temp_dir).free
        except OSError as exc:
            raise SnapshotError('dataset_seed_control_spool_unavailable') from exc
        if (temp_dir.is_symlink() or not stat.S_ISDIR(directory.st_mode)
                or stat.S_IMODE(directory.st_mode) & 0o077):
            raise SnapshotError('dataset_seed_control_spool_not_private')
        # Leave one eighth of current free space for the live SQLite/WAL and
        # service activity; account for both scratch artifacts in the remaining budget.
        disk_budget = free_bytes - free_bytes // 8
        if disk_budget < 1024 * 1024:
            raise SnapshotError('dataset_seed_control_spool_budget')
        spool = tempfile.SpooledTemporaryFile(
            max_size=1024 * 1024, mode='w+b', dir=str(temp_dir))
        index_db = None
        index_fd = None
        index_path = None
        digest = hashlib.sha256()
        size = 0

        def write(chunk):
            nonlocal size
            index_size = os.fstat(index_fd).st_size if index_fd is not None else 0
            if size + index_size + len(chunk) > disk_budget:
                raise SnapshotError('dataset_seed_control_spool_budget')
            try:
                written = spool.write(chunk)
            except OSError as exc:
                raise SnapshotError('dataset_seed_control_spool_unavailable') from exc
            if written != len(chunk):
                raise SnapshotError('dataset_seed_control_spool_short_write')
            digest.update(chunk)
            size += len(chunk)

        try:
            # The S3-compatible endpoint does not promise sorted listing. Keep
            # the previous sorted(result) contract with a disk-backed key index.
            # Disable journaling for disposable scratch data and unlink the file
            # after opening it, so an OOM-killed process leaves no temp artifact.
            index_fd, index_path = tempfile.mkstemp(
                dir=str(temp_dir), prefix='rkb-seed-keys-', suffix='.sqlite')
            index_db = sqlite3.connect(index_path, check_same_thread=False)
            await asyncio.to_thread(index_db.execute, 'PRAGMA journal_mode=OFF')
            await asyncio.to_thread(index_db.execute, 'PRAGMA synchronous=OFF')
            os.unlink(index_path)
            index_path = None
            await asyncio.to_thread(index_db.execute,
                'CREATE TABLE object_keys (key TEXT PRIMARY KEY, size INTEGER NOT NULL) WITHOUT ROWID')
            cursor = None
            while True:
                options = dict(Bucket=store.bucket, Prefix=store.prefix, MaxKeys=1000)
                if cursor:
                    options['ContinuationToken'] = cursor
                page = await asyncio.to_thread(store.client.list_objects_v2, **options)
                entries = [(item['Key'], item['Size']) for item in page.get('Contents', [])
                    if '/snapshots/' not in item['Key']]
                try:
                    await asyncio.to_thread(index_db.executemany,
                        'INSERT INTO object_keys(key,size) VALUES(?,?)', entries)
                    await asyncio.to_thread(index_db.commit)
                except sqlite3.IntegrityError as exc:
                    raise SnapshotError('dataset_seed_journal_listing_duplicate') from exc
                except sqlite3.OperationalError as exc:
                    raise SnapshotError('dataset_seed_control_index_unavailable') from exc
                if size + os.fstat(index_fd).st_size > disk_budget:
                    raise SnapshotError('dataset_seed_control_spool_budget')
                if not page.get('IsTruncated'):
                    break
                next_cursor = page.get('NextContinuationToken')
                if not isinstance(next_cursor, str) or not next_cursor or next_cursor == cursor:
                    raise SnapshotError('dataset_seed_journal_cursor_invalid')
                cursor = next_cursor

            # This is byte-for-byte the canonical encode() representation:
            # sorted top-level keys and sorted object records, compact UTF-8 JSON.
            write(b'{"codec":"rkb.dataset-journal.v1","objects":[')
            rows = await asyncio.to_thread(index_db.execute,
                'SELECT key,size FROM object_keys ORDER BY key')
            object_count = 0
            while page_rows := await asyncio.to_thread(rows.fetchmany, 1000):
                for key, expected_size in page_rows:
                    if expected_size > 1024 * 1024:
                        raise SnapshotError('dataset_seed_journal_object_budget')
                    obj = await store.read(key, max_bytes=1024 * 1024)
                    if obj is None:
                        raise SnapshotError('dataset_seed_journal_object_missing')
                    if len(obj.data) != expected_size:
                        raise SnapshotError('dataset_seed_journal_object_changed')
                    record = json.dumps(
                        dict(key=key, token=obj.token,
                             data_b64=base64.b64encode(obj.data).decode('ascii')),
                        sort_keys=True, separators=(',', ':'), ensure_ascii=False,
                        allow_nan=False).encode('utf-8')
                    if object_count:
                        write(b',')
                    write(record)
                    object_count += 1
                    del record, obj
            write(b']}')
            spool.flush()
            spool.seek(0)
            _LOG.info('dataset_seed_journal_spooled objects=%s bytes=%s memory_limit_bytes=%s',
                object_count, size, 1024 * 1024)
            return PreparedControlFile(spool, size, digest.hexdigest())
        except BaseException:
            spool.close()
            raise
        finally:
            if index_db is not None:
                index_db.close()
            if index_fd is not None:
                os.close(index_fd)
            if index_path is not None:
                try:
                    os.unlink(index_path)
                except FileNotFoundError:
                    pass

    def _journal_publications(self, journal_control):
        """Return the versioned journal files to attach to this Dataset version."""
        return [('journal-control.json',journal_control)]

    def _journal_base_version(self):
        return None

    async def capture_once(self, binding):
        with self.queue.connect(write=False) as db:
            row = db.execute('SELECT * FROM rkb_dataset_seed WHERE operation_key=?', (self.config.operation_key,)).fetchone()
        if row['state'] == 'published':
            return row['version']
        if row['package_json'] is not None:
            package = json.loads(row['package_json'])
        else:
            restorer = self.startup.restorer
            if restorer is None or not restorer.complete or restorer.physical is None:
                raise SnapshotError('dataset_seed_requires_verified_native_restore')
            physical = restorer.physical
            bridge = restorer.dispatch
            # Restore used its original S3 tickets once; capture now uploads
            # directly to Kaggle. No provider credential reaches the notebook.
            bridge.snapshot_tickets = self.tickets
            async with self.capture_guard(binding):
                if self.concurrent_capture and await asyncio.to_thread(self.publisher.observe) is None:
                    _LOG.error('dataset_checkpoint_existing_dataset_missing exit_status=77')
                    raise SystemExit(77)
                proof = self.startup.coverage
                await self._prepare_prefix(proof)
                # Read the old accepted/applied boundary and its compact source
                # heads under ONE short spool exclusion. Release it BEFORE the
                # physical pg_basebackup and Dataset publication so later
                # accepted commands can advance while this prefix is saved.
                async with self.prefix_guard(binding):
                    proof = self.startup.coverage
                    if not self._prefix_ready(proof):
                        raise SnapshotError('dataset_seed_requires_drained_prefix')
                    if await self.startup.config.spool.journal.head()!=proof.head:
                        raise SnapshotError('dataset_seed_capture_prefix_changed')
                    control = self._control(physical,proof)
                descriptor = await self._capture(physical,bridge,binding,proof.applied_sequence)
                if (descriptor['database_generation'] != proof.database_generation
                        or descriptor['writer_generation'] != self.startup.config.writer_generation
                        or descriptor['applied_sequence'] != proof.applied_sequence
                        or descriptor['versions'] != self.config.versions
                        or not self.binding_current(binding)
                        or (not self.concurrent_capture and
                            await self.startup.config.spool.journal.head()!=proof.head)):
                    raise SnapshotError('dataset_seed_capture_prefix_changed')
                archive = self.tickets.uploaded_file(BlobRef(**descriptor['blob']))
                control_ref = dict(key=self.startup.config.spool.journal.prefix+'/source-base-control/'+sha(control),
                    sha256=sha(control), length=len(control))
                manifest = encode(dict(descriptor, codec='rkb.pg-physical-base.v1',
                    stream=self.startup.config.spool.journal.stream,
                    journal_head=proof.head.reference.wire() if proof.head else None, source_control=control_ref))
                # Only bounded recovery metadata is uploaded from Dev.
                files = [archive]
                journal_control = await self._journal_control()
                try:
                    journal_files = self._journal_publications(journal_control)
                except BaseException:
                    if isinstance(journal_control, PreparedControlFile):
                        journal_control.close()
                    raise
                try:
                    for name, data in (('base-manifest.json', manifest),
                            ('source-control.json', control), *journal_files):
                        # These uploads are unpublished preparation. Keep their
                        # tokens only with the complete publication intent below,
                        # rather than pinning changing control bytes to old URLs.
                        if isinstance(data, DatasetUpload):
                            if data.name != name:
                                raise DatasetPublicationError('dataset_journal_baseline_name_changed')
                            files.append(data)
                            continue
                        if isinstance(data, PreparedControlFile):
                            size, digest = data.size, data.sha256
                        else:
                            size = len(data)
                            digest = await asyncio.to_thread(sha, data)
                        async with self.startup.config.writer_owner(self.startup.config.writer_generation):
                            if not self.binding_current(binding):
                                raise DatasetPublicationError('dataset_capture_writer_changed')
                            grant = await asyncio.to_thread(lambda: self.publisher.reserve(
                                name=name, size=size, sha256=digest, now=self.tickets.clock()))
                            if not self.binding_current(binding):
                                raise DatasetPublicationError('dataset_capture_writer_changed')
                        await asyncio.to_thread(_put_control, grant, data)
                        files.append(grant)
                finally:
                    for _, data in journal_files:
                        if isinstance(data, PreparedControlFile):
                            data.close()
                previous = await asyncio.to_thread(self.publisher.observe)
                package = dict(files=[dict(name=f.name, size=f.size, sha256=f.sha256, token=f.token, url=f.url) for f in files],
                    previous_version=previous, base_sequence=proof.applied_sequence,
                    database_generation=proof.database_generation, manifest_sha256=sha(manifest))
                journal_base_version=self._journal_base_version()
                if journal_base_version is not None:
                    package['journal_base_version']=journal_base_version
                with self.queue.connect() as db:
                    db.execute("UPDATE rkb_dataset_seed SET state='publishing',package_json=? WHERE operation_key=?",
                        (json.dumps(package, separators=(',', ':')), self.config.operation_key))
                # Intent is committed before the create/version effect.
                version = await asyncio.to_thread(self.publisher.finalize,
                    files=tuple(files), operation=self.config.operation_key, previous_version=previous)
                return self._published(version, package)
        expected = 1 if package['previous_version'] is None else package['previous_version']+1
        files=tuple(DatasetUpload(**f) for f in package['files'])
        if await asyncio.to_thread(self.publisher.reconcile, files=files,
                operation=self.config.operation_key, expected_version=expected):
            return self._published(expected, package)
        known=await asyncio.to_thread(self.publisher.published_version, operation=self.config.operation_key)
        if known is not None and await asyncio.to_thread(self.publisher.reconcile, files=files,
                operation=self.config.operation_key, expected_version=known):
            return self._published(known, package)
        raise DatasetPublicationError('dataset_seed_publication_pending')

    def _published(self, version, package):
        with self.queue.connect() as db:
            db.execute("UPDATE rkb_dataset_seed SET state='published',version=? WHERE operation_key=?",
                (version, self.config.operation_key))
        _LOG.info('dataset_seed_published provider_ref=%s version=%s base_sequence=%s manifest_sha256=%s native_restore_pending=true',
            self.config.provider_ref, version, package['base_sequence'], package['manifest_sha256'])
        return version
