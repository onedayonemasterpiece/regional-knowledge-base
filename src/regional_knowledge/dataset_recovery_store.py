"""Existing control journal staged locally between versioned Dataset checkpoints.

This is pending control state in the existing queue, never remote persistence.
Only exact bytes covered by an independently verified Dataset version qualify
for a remote outcome receipt. PG archives stay in Kaggle and are not read here.
"""
from __future__ import annotations

import base64
import hashlib
import json
import logging
import secrets
import shutil
import sqlite3
import stat
import tempfile

from .kaggle_dataset_base import DatasetCheckpoint
from .recovery_journal import StoredObject, ObjectRef, JournalConflict, JournalLimit

CONTROL_PAGE_SIZE = 16


class DatasetRecoveryStore:
    def __init__(self, queue, *, checkpoint, manifest_ref, publisher, writer_guard, stream):
        if type(checkpoint) is not DatasetCheckpoint:
            raise TypeError('typed versioned Dataset checkpoint required')
        self.queue,self.checkpoint,self.publisher,self.writer_guard=queue,checkpoint,publisher,writer_guard
        self.prefix='recovery/v1/'+hashlib.sha256(stream.encode()).hexdigest()+'/'
        self.storage_identity=hashlib.sha256(json.dumps(['kaggle-dataset',checkpoint.owner_slug,
            checkpoint.dataset_slug,self.prefix],separators=(',',':')).encode()).hexdigest()
        with queue.connect() as db:
            db.execute('''CREATE TABLE IF NOT EXISTS rkb_dataset_recovery_objects(
                storage TEXT NOT NULL,key TEXT NOT NULL,data BLOB NOT NULL,token TEXT NOT NULL,
                covered_version INTEGER,PRIMARY KEY(storage,key))''')
            db.execute('CREATE INDEX IF NOT EXISTS rkb_dataset_recovery_pending '
                'ON rkb_dataset_recovery_objects(storage) WHERE covered_version IS NULL')
            # Keep the cumulative post-baseline object set in a small side index.
            # Querying covered_version across the multi-GB history table is not
            # viable; this table contains only objects actually published in deltas.
            db.execute('''CREATE TABLE IF NOT EXISTS rkb_dataset_recovery_delta_coverage(
                storage TEXT NOT NULL,key TEXT NOT NULL,covered_version INTEGER NOT NULL,
                PRIMARY KEY(storage,key))''')
            db.execute('''CREATE TABLE IF NOT EXISTS rkb_dataset_recovery_store(
                storage TEXT PRIMARY KEY,origin_storage TEXT NOT NULL,checkpoint_json TEXT NOT NULL,latest_json TEXT)''')
            columns={r[1] for r in db.execute('PRAGMA table_info(rkb_dataset_recovery_store)')}
            if 'latest_json' not in columns:db.execute('ALTER TABLE rkb_dataset_recovery_store ADD COLUMN latest_json TEXT')
            existing=db.execute('SELECT * FROM rkb_dataset_recovery_store WHERE storage=?',(self.storage_identity,)).fetchone()
            previous=db.execute('SELECT storage_sha256 FROM rkb_writer_control WHERE id=1').fetchone()
        self.origin_storage_identity=existing['origin_storage'] if existing is not None else previous['storage_sha256']
        if existing is not None:
            if json.loads(existing['checkpoint_json'])!=checkpoint.wire():
                if not existing['latest_json'] or json.loads(existing['latest_json'])!=checkpoint.wire():
                    saved=DatasetCheckpoint.from_wire(json.loads(existing['latest_json'] or existing['checkpoint_json']))
                    historical=(checkpoint.dataset_version<saved.dataset_version
                        and checkpoint.base_sequence<=saved.base_sequence)
                    if (checkpoint.database_generation!=saved.database_generation
                            or (not historical and (checkpoint.dataset_version<=saved.dataset_version
                                or checkpoint.base_sequence<=saved.base_sequence))):
                        raise JournalConflict('dataset_checkpoint_change_requires_verified_promotion')
                    # Frozen verified input and newer explicit restore input are separate from Saved.
                    # Remember only immutable provider metadata; native prepare
                    # still verifies the archive/PG before serving or promotion.
                    def retained_control(file,key):
                        with queue.connect(write=False) as db:
                            row=db.execute('SELECT data,covered_version FROM rkb_dataset_recovery_objects WHERE storage=? AND key=?',
                                (self.storage_identity,key)).fetchone()
                        if historical and (row is None or row[1] is None
                                or not 1<=row[1]<=checkpoint.dataset_version):
                            raise JournalConflict('dataset_historical_control_unverified')
                        if row is None:return publisher.read_control(file,version=checkpoint.dataset_version)
                        if len(row[0])!=file.size or hashlib.sha256(row[0]).hexdigest()!=file.sha256:
                            raise JournalConflict('dataset_control_metadata_binding_changed')
                        return row[0]
                    manifest_bytes=retained_control(checkpoint.manifest,manifest_ref.key)
                    control_bytes=retained_control(checkpoint.control,self.prefix+'source-base-control/'+checkpoint.control.sha256)
                    manifest=json.loads(manifest_bytes)
                    control_key=self.prefix+'source-base-control/'+checkpoint.control.sha256
                    if (manifest_ref!=ObjectRef(self.prefix+'snapshots/manifests/'+checkpoint.manifest.sha256,
                            checkpoint.manifest.sha256,checkpoint.manifest.size,checkpoint.base_sequence)
                            or manifest.get('database_generation')!=checkpoint.database_generation
                            or manifest.get('applied_sequence')!=checkpoint.base_sequence
                            or manifest.get('source_control')!=dict(key=control_key,
                                sha256=checkpoint.control.sha256,length=checkpoint.control.size)):
                        raise JournalConflict('dataset_control_metadata_binding_changed')
                    with queue.connect() as db:
                        db.executemany('INSERT OR IGNORE INTO rkb_dataset_recovery_objects VALUES(?,?,?,?,?)',
                            [(self.storage_identity,key,raw,'dataset:'+str(checkpoint.dataset_version)+':restore',checkpoint.dataset_version)
                             for key,raw in ((manifest_ref.key,manifest_bytes),(control_key,control_bytes))])
                else:
                    with queue.connect() as db:
                        db.execute('UPDATE rkb_dataset_recovery_store SET checkpoint_json=? WHERE storage=?',
                            (json.dumps(checkpoint.wire(),sort_keys=True,separators=(',',':')),self.storage_identity))
        else:
            stream_read=getattr(publisher,'iter_control_chunks',None)
            if callable(stream_read):
                journal_source=stream_read(checkpoint.journal,version=checkpoint.dataset_version)
                delta_source=(stream_read(checkpoint.journal_delta,version=checkpoint.dataset_version)
                    if checkpoint.journal_delta is not None else None)
            else:
                journal_source=publisher.read_control(checkpoint.journal,version=checkpoint.dataset_version)
                delta_source=(publisher.read_control(checkpoint.journal_delta,version=checkpoint.dataset_version)
                    if checkpoint.journal_delta is not None else None)
            control_bytes=publisher.read_control(checkpoint.control,version=checkpoint.dataset_version)
            manifest_bytes=publisher.read_control(checkpoint.manifest,version=checkpoint.dataset_version)
            self._import(checkpoint,manifest_ref,journal_source,delta_source,control_bytes,manifest_bytes)
        writer_guard.bind_store(self)

    def _key(self,key):
        if (type(key) is not str or not key.startswith(self.prefix) or len(key)>2048
                or any(part in ('','.','..') for part in key.split('/'))):
            raise ValueError('Dataset journal object outside fixed stream')

    def _journal_objects(self,source):
        """Decode one canonical v1 envelope object at a time from bytes or chunks."""
        prefix='{"codec":"rkb.dataset-journal.v1","objects":['
        if type(source) is bytes:
            # Keep the compatibility bytes API on the same bounded parser path
            # as the native provider stream; a single giant chunk makes each
            # buffer slice quadratic in the total journal size.
            chunks=(source[offset:offset+65536] for offset in range(0,len(source),65536))
        else:
            chunks=iter(source)
        decoder=json.JSONDecoder(object_pairs_hook=self._unique_json_object,
            parse_constant=lambda _:(_ for _ in ()).throw(ValueError('nonfinite')))
        buffer='';eof=False

        def fill():
            nonlocal buffer,eof
            if eof:return
            try:chunk=next(chunks)
            except StopIteration:
                eof=True;return
            if type(chunk) is not bytes:
                raise JournalConflict('dataset_control_stream_chunk_invalid')
            try:buffer+=chunk.decode('ascii')
            except UnicodeDecodeError:
                raise JournalConflict('dataset_control_stream_encoding_invalid') from None

        def finish():
            nonlocal buffer
            while not eof:fill()
            if buffer:
                raise JournalConflict('dataset_control_envelope_trailing_bytes')

        while len(buffer)<len(prefix) and not eof:fill()
        if not buffer.startswith(prefix):
            raise JournalConflict('dataset_control_journal_codec')
        buffer=buffer[len(prefix):]
        while True:
            while not buffer and not eof:fill()
            if buffer.startswith(']}'):
                buffer=buffer[2:];finish();return
            while True:
                try:
                    value,end=decoder.raw_decode(buffer)
                    break
                except json.JSONDecodeError:
                    if eof or len(buffer)>2*1024*1024:
                        raise JournalConflict('dataset_control_object_invalid') from None
                    fill()
            raw=buffer[:end]
            canonical=json.dumps(value,sort_keys=True,separators=(',',':'),ensure_ascii=False)
            if type(value) is not dict or raw!=canonical or set(value)!={'key','data_b64','token'}:
                raise JournalConflict('dataset_control_object_invalid')
            buffer=buffer[end:]
            while (not buffer or buffer in (',',']')) and not eof:
                fill()
            if buffer.startswith(','):
                buffer=buffer[1:]
                more=True
            elif buffer.startswith(']}'):
                buffer=buffer[2:]
                more=False
            else:
                raise JournalConflict('dataset_control_object_separator_invalid')
            yield value
            if not more:
                finish();return

    @staticmethod
    def _unique_json_object(pairs):
        value={}
        for key,item in pairs:
            if key in value:raise ValueError('duplicate JSON object key')
            value[key]=item
        return value

    def _import(self,checkpoint,manifest_ref,journal_source,delta_source,control_bytes,manifest_bytes):
        manifest=json.loads(manifest_bytes)
        if (manifest_ref.sha256!=checkpoint.manifest.sha256
                or manifest_ref.length!=len(manifest_bytes) or manifest_ref.last_sequence!=checkpoint.base_sequence
                or manifest.get('source_control',{}).get('sha256')!=hashlib.sha256(control_bytes).hexdigest()
                or manifest.get('source_control',{}).get('length')!=len(control_bytes)):
            raise JournalConflict('dataset_control_metadata_binding_changed')
        control_key=manifest.get('source_control',{}).get('key')
        self._key(manifest_ref.key);self._key(control_key)
        with self.queue.connect() as db:
            def insert_envelope(source,covered_version,*,cumulative_delta=False):
                if source is None:return
                if type(covered_version) is not int or covered_version < 1:
                    raise JournalConflict('dataset_journal_coverage_version_invalid')
                for item in self._journal_objects(source):
                    key=item['key'];self._key(key)
                    token=item['token']
                    if type(token) is not str or not token or len(token)>1024:
                        raise JournalConflict('dataset_control_object_token_invalid')
                    try:raw=base64.b64decode(item['data_b64'],validate=True)
                    except (ValueError,TypeError):
                        raise JournalConflict('dataset_control_object_base64_invalid') from None
                    if len(raw)>1024*1024:
                        raise JournalLimit('dataset_control_object_budget')
                    try:
                        db.execute('INSERT INTO rkb_dataset_recovery_objects VALUES(?,?,?,?,?)',
                            (self.storage_identity,key,raw,token,covered_version))
                        if cumulative_delta:
                            db.execute('INSERT INTO rkb_dataset_recovery_delta_coverage VALUES(?,?,?)',
                                (self.storage_identity,key,covered_version))
                    except sqlite3.IntegrityError:
                        raise JournalConflict('dataset_control_object_duplicated') from None
            # The baseline is the immutable v1 genesis source; append the
            # cumulative delta only after its complete object stream validates.
            insert_envelope(journal_source,checkpoint.journal_baseline_version)
            insert_envelope(delta_source,checkpoint.dataset_version,cumulative_delta=True)
            for key,raw,tag in ((manifest_ref.key,manifest_bytes,'manifest'),
                    (control_key,control_bytes,'control')):
                try:
                    db.execute('INSERT INTO rkb_dataset_recovery_objects VALUES(?,?,?,?,?) '
                        'ON CONFLICT(storage,key) DO UPDATE SET data=excluded.data,token=excluded.token, '
                        'covered_version=excluded.covered_version',
                        (self.storage_identity,key,raw,
                         'dataset:'+str(checkpoint.dataset_version)+':'+tag,checkpoint.dataset_version))
                except sqlite3.IntegrityError:
                    raise JournalConflict('dataset_control_object_duplicated') from None
            db.execute('INSERT INTO rkb_dataset_recovery_store(storage,origin_storage,checkpoint_json) VALUES(?,?,?)',
                (self.storage_identity,self.origin_storage_identity,json.dumps(checkpoint.wire(),sort_keys=True,separators=(',',':'))))

    @property
    def latest_checkpoint(self):
        with self.queue.connect(write=False) as db:
            row=db.execute('SELECT checkpoint_json,latest_json FROM rkb_dataset_recovery_store WHERE storage=?',
                (self.storage_identity,)).fetchone()
        return DatasetCheckpoint.from_wire(json.loads(row['latest_json'] or row['checkpoint_json']))

    def _covered_command_bindings(self):
        return ("key LIKE ? AND covered_version IS NOT NULL AND EXISTS ("
                "SELECT 1 FROM rkb_dataset_recovery_objects outcome "
                "JOIN rkb_dataset_recovery_objects locator ON locator.storage=outcome.storage "
                "AND locator.key=?||json_extract(CASE WHEN json_valid(CAST(outcome.data AS TEXT)) "
                "THEN CAST(outcome.data AS TEXT) END,'$.sequence') "
                "JOIN rkb_dataset_recovery_objects accepted ON accepted.storage=locator.storage "
                "AND accepted.key=?||json_extract(CASE WHEN json_valid(CAST(locator.data AS TEXT)) "
                "THEN CAST(locator.data AS TEXT) END,'$.manifest.sha256') "
                "WHERE outcome.storage=command.storage AND outcome.key=?||substr(command.key,?) "
                "AND outcome.covered_version IS NOT NULL AND locator.covered_version IS NOT NULL "
                "AND accepted.covered_version IS NOT NULL)",
                (self.prefix+'commands/%',self.prefix+'accepted/sequences/',
                 self.prefix+'accepted/manifests/',self.prefix+'outcomes/',len(self.prefix+'commands/')+1))

    def export_control(self):
        """Compatibility bytes API; checkpoint publication uses prepare_control()."""
        prepared=self.prepare_control()
        try:
            prepared.file.seek(0)
            return prepared.file.read()
        finally:
            prepared.close()

    def prepare_control(self, *, base_version=None):
        """Prepare recovery objects, optionally relative to a saved Dataset baseline.

        ``base_version`` is a journal Dataset coverage watermark, not a PG cursor.
        """
        if base_version is not None and (type(base_version) is not int or base_version < 1):
            raise ValueError('verified journal baseline version required')
        # Import lazily to keep the Dataset store independent during module initialization.
        from .kaggle_dataset_seed import PreparedControlFile

        temp_dir=self.queue.path.parent
        try:
            directory=temp_dir.stat()
            free_bytes=shutil.disk_usage(temp_dir).free
        except OSError as exc:
            raise JournalConflict('dataset_control_spool_unavailable') from exc
        if (temp_dir.is_symlink() or not stat.S_ISDIR(directory.st_mode)
                or stat.S_IMODE(directory.st_mode)&0o077):
            raise JournalConflict('dataset_control_spool_not_private')
        disk_budget=free_bytes-free_bytes//8
        if disk_budget<1024*1024:
            raise JournalLimit('dataset_control_spool_budget')
        try:
            spool=tempfile.SpooledTemporaryFile(max_size=1024*1024,mode='w+b',dir=str(temp_dir))
        except OSError as exc:
            raise JournalConflict('dataset_control_spool_unavailable') from exc
        digest=hashlib.sha256()
        size=0

        def write(chunk):
            nonlocal size
            if size+len(chunk)>disk_budget:
                raise JournalLimit('dataset_control_spool_budget')
            try:
                written=spool.write(chunk)
            except OSError as exc:
                raise JournalConflict('dataset_control_spool_unavailable') from exc
            if written!=len(chunk):
                raise JournalConflict('dataset_control_spool_short_write')
            digest.update(chunk)
            size+=len(chunk)

        try:
            write(b'{"codec":"rkb.dataset-journal.v1","objects":[')
            count=0
            with self.queue.connect(write=False) as db:
                # Exact commands remain in sealed segments, without duplicate bindings.
                covered,params=self._covered_command_bindings()
                if base_version is None:
                    query=('SELECT key,data,token FROM rkb_dataset_recovery_objects AS command WHERE storage=? '
                        'AND key NOT LIKE ? AND NOT ('+covered+') ORDER BY key')
                    query_params=(self.storage_identity,self.prefix+'snapshots/%')+params
                else:
                    # Pending rows use the existing partial index. Previously
                    # published post-baseline rows come from the compact delta
                    # coverage table, not a scan of all 4GB+ of saved history.
                    pending=('SELECT command.key,command.data,command.token '
                        'FROM rkb_dataset_recovery_objects AS command INDEXED BY rkb_dataset_recovery_pending '
                        'WHERE command.storage=? AND command.key NOT LIKE ? '
                        'AND command.covered_version IS NULL AND NOT ('+covered+')')
                    cumulative=('SELECT object.key,object.data,object.token '
                        'FROM rkb_dataset_recovery_delta_coverage AS delta '
                        'CROSS JOIN rkb_dataset_recovery_objects AS object '
                        'WHERE delta.storage=? AND delta.covered_version>? '
                        'AND object.storage=delta.storage AND object.key=delta.key '
                        'AND object.covered_version>? AND object.key NOT LIKE ?')
                    query='SELECT key,data,token FROM ('+pending+' UNION ALL '+cumulative+') ORDER BY key'
                    query_params=(self.storage_identity,self.prefix+'snapshots/%')+params+(
                        self.storage_identity,base_version,base_version,self.prefix+'snapshots/%')
                rows=db.execute(query,query_params)
                # A single row per fetch bounds per-record base64/JSON temporaries.
                while page:=rows.fetchmany(1):
                    row=page[0]
                    if len(row['data'])>1024*1024:
                        raise JournalLimit('dataset_control_object_budget')
                    record=json.dumps(dict(key=row['key'],token=row['token'],
                        data_b64=base64.b64encode(row['data']).decode()),sort_keys=True,
                        separators=(',',':')).encode()
                    if count:
                        write(b',')
                    write(record)
                    count+=1
                    del record
            write(b']}')
            spool.flush()
            spool.seek(0)
            return PreparedControlFile(spool,size,digest.hexdigest(),count)
        except BaseException:
            spool.close()
            raise

    def pending_control(self):
        """Exact pending control revision for the existing grouped owner.

        Tokens change on every CAS, including a same-byte rewrite. Only small
        metadata is read here; source commands still use their native cursor.
        """
        digest=hashlib.sha256();count=0
        with self.queue.connect(write=False) as db:
            rows=db.execute('SELECT key,token FROM rkb_dataset_recovery_objects WHERE storage=? '
                'AND key>=? AND key<? AND covered_version IS NULL ORDER BY key',
                (self.storage_identity,self.prefix+'control/',self.prefix+'control0'))
            while page:=rows.fetchmany(CONTROL_PAGE_SIZE):
                for row in page:
                    count+=1
                    digest.update(json.dumps([row['key'],row['token']],separators=(',',':')).encode())
        return digest.hexdigest() if count else None

    def promote(self,checkpoint,native_readback,*,manifest_ref,current=None):
        expected=dict(dataset_ref=checkpoint.owner_slug+'/'+checkpoint.dataset_slug,dataset_version=checkpoint.dataset_version,
            base_sequence=checkpoint.base_sequence,archive_sha256=checkpoint.archive.sha256,archive_size=checkpoint.archive.size)
        if native_readback!=expected:raise JournalConflict('dataset_native_snapshot_readback_changed')
        old=self.latest_checkpoint
        if checkpoint==old:return  # Lost promotion ACK: never cover later local writes.
        if checkpoint.journal_delta is not None and (
                checkpoint.journal!=old.journal
                or checkpoint.journal_base_version!=old.journal_baseline_version):
            raise JournalConflict('dataset_checkpoint_journal_baseline_changed')
        if (checkpoint.dataset_version<=old.dataset_version or checkpoint.base_sequence<old.base_sequence
                or checkpoint.database_generation!=old.database_generation
                or (checkpoint.owner_slug,checkpoint.dataset_slug)!=(old.owner_slug,old.dataset_slug)):
            raise JournalConflict('dataset_checkpoint_promotion_predecessor')
        journal_file=checkpoint.journal_delta or checkpoint.journal
        stream_read=getattr(self.publisher,'iter_control_chunks',None)
        journal_source=(stream_read(journal_file,version=checkpoint.dataset_version)
            if callable(stream_read) else
            self.publisher.read_control(journal_file,version=checkpoint.dataset_version))
        manifest=self.publisher.read_control(checkpoint.manifest,version=checkpoint.dataset_version)
        control=self.publisher.read_control(checkpoint.control,version=checkpoint.dataset_version)
        # Legacy v1 and cumulative delta use the same canonical envelope. Parse
        # records lazily so even the original 1.77GB baseline can be promoted
        # without retaining it or a materialized object list in memory.
        objects=self._journal_objects(journal_source)
        m=json.loads(manifest)
        c=json.loads(control)
        if ((manifest_ref.sha256,manifest_ref.length,manifest_ref.last_sequence)!=(
                    checkpoint.manifest.sha256,checkpoint.manifest.size,checkpoint.base_sequence)
                or (m.get('database_generation'),m.get('applied_sequence'))!=(
                    checkpoint.database_generation,checkpoint.base_sequence)
                or (m.get('blob',{}).get('sha256'),m.get('blob',{}).get('size'))!=(
                    checkpoint.archive.sha256,checkpoint.archive.size)
                or (c.get('database_generation'),c.get('sequence'))!=(
                    checkpoint.database_generation,checkpoint.base_sequence)
                or hashlib.sha256(control).hexdigest()!=m['source_control']['sha256']):
            raise JournalConflict('dataset_checkpoint_promoted_control_changed')
        with self.queue.connect() as db:
            # Fence the local pointer and exact coverage in one transaction.
            # A writer retirement during remote readback must not promote, and
            # a competing promotion must not be overwritten by a stale caller.
            if not db.in_transaction:db.execute('BEGIN IMMEDIATE')
            row=db.execute('SELECT checkpoint_json,latest_json FROM rkb_dataset_recovery_store WHERE storage=?',
                (self.storage_identity,)).fetchone()
            if json.loads(row['latest_json'] or row['checkpoint_json'])!=old.wire():
                raise JournalConflict('dataset_checkpoint_promotion_predecessor')
            if current is not None and not current():
                raise JournalConflict('dataset_checkpoint_writer_changed')
            for item in objects:
                self._key(item['key']);raw=base64.b64decode(item['data_b64'],validate=True)
                # New writes may have advanced after capture; only exact bytes
                # contained in this saved version gain a persistence receipt.
                db.execute('UPDATE rkb_dataset_recovery_objects SET covered_version=? '
                    'WHERE storage=? AND key=? AND data=? AND token=? AND covered_version IS NULL',
                    (checkpoint.dataset_version,self.storage_identity,item['key'],raw,item['token']))
                if checkpoint.journal_delta is not None:
                    covered_row=db.execute('SELECT covered_version FROM rkb_dataset_recovery_objects '
                        'WHERE storage=? AND key=?',(self.storage_identity,item['key'])).fetchone()
                    if (covered_row is not None and covered_row[0] is not None
                            and covered_row[0]>checkpoint.journal_base_version):
                        db.execute('INSERT INTO rkb_dataset_recovery_delta_coverage VALUES(?,?,?) '
                            'ON CONFLICT(storage,key) DO UPDATE SET covered_version=excluded.covered_version',
                            (self.storage_identity,item['key'],covered_row[0]))
            for key,data,tag in ((manifest_ref.key,manifest,'manifest'),(m['source_control']['key'],control,'control')):
                self._key(key)
                db.execute('INSERT INTO rkb_dataset_recovery_objects VALUES(?,?,?,?,?) '
                    'ON CONFLICT(storage,key) DO NOTHING',(self.storage_identity,key,data,
                        f'dataset:{checkpoint.dataset_version}:{tag}',checkpoint.dataset_version))
            db.execute('UPDATE rkb_dataset_recovery_store SET latest_json=? WHERE storage=?',
                (json.dumps(checkpoint.wire(),sort_keys=True,separators=(',',':')),self.storage_identity))
        # Reclamation failure must never roll back a verified Saved promotion.
        try:
            with self.queue.connect() as db:
                from .kaggle_launch_config import queued_checkpoints
                vector_base = min([checkpoint.base_sequence] +
                    [frozen.base_sequence for _, frozen in queued_checkpoints(self.queue, db)])
                vector_prefix = self.prefix + 'source-vectors/'
                db.execute('DELETE FROM rkb_dataset_recovery_objects WHERE storage=? '
                    'AND key>=? AND key<? AND covered_version IS NOT NULL',
                    (self.storage_identity, vector_prefix, vector_prefix + f'{vector_base + 1:020d}/'))
                covered,params=self._covered_command_bindings()
                removed=db.execute('DELETE FROM rkb_dataset_recovery_objects WHERE storage=? AND key IN ('
                    'SELECT key FROM rkb_dataset_recovery_objects AS command WHERE storage=? AND ('
                    +covered+') ORDER BY key LIMIT 128)',
                    (self.storage_identity,self.storage_identity)+params).rowcount
        except (sqlite3.Error,OSError) as exc:
            logging.getLogger(__name__).warning('dataset_journal_bindings_retirement_failed category=%s version=%s',
                type(exc).__name__,checkpoint.dataset_version)
        else:
            if removed:
                logging.getLogger(__name__).info('dataset_journal_bindings_retired count=%s version=%s base_sequence=%s',
                    removed,checkpoint.dataset_version,checkpoint.base_sequence)

    def allows_storage_transition(self,previous):
        if previous!=self.origin_storage_identity:return False
        # The old authority is changed only in the explicit recovery acquisition;
        # normal writes remain unavailable until native Dataset restore verifies.
        with self.queue.connect(write=False) as db:
            row=db.execute("SELECT package_json,version FROM rkb_dataset_seed WHERE state='published' AND provider_ref=?",
                (self.publisher.ref,)).fetchone()
        if row is None or row['version']!=self.checkpoint.dataset_version:return False
        package=json.loads(row['package_json'])
        return (package['manifest_sha256']==self.checkpoint.manifest.sha256
            and package['database_generation']==self.checkpoint.database_generation
            and package['base_sequence']==self.checkpoint.base_sequence)

    async def read(self,key,*,max_bytes):
        self._key(key)
        with self.queue.connect(write=False) as db:
            row=db.execute('SELECT data,token FROM rkb_dataset_recovery_objects WHERE storage=? AND key=?',
                (self.storage_identity,key)).fetchone()
        if row is None:return None
        if len(row['data'])>max_bytes:raise JournalLimit('dataset_control_read_budget')
        return StoredObject(bytes(row['data']),row['token'])

    def _put(self,key,data,expected_token,*,immutable=False):
        self._key(key)
        if type(data) is not bytes or len(data)>1024*1024:raise JournalLimit('dataset_pending_object_budget')
        with self.queue.connect() as db:
            row=db.execute('SELECT token FROM rkb_dataset_recovery_objects WHERE storage=? AND key=?',
                (self.storage_identity,key)).fetchone()
            if (row is not None if immutable else (row['token'] if row else None)!=expected_token):return False
            size=db.execute('SELECT coalesce(sum(length(data)),0) FROM rkb_dataset_recovery_objects WHERE storage=? AND covered_version IS NULL',
                (self.storage_identity,)).fetchone()[0]
            if size+len(data)>512*1024**2:raise JournalLimit('dataset_pending_control_spool_budget')
            # Opaque SQLite row version. Never described as a Kaggle receipt.
            token='pending:'+secrets.token_hex(24)
            db.execute('INSERT INTO rkb_dataset_recovery_objects VALUES(?,?,?,?,NULL) '
                'ON CONFLICT(storage,key) DO UPDATE SET data=excluded.data,token=excluded.token,covered_version=NULL',
                (self.storage_identity,key,data,token))
        return True

    async def put_if_absent(self,key,data):
        return self._put(key,data,None,immutable=True)

    async def compare_and_swap(self,key,data,*,expected_token,writer_generation):
        async with self.writer_guard(writer_generation):
            return self._put(key,data,expected_token)

    def pending_outcomes(self):
        with self.queue.connect(write=False) as db:
            return db.execute('SELECT 1 FROM rkb_dataset_recovery_objects WHERE storage=? '
                'AND covered_version IS NULL AND key LIKE ? LIMIT 1',
                (self.storage_identity,self.prefix+'outcomes/%')).fetchone() is not None

    def remote_durable(self,key,data):
        with self.queue.connect(write=False) as db:
            row=db.execute('SELECT data,covered_version FROM rkb_dataset_recovery_objects WHERE storage=? AND key=?',
                (self.storage_identity,key)).fetchone()
        return row is not None and row['covered_version'] is not None and bytes(row['data'])==data


class DatasetSnapshotTransport:
    def __init__(self,store):
        if type(store) is not DatasetRecoveryStore:raise TypeError('versioned Dataset recovery store required')
        self.store=store

    def matches(self,blob):
        pin=self.store.checkpoint.archive
        return (blob.key.rsplit('/',1)[-1],blob.size,blob.sha256)==(pin.name,pin.size,pin.sha256)

    async def verify(self,blob):
        if not self.matches(blob):raise JournalConflict('dataset_snapshot_blob_changed')
        # Native scoped download and PG prepare independently verify archive bytes.
