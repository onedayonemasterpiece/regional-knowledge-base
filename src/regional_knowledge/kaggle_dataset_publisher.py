"""Controller metadata operations for direct native PG → Kaggle Dataset upload.

Uses the same official SDK blob/create/version calls as my-data-hub's brokered
checkpoint adapter. Archive bytes and provider credentials never cross WSS.
The caller persists the operation and opaque blob grant in its private queue
before returning a ticket, and persists publication intent before finalize().
No mutation is retried here; reconcile() is the read-only recovery path.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from contextlib import contextmanager
import hashlib
from io import BytesIO
import json
import logging
import re
import os
from pathlib import Path
import shlex
import time

from .native_snapshot_transfer import origin, MAX_SNAPSHOT_BYTES


_LOG=logging.getLogger(__name__)


class DatasetPublicationError(RuntimeError):
    pass


def authenticated_service_api():
    """Use the dedicated RKB pair, never another application's account."""
    credentials = {}
    for line in Path('/home/dev/.env').read_text().splitlines():
        if line.startswith(('KAGGLE_RKB_USERNAME=', 'KAGGLE_RKB_KEY=')):
            key, value = line.split('=', 1)
            parsed = shlex.split(value)
            credentials[key.replace('KAGGLE_RKB_', 'KAGGLE_', 1)] = parsed[0] if parsed else ''
    if not all(credentials.get(key) for key in ('KAGGLE_USERNAME', 'KAGGLE_KEY')):
        raise ValueError('rkb_kaggle_credentials_missing')
    os.environ.update(credentials)
    from kaggle.api.kaggle_api_extended import KaggleApi
    api = KaggleApi()
    api.authenticate()
    return api


def _field(value, name, default=None):
    return value.get(name, default) if isinstance(value, dict) else getattr(value, name, default)


@dataclass(frozen=True)
class DatasetUpload:
    name: str
    size: int
    sha256: str
    token: str = field(repr=False)
    url: str = field(repr=False)

    def __post_init__(self):
        if (not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._-]{0,199}', self.name)
                or type(self.size) is not int or not 1 <= self.size <= MAX_SNAPSHOT_BYTES
                or not re.fullmatch(r'[0-9a-f]{64}', self.sha256)
                or not self.token or len(self.token) > 8192):
            raise DatasetPublicationError('dataset_blob_identity_invalid')
        # Grants come from the authenticated Kaggle SDK, never a caller URL.
        if origin(self.url) not in {'https://storage.googleapis.com','https://www.googleapis.com'}:
            raise DatasetPublicationError('dataset_blob_origin_invalid')

    @property
    def description(self):
        return 'rkb.sha256:' + self.sha256


class KaggleDatasetPublisher:
    @staticmethod
    def _access_status(status):
        if status in (401,403):
            logging.getLogger(__name__).error('dataset_provider_access_denied http_status=%s exit_status=77',status)
            raise SystemExit(77)

    @contextmanager
    def _provider_boundary(self):
        try:yield
        except Exception as exc:
            self._access_status(getattr(exc,'status_code',None) or getattr(getattr(exc,'response',None),'status_code',None))
            raise

    def __init__(self, api, *, provider_ref, owner, title='RKB PostgreSQL checkpoints'):
        if (not re.fullmatch(r'[A-Za-z0-9_-]+/[A-Za-z0-9_-]+', provider_ref)
                or provider_ref.split('/')[0] != owner):
            raise ValueError('owned Kaggle Dataset required')
        self.api, self.ref, self.title = api, provider_ref, title
        self.owner, self.slug = provider_ref.split('/')

    def reserve(self, *, name, size, sha256, now):
        from kagglesdk.blobs.types.blob_api_service import ApiBlobType, ApiStartBlobUploadRequest
        # Validate metadata before the provider effect.
        DatasetUpload(name, size, sha256, 'validation', 'https://storage.googleapis.com/validation')
        request = ApiStartBlobUploadRequest()
        request.type = ApiBlobType.DATASET
        request.name, request.content_length = name, size
        request.content_type = 'application/octet-stream'
        request.last_modified_epoch_seconds = int(now)
        try:
            with self._provider_boundary(), self.api.build_kaggle_client() as client:
                response = client.blobs.blob_api_client.start_blob_upload(request)
            return DatasetUpload(name, size, sha256, _field(response, 'token'), _field(response, 'create_url'))
        except Exception:
            # Provider exceptions may contain signed URLs or opaque tokens.
            raise DatasetPublicationError('dataset_blob_reservation_unknown') from None

    @staticmethod
    def _description(files, operation):
        if (type(operation) is not str or not 1 <= len(operation.encode()) <= 256
                or not files or len(files) > 16
                or any(type(f) is not DatasetUpload for f in files)
                or len({f.name for f in files}) != len(files)):
            raise DatasetPublicationError('dataset_publication_identity_invalid')
        return json.dumps(dict(codec='rkb.pg-dataset.v1', operation_sha256=hashlib.sha256(operation.encode()).hexdigest(),
            files=sorted([dict(name=f.name, size=f.size, sha256=f.sha256) for f in files], key=lambda f:f['name'])),
            sort_keys=True, separators=(',', ':'))

    def observe(self):
        """Owned/private current metadata, or None only for an explicit 404."""
        from kagglesdk.datasets.types.dataset_api_service import ApiGetDatasetRequest
        request = ApiGetDatasetRequest()
        request.owner_slug, request.dataset_slug = self.owner, self.slug
        try:
            with self._provider_boundary(), self.api.build_kaggle_client() as client:
                value = client.datasets.dataset_api_client.get_dataset(request)
        except Exception as exc:
            status = getattr(exc, 'status_code', None) or getattr(getattr(exc, 'response', None), 'status_code', None)
            if status == 404:
                return None
            raise DatasetPublicationError('dataset_metadata_unavailable') from None
        version = _field(value, 'current_version_number')
        if (_field(value, 'is_private') is not True or type(version) is not int or version < 1):
            raise DatasetPublicationError('dataset_private_version_unproven')
        return version

    def published_version(self, *, operation):
        """Find this exact intent; absence never authorizes its resubmission."""
        from kagglesdk.datasets.types.dataset_api_service import ApiGetDatasetRequest
        request = ApiGetDatasetRequest()
        request.owner_slug, request.dataset_slug = self.owner, self.slug
        try:
            with self._provider_boundary(), self.api.build_kaggle_client() as client:
                value = client.datasets.dataset_api_client.get_dataset(request)
        except Exception as error:
            status = getattr(error, 'status_code', None) or getattr(getattr(error, 'response', None), 'status_code', None)
            if status == 404:
                return None
            raise DatasetPublicationError('dataset_publication_history_unavailable') from None
        if _field(value, 'is_private') is not True:
            raise DatasetPublicationError('dataset_private_version_unproven')
        matches = [v for v in _field(value, 'versions', []) or []
                   if _field(v, 'version_notes') == operation]
        if len(matches) > 1:
            raise DatasetPublicationError('dataset_publication_history_conflict')
        if not matches or str(_field(matches[0], 'status')).lower() != 'ready':
            return None
        version = _field(matches[0], 'version_number')
        if type(version) is not int or version < 1:
            raise DatasetPublicationError('dataset_publication_history_unavailable')
        return version

    def version_created_at(self, version):
        """Provider timestamp of the exact verified Saved version, not latest."""
        from datetime import datetime, timezone
        from kagglesdk.datasets.types.dataset_api_service import ApiGetDatasetRequest
        if type(version) is not int or version < 1:
            raise ValueError('exact_saved_dataset_version_required')
        request = ApiGetDatasetRequest()
        request.owner_slug, request.dataset_slug = self.owner, self.slug
        try:
            with self._provider_boundary(), self.api.build_kaggle_client() as client:
                value = client.datasets.dataset_api_client.get_dataset(request)
            matches = [v for v in _field(value, 'versions', []) or []
                       if _field(v, 'version_number') == version]
            if len(matches) != 1:
                raise ValueError
            created = _field(matches[0], 'creation_date')
            if not isinstance(created, datetime):
                raise ValueError
            # The installed native SDK returns naive UTC datetimes.
            return created.replace(tzinfo=timezone.utc).timestamp() if created.tzinfo is None else created.timestamp()
        except Exception:
            raise DatasetPublicationError('dataset_saved_version_time_unavailable') from None

    def read_control(self, file, *, version):
        """Read only the fixed checkpoint metadata; never a PG archive."""
        from kagglesdk.datasets.types.dataset_api_service import ApiDownloadDatasetRequest
        if (file.name not in {'base-manifest.json','source-control.json',
                'journal-control.json'} or type(version) is not int or version<1):
            raise DatasetPublicationError('dataset_control_read_scope')
        request=ApiDownloadDatasetRequest()
        request.owner_slug,request.dataset_slug=self.owner,self.slug
        request.file_name,request.dataset_version_number,request.raw=file.name,version,True
        response=None
        try:
            with self._provider_boundary(), self.api.build_kaggle_client() as client:
                response=client.datasets.dataset_api_client.download_dataset(request)
                self._access_status(response.status_code)
                if response.status_code!=200:
                    raise DatasetPublicationError('dataset_control_read_unavailable')
                data=BytesIO()
                for chunk in response.iter_content(chunk_size=65536):
                    data.write(chunk)
                    if data.tell()>file.size:
                        raise DatasetPublicationError('dataset_control_read_bytes_changed')
            raw=data.getvalue()
            if len(raw)!=file.size or hashlib.sha256(raw).hexdigest()!=file.sha256:
                raise DatasetPublicationError('dataset_control_read_bytes_changed')
            return raw
        except DatasetPublicationError:
            raise
        except Exception:
            raise DatasetPublicationError('dataset_control_read_unavailable') from None
        finally:
            if response is not None:response.close()

    def snapshot_download_link(self,file,*,version):
        """Resolve a native-only download capability; consume no archive body."""
        from kagglesdk.datasets.types.dataset_api_service import ApiDownloadDatasetRequest
        if (not file.name.startswith('pg-') or not file.name.endswith('.blob')
                or type(version) is not int or version<1):
            raise DatasetPublicationError('dataset_archive_read_scope')
        request=ApiDownloadDatasetRequest()
        request.owner_slug,request.dataset_slug=self.owner,self.slug
        request.file_name,request.dataset_version_number,request.raw=file.name,version,True
        response=None
        try:
            with self._provider_boundary(), self.api.build_kaggle_client() as client:
                # Official SDK uses stream=True for HttpRedirect/FileDownload.
                response=client.datasets.dataset_api_client.download_dataset(request)
                self._access_status(response.status_code)
                if (response.status_code!=200 or int(response.headers.get('Content-Length','-1'))!=file.size
                        or origin(response.url)!='https://storage.googleapis.com'
                        or not response.headers.get('ETag')):
                    raise DatasetPublicationError('dataset_archive_link_unverified')
                return response.url,response.headers['ETag']
        except DatasetPublicationError:raise
        except Exception:raise DatasetPublicationError('dataset_archive_link_unavailable') from None
        finally:
            if response is not None:response.close()

    def reconcile(self, *, files, operation, expected_version):
        started=time.monotonic()
        operation_hash=hashlib.sha256(operation.encode()).hexdigest()[:16]
        description = self._description(files, operation)
        current = self.observe()
        if current is None:
            _LOG.info('dataset_publication_reconcile provider_ref=%s operation_hash=%s expected_version=%s '
                'result=not_published stage=observe elapsed_ms=%.3f',
                self.ref,operation_hash,expected_version,(time.monotonic()-started)*1000)
            return False
        historical = current != expected_version
        if historical:
            if self.published_version(operation=operation) != expected_version:
                _LOG.info('dataset_publication_reconcile provider_ref=%s operation_hash=%s expected_version=%s '
                    'current_version=%s result=not_in_ready_history elapsed_ms=%.3f',
                    self.ref,operation_hash,expected_version,current,(time.monotonic()-started)*1000)
                return False
            ready_status='history_ready'
        else:
            from kagglesdk.datasets.types.dataset_api_service import ApiGetDatasetMetadataRequest
            request = ApiGetDatasetMetadataRequest()
            request.owner_slug, request.dataset_slug = self.owner, self.slug
            with self._provider_boundary(), self.api.build_kaggle_client() as client:
                response = client.datasets.dataset_api_client.get_dataset_metadata(request)
            if _field(_field(response, 'info'), 'description') != description:
                _LOG.info('dataset_publication_reconcile provider_ref=%s operation_hash=%s expected_version=%s '
                    'result=description_mismatch elapsed_ms=%.3f',
                    self.ref,operation_hash,expected_version,(time.monotonic()-started)*1000)
                return False
            with self._provider_boundary():
                ready_status=self.api.dataset_status(self.ref)
            if ready_status != 'ready':
                _LOG.info('dataset_publication_reconcile provider_ref=%s operation_hash=%s expected_version=%s '
                    'provider_status=%s result=not_ready elapsed_ms=%.3f',
                    self.ref,operation_hash,expected_version,ready_status,(time.monotonic()-started)*1000)
                return False
        observed, cursor, seen = [], None, set()
        pages=0
        for _ in range(10):
            pages+=1
            with self._provider_boundary():
                response = self.api.dataset_list_files(f'{self.ref}/{expected_version}', page_token=cursor, page_size=100)
            if _field(response, 'error_message'):
                raise DatasetPublicationError('dataset_file_metadata_unavailable')
            for item in _field(response, 'files', []) or []:
                observed.append((_field(item, 'name'), _field(item, 'total_bytes'),
                    _field(item, 'description') if historical else None))
            cursor = _field(response, 'next_page_token')
            if not cursor:
                break
            if cursor in seen:
                raise DatasetPublicationError('dataset_file_cursor_repeated')
            seen.add(cursor)
        else:
            raise DatasetPublicationError('dataset_file_listing_unbounded')
        files_match=sorted(observed) == sorted((f.name, f.size, f.description if historical else None) for f in files)
        version_current=historical or self.observe() == expected_version
        result=files_match and version_current
        _LOG.info('dataset_publication_reconcile provider_ref=%s operation_hash=%s expected_version=%s '
            'current_version=%s provider_status=%s pages=%s observed_files=%s expected_files=%s '
            'file_metadata_match=%s version_current=%s result=%s elapsed_ms=%.3f',
            self.ref,operation_hash,expected_version,current,ready_status,pages,len(observed),len(files),
            files_match,version_current,result,(time.monotonic()-started)*1000)
        return result

    def finalize(self, *, files, operation, previous_version, delete_old_versions=False):
        started=time.monotonic()
        operation_hash=hashlib.sha256(operation.encode()).hexdigest()[:16]
        from kagglesdk.datasets.types.dataset_api_service import (
            ApiCreateDatasetRequest, ApiCreateDatasetVersionRequest,
            ApiCreateDatasetVersionRequestBody, ApiDatasetNewFile)
        if type(delete_old_versions) is not bool or delete_old_versions and not operation.startswith('dataset-prune:'):
            raise DatasetPublicationError('dataset_prune_requires_verified_package_operation')
        description = self._description(files, operation)
        if delete_old_versions and previous_version is None:
            raise DatasetPublicationError('dataset_prune_existing_version_required')
        if previous_version is not None and (type(previous_version) is not int or previous_version < 1):
            raise DatasetPublicationError('dataset_previous_version_invalid')
        expected = 1 if previous_version is None else previous_version + 1
        total_bytes=sum(f.size for f in files)
        _LOG.info('dataset_publication_start provider_ref=%s operation_hash=%s previous_version=%s '
            'expected_version=%s file_count=%s total_bytes=%s delete_old_versions=%s',
            self.ref,operation_hash,previous_version,expected,len(files),total_bytes,delete_old_versions)
        if self.reconcile(files=files, operation=operation, expected_version=expected):
            _LOG.info('dataset_publication_complete provider_ref=%s operation_hash=%s version=%s '
                'source=existing_verified_version elapsed_ms=%.3f',
                self.ref,operation_hash,expected,(time.monotonic()-started)*1000)
            return expected
        if self.observe() != previous_version:
            known = self.published_version(operation=operation)
            if known is not None and self.reconcile(files=files, operation=operation, expected_version=known):
                _LOG.info('dataset_publication_complete provider_ref=%s operation_hash=%s version=%s '
                    'source=ready_history elapsed_ms=%.3f',
                    self.ref,operation_hash,known,(time.monotonic()-started)*1000)
                return known
            _LOG.warning('dataset_publication_blocked provider_ref=%s operation_hash=%s stage=predecessor '
                'expected_previous=%s elapsed_ms=%.3f',
                self.ref,operation_hash,previous_version,(time.monotonic()-started)*1000)
            raise DatasetPublicationError('dataset_publication_predecessor_changed')
        uploaded = []
        for file in files:
            item = ApiDatasetNewFile()
            item.token, item.description = file.token, file.description
            uploaded.append(item)
        _LOG.info('dataset_publication_submit provider_ref=%s operation_hash=%s version=%s '
            'file_count=%s total_bytes=%s delete_old_versions=%s',
            self.ref,operation_hash,expected,len(files),total_bytes,delete_old_versions)
        try:
            with self._provider_boundary(), self.api.build_kaggle_client() as client:
                if previous_version is None:
                    request = ApiCreateDatasetRequest()
                    request.owner_slug, request.slug = self.owner, self.slug
                    request.title, request.license_name = self.title, 'CC0-1.0'
                    request.is_private, request.description, request.files = True, description, uploaded
                    client.datasets.dataset_api_client.create_dataset(request)
                else:
                    body = ApiCreateDatasetVersionRequestBody()
                    body.version_notes, body.description, body.files = operation, description, uploaded
                    body.delete_old_versions = delete_old_versions
                    request = ApiCreateDatasetVersionRequest()
                    request.owner_slug, request.dataset_slug, request.body = self.owner, self.slug, body
                    client.datasets.dataset_api_client.create_dataset_version(request)
            _LOG.info('dataset_publication_request_ack provider_ref=%s operation_hash=%s version=%s elapsed_ms=%.3f',
                self.ref,operation_hash,expected,(time.monotonic()-started)*1000)
        except Exception as error:
            # Read back even after a lost provider response; never resubmit here.
            _LOG.warning('dataset_publication_response state=unknown provider_ref=%s operation_hash=%s '
                'expected_version=%s error_type=%s elapsed_ms=%.3f',
                self.ref,operation_hash,expected,type(error).__name__,(time.monotonic()-started)*1000)
        if self.reconcile(files=files, operation=operation, expected_version=expected):
            _LOG.info('dataset_publication_complete provider_ref=%s operation_hash=%s version=%s '
                'source=provider_ready_exact_files elapsed_ms=%.3f',
                self.ref,operation_hash,expected,(time.monotonic()-started)*1000)
            return expected
        known = self.published_version(operation=operation)
        if known is not None and self.reconcile(files=files, operation=operation, expected_version=known):
            _LOG.info('dataset_publication_complete provider_ref=%s operation_hash=%s version=%s '
                'source=ready_history elapsed_ms=%.3f',
                self.ref,operation_hash,known,(time.monotonic()-started)*1000)
            return known
        _LOG.warning('dataset_publication_pending provider_ref=%s operation_hash=%s expected_version=%s elapsed_ms=%.3f',
            self.ref,operation_hash,expected,(time.monotonic()-started)*1000)
        raise DatasetPublicationError('dataset_publication_pending_readback')
