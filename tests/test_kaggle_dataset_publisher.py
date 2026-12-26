from contextlib import contextmanager
from types import SimpleNamespace as NS

import pytest

from regional_knowledge.kaggle_dataset_publisher import (
    DatasetPublicationError, DatasetUpload, KaggleDatasetPublisher)


class FakeApi:
    def __init__(self):
        self.version = None
        self.description = ''
        self.private = True
        self.status = 'ready'
        self.files = []
        self.mutations = []
        self.lost_ack = False
        self.datasets = NS(dataset_api_client=self)
        self.blobs = NS(blob_api_client=self)

    @contextmanager
    def build_kaggle_client(self):
        yield self

    def get_dataset(self, request):
        if self.version is None:
            exc = RuntimeError('not found')
            exc.status_code = 404
            raise exc
        return NS(current_version_number=self.version, is_private=self.private, versions=getattr(self,"versions",[]))

    def get_dataset_metadata(self, request):
        return NS(info=NS(description=self.description))

    def dataset_status(self, ref):
        return self.status

    def dataset_list_files(self, ref, **kwargs):
        assert ref.endswith('/' + str(self.version))
        return NS(files=self.files, next_page_token=None)

    def start_blob_upload(self, request):
        self.mutations.append('reserve')
        return NS(token='private-token', create_url='https://storage.googleapis.com/blob?secret=private')

    def create_dataset(self, request):
        assert request.is_private is True
        self.version = 1
        self.description = request.description
        self.mutations.append('create')
        if self.lost_ack:
            raise TimeoutError('lost acknowledgment')

    def create_dataset_version(self, request):
        self.delete_old_versions = request.body.delete_old_versions
        self.version += 1
        self.description = request.body.description
        self.mutations.append('version')


def setup():
    api = FakeApi()
    publisher = KaggleDatasetPublisher(api, provider_ref='owner/rkb-pg', owner='owner')
    upload = publisher.reserve(name='base.tar', size=123, sha256='a' * 64, now=100)
    api.files = [NS(name='base.tar', total_bytes=123)]
    return api, publisher, (upload,)


def test_direct_grant_then_lost_create_ack_reconciles_without_duplicate(caplog):
    caplog.set_level('INFO')
    api, p, files = setup()
    api.lost_ack = True
    assert p.finalize(files=files, operation='checkpoint-7', previous_version=None) == 1
    assert p.finalize(files=files, operation='checkpoint-7', previous_version=None) == 1
    assert api.mutations == ['reserve', 'create']
    assert 'private-token' not in repr(files[0]) and 'secret=' not in repr(files[0])
    assert 'dataset_publication_start' in caplog.text
    assert 'dataset_publication_submit' in caplog.text
    assert 'dataset_publication_response state=unknown' in caplog.text
    assert 'dataset_publication_complete' in caplog.text
    assert 'secret=private' not in caplog.text


def test_new_version_preserves_verified_history_and_requires_exact_package():
    api, p, files = setup()
    p.finalize(files=files, operation='checkpoint-7', previous_version=None)
    assert p.finalize(files=files, operation='checkpoint-8', previous_version=1) == 2
    assert api.delete_old_versions is False
    api.files[0].total_bytes = 122
    assert not p.reconcile(files=files, operation='checkpoint-8', expected_version=2)
    with pytest.raises(DatasetPublicationError, match='predecessor_changed'):
        p.finalize(files=files, operation='checkpoint-8', previous_version=1)
    assert api.mutations == ['reserve', 'create', 'version']


def test_provider_ready_alone_and_wrong_operation_do_not_prove_publication():
    api, p, files = setup()
    p.finalize(files=files, operation='checkpoint-7', previous_version=None)
    assert not p.reconcile(files=files, operation='another-command', expected_version=1)
    api.status = 'processing'
    assert not p.reconcile(files=files, operation='checkpoint-7', expected_version=1)
    api.private = False
    with pytest.raises(DatasetPublicationError, match='private_version_unproven'):
        p.reconcile(files=files, operation='checkpoint-7', expected_version=1)


def test_no_effect_for_foreign_owner_or_invalid_blob():
    api = FakeApi()
    with pytest.raises(ValueError):
        KaggleDatasetPublisher(api, provider_ref='foreign/rkb-pg', owner='owner')
    p = KaggleDatasetPublisher(api, provider_ref='owner/rkb-pg', owner='owner')
    with pytest.raises(DatasetPublicationError):
        p.reserve(name='../base.tar', size=1, sha256='a' * 64, now=100)
    assert not api.mutations
    with pytest.raises(DatasetPublicationError):
        DatasetUpload('base.tar', 1, 'a' * 64, 'token', 'https://attacker.example/upload')


def test_real_kaggle_json_upload_origin_is_supported():
    value=DatasetUpload('pg.blob',56_422_400,'a'*64,'opaque-token',
        'https://www.googleapis.com/upload/storage/v1/b/owned/o?upload_id=opaque')
    assert value.size==56_422_400


def test_403_never_becomes_permission_to_create_from_empty_inventory():
    api, p, files = setup()
    def denied(request):
        exc = RuntimeError('denied')
        exc.status_code = 403
        raise exc
    api.get_dataset = denied
    api.dataset_list_with_response = lambda **kwargs: NS(datasets=[], next_page_token=None)
    with pytest.raises(SystemExit) as stopped:
        p.observe()
    assert stopped.value.code==77
    api.dataset_list_with_response = lambda **kwargs: NS(datasets=[NS(ref=p.ref)], next_page_token=None)
    with pytest.raises(SystemExit) as stopped:
        p.observe()
    assert stopped.value.code==77
    assert api.mutations == ['reserve']


def test_saved_time_uses_exact_verified_version_and_native_naive_utc():
    from datetime import datetime, timezone
    api, publisher, _ = setup()
    api.version = 3
    api.private = False  # Clock metadata does not duplicate visibility policy.
    api.versions = [NS(version_number=3, creation_date=datetime(2026, 10, 24, 12)),
                    NS(version_number=2, creation_date=datetime(2026, 10, 24, 11))]
    assert publisher.version_created_at(2) == datetime(2026, 10, 24, 11, tzinfo=timezone.utc).timestamp()
    assert not api.mutations[1:]
    with pytest.raises(DatasetPublicationError, match='dataset_saved_version_time_unavailable'):
        publisher.version_created_at(1)


def test_read_control_above_64_mib_streams_and_checks_exact_sha():
    from regional_knowledge.kaggle_dataset_base import DatasetFile
    from regional_knowledge.kaggle_pg_snapshot_native import sha

    body = b'j' * (64 * 1024**2 + 19)
    observed = []

    class Response:
        status_code = 200

        def iter_content(self, chunk_size):
            assert chunk_size == 65536
            for offset in range(0, len(body), chunk_size):
                yield body[offset:offset + chunk_size]

        def close(self):
            observed.append('closed')

    class Api:
        @contextmanager
        def build_kaggle_client(self):
            class Reader:
                def download_dataset(self, request):
                    assert request.dataset_version_number == 7
                    assert request.file_name == 'journal-control.json'
                    return Response()
            yield NS(datasets=NS(dataset_api_client=Reader()))

    publisher = KaggleDatasetPublisher(Api(), provider_ref='owner/rkb-pg', owner='owner')
    file = DatasetFile('journal-control.json', len(body), sha(body))
    assert publisher.read_control(file, version=7) == body
    assert observed == ['closed']
    with pytest.raises(DatasetPublicationError, match='dataset_control_read_bytes_changed'):
        publisher.read_control(DatasetFile(file.name, file.size, sha(b'wrong')), version=7)


def test_destructive_pruning_is_explicit_and_only_for_verified_package_operations():
    api,p,files=setup()
    p.finalize(files=files,operation='checkpoint-1',previous_version=None)
    with pytest.raises(DatasetPublicationError,match='verified_package_operation'):
        p.finalize(files=files,operation='checkpoint-2',previous_version=1,delete_old_versions=True)
    assert api.mutations==['reserve','create']
    assert p.finalize(files=files,operation='dataset-prune:verified-1',previous_version=1,
                      delete_old_versions=True)==2
    assert api.delete_old_versions is True


@pytest.mark.parametrize('status',[401,403])
@pytest.mark.parametrize('endpoint',['metadata','status','files'])
def test_provider_access_denial_exits_without_publication_or_empty_inventory(status,endpoint,caplog):
    api,p,files=setup()
    def denied(*args,**kwargs):
        error=RuntimeError('private provider message must not be logged')
        error.response=NS(status_code=status)
        raise error
    if endpoint=='metadata':api.get_dataset=denied
    else:
        api.version=1;api.description=p._description(files,'checkpoint-1')
        if endpoint=='status':api.dataset_status=denied
        else:api.dataset_list_files=denied
    with pytest.raises(SystemExit) as stopped:
        if endpoint=='metadata':p.observe()
        else:p.reconcile(files=files,operation='checkpoint-1',expected_version=1)
    assert stopped.value.code==77 and api.mutations==['reserve']
    assert 'private provider message' not in caplog.text


def test_snapshot_metadata_above_eight_gib_keeps_direct_transfer_scope():
    import hashlib
    from regional_knowledge.native_snapshot_transfer import SnapshotTicket,NativeSnapshotTransfer,SnapshotTransferError
    from regional_knowledge.kaggle_dataset_base import DatasetFile,DatasetBaseUnavailable
    size=20*1024**3
    upload=DatasetUpload('pg-archive.blob',size,'a'*64,'private-token','https://storage.googleapis.com/blob')
    DatasetFile(upload.name,size,upload.sha256)
    ticket=SnapshotTicket('PUT',hashlib.sha256(b'save').hexdigest(),'pg/archive',size,'a'*64,9999999999.,
        upload.url,(('Content-Length',str(size)),('Content-Type','application/octet-stream')),upload_kind='kaggle-dataset')
    transfer=NativeSnapshotTransfer(allowed_origins=frozenset({'https://storage.googleapis.com'}),max_bytes=200_000_000_000)
    assert transfer._check(ticket,'PUT','save')>0
    with pytest.raises(SnapshotTransferError):transfer._check(ticket,'PUT','other-operation')
    with pytest.raises(DatasetPublicationError):DatasetUpload(upload.name,200_000_000_001,'a'*64,'token',upload.url)
    with pytest.raises(DatasetBaseUnavailable):DatasetFile(upload.name,200_000_000_001,'a'*64)
