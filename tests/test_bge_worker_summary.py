"""Actual worker-main summaries; no model, provider or native database."""
import asyncio
import json
from pathlib import Path

import pytest

from test_bge_shared_worker import Peer
from test_bge_wss_worker import CONFIG, module


def configured_worker(monkeypatch, tmp_path):
    worker = module('bge_kaggle_worker')
    summary = tmp_path / 'bge-run-summary.json'
    monkeypatch.setattr(worker, 'RUN_CONFIG', dict(CONFIG, transport='wss'))
    monkeypatch.setattr(worker, 'Path', lambda path:
                        summary if str(path) == '/kaggle/working/bge-run-summary.json' else Path(path))
    return worker, summary


@pytest.mark.parametrize('kind', ['connection', 'stopped', 'cancelled', 'long_class'])
def test_main_reports_raised_or_cancelled_and_reraises_same_exception(monkeypatch, tmp_path, kind):
    worker, path = configured_worker(monkeypatch, tmp_path)
    transport = module('bge_wss_transport')
    classes = dict(connection=ConnectionError, stopped=transport.BgeChannelStopped,
                   cancelled=asyncio.CancelledError,
                   long_class=type('X' * 100, (RuntimeError,), {}))
    private = 'PRIVATE https://private.invalid/?token=SECRET private payload'
    error = classes[kind](private)

    def failing_transport(*args, **kwargs):
        raise error

    monkeypatch.setattr(worker, 'run_wss_worker', failing_transport, raising=False)
    with pytest.raises(type(error)) as caught:
        worker.main()
    assert caught.value is error
    raw = path.read_text()
    summary = json.loads(raw)
    assert summary['transport_outcome'] == ('cancelled' if kind == 'cancelled' else 'raised')
    assert summary['error_type'] == ('BaseException' if kind == 'long_class' else type(error).__name__)
    assert len(summary['error_type']) <= 80
    assert summary['cooperative_worker_exit'] is True  # Legacy finally-reached flag.
    assert summary['provider_termination_verified'] is False
    assert summary['run_id'] == CONFIG['run_id'] and summary['transport'] == 'wss'
    assert summary['worker_wall_seconds'] >= 0
    assert not any(value in raw for value in (private, 'PRIVATE', 'SECRET', CONFIG['token'], CONFIG['channel']))


def test_main_reports_returned_after_actual_exact_idle_stop_and_runtime_close(monkeypatch, tmp_path):
    worker, path = configured_worker(monkeypatch, tmp_path)
    transport = module('bge_wss_transport')
    closed = []

    def run_transport(config, load_encoder, diagnostics, **kwargs):
        async def scenario():
            peer = Peer()
            async def close():
                closed.append(True)
            control = transport.BgeWssTransport(config, lambda: lambda _: [1.] + [0.] * 1023,
                lambda: {}, connector=peer.connect, close_runtime=close,
                heartbeat_seconds=.01, maximum_seconds=3)
            running = asyncio.create_task(control.run())
            try:
                await peer.wait('ATTACH')
                await peer.put(dict(type='STOP', run_id=config['run_id'],
                    launch_nonce=config['launch_nonce'], runtime_incarnation=control.incarnation))
                await asyncio.wait_for(running, 2)
                assert control.stop.is_set() and peer.sessions == 1
            finally:
                if not running.done():
                    running.cancel()
                    await asyncio.gather(running, return_exceptions=True)
        asyncio.run(scenario())

    monkeypatch.setattr(worker, 'run_wss_worker', run_transport, raising=False)
    assert worker.main() is None
    summary = json.loads(path.read_text())
    assert closed == [True]
    assert summary['transport_outcome'] == 'returned'
    assert 'error_type' not in summary
    assert summary['cooperative_worker_exit'] is True
    assert summary['provider_termination_verified'] is False


def test_main_preserves_oserror_errno_and_source_site_without_error_payload(monkeypatch, tmp_path):
    worker, path = configured_worker(monkeypatch, tmp_path)
    error = OSError(28, 'PRIVATE token=SECRET')
    def failing_transport(*args, **kwargs):
        raise error
    monkeypatch.setattr(worker, 'run_wss_worker', failing_transport, raising=False)
    with pytest.raises(OSError) as caught:
        worker.main()
    assert caught.value is error
    raw = path.read_text()
    summary = json.loads(raw)
    assert summary['error_errno'] == 28
    assert summary['error_file'] == Path(__file__).name
    assert summary['error_line'] == failing_transport.__code__.co_firstlineno + 1
    assert 'PRIVATE' not in raw and 'SECRET' not in raw


def test_main_retains_suppressed_primary_pg_error_below_cleanup_failure(monkeypatch, tmp_path):
    worker, path = configured_worker(monkeypatch, tmp_path)
    class PgFailure(RuntimeError):
        sqlstate = '25006'
    primary = PgFailure('PRIVATE SQL token=SECRET')
    def failing_transport(*args, **kwargs):
        try:
            try:
                raise primary
            except PgFailure:
                raise ConnectionError('PRIVATE connection') from None
        finally:
            raise OSError(30, 'PRIVATE path token=SECRET')
    monkeypatch.setattr(worker, 'run_wss_worker', failing_transport, raising=False)
    with pytest.raises(OSError):
        worker.main()
    raw = path.read_text()
    summary = json.loads(raw)
    assert summary['error_errno'] == 30
    assert [item['error_type'] for item in summary['error_chain']] == ['ConnectionError', 'PgFailure']
    assert summary['error_chain'][-1]['sqlstate'] == '25006'
    assert summary['error_chain'][-1]['error_file'] == Path(__file__).name
    assert not any(secret in raw for secret in ('PRIVATE', 'SECRET', CONFIG['token'], CONFIG['channel']))


def test_main_retains_bounded_caller_sites_of_pool_failure_without_private_paths(monkeypatch, tmp_path):
    worker, path = configured_worker(monkeypatch, tmp_path)
    namespace = {}
    exec(compile("def acquire():\n    raise RuntimeError('PRIVATE SQL token=SECRET')\n",
                 '/private/SECRET/pool_async.py', 'exec'), namespace)
    def writer_command():
        namespace['acquire']()
    def failing_transport(*args, **kwargs):
        try:
            writer_command()
        except RuntimeError:
            raise OSError(30, 'PRIVATE cleanup') from None
    monkeypatch.setattr(worker, 'run_wss_worker', failing_transport, raising=False)
    with pytest.raises(OSError):
        worker.main()
    raw = path.read_text()
    sites = json.loads(raw)['error_chain'][0]['error_stack']
    assert 1 <= len(sites) <= 4
    assert sites[-1]['error_file'] == 'pool_async.py'
    assert sites[-2]['error_file'] == Path(__file__).name
    assert all(set(site) == {'error_file', 'error_line'} and site['error_line'] > 0 for site in sites)
    assert not any(secret in raw for secret in ('/private/', 'PRIVATE', 'SECRET', CONFIG['token'], CONFIG['channel']))
