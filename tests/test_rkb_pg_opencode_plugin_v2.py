from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def test_stage_c_tool_uses_one_persistent_v2_worker_and_direct_local_search():
    plugin = ROOT / ".opencode/plugins/rkb-search/index.ts"
    legacy_tool = ROOT / ".opencode/tools/rkb_search.ts"
    source = plugin.read_text(encoding="utf-8")

    assert 'import { Plugin } from "@opencode/plugin"' in source
    assert "Plugin.define({" in source
    assert "ctx.location.directory" in source
    assert "ctx.tool.transform(" in source
    assert 'name: "rkb_search"' in source
    assert 'name: "rkb-pg-search"' not in source
    assert "context.sessionID" not in source
    assert "context.messageID" not in source
    assert "context.id" not in source
    assert "context.signal" in source
    execute_body = source.split("async execute(input, context)", 1)[1]
    request_body = execute_body.split("const request = JSON.stringify({", 1)[1].split("});", 1)[0]
    assert "query: args.query" in request_body
    assert "source_ids: args.source_ids ?? null" in request_body
    assert "invocation_id: invocationId" in request_body
    assert "opencode_session_id" not in request_body
    assert "opencode_message_id" not in request_body
    assert "opencode_tool_call_id" not in request_body
    assert 'if (!invocationId) {' in source
    assert 'failPending(new Error("RKB local CLI returned an uncorrelated response"));' in source

    # PG and snapshot are the only RKB-specific runtime inputs passed to Python.
    assert '"RKB_PG_SOCKET_DIR"' in source
    assert '"RKB_PG_PORT"' in source
    assert '"RKB_PG_SNAPSHOT_INFO"' in source
    assert "RKB_PG_LAB_KERNEL_VERSION" not in source
    assert "postgres_started.json" not in source
    assert "operation_journal" not in source
    assert "env: process.env" not in source
    assert "OPENCODE_API_KEY" not in source

    # Spawn is in plugin setup, not per tool invocation: BGE and PG stay resident.
    assert source.count('spawn("python3"') == 1
    execute_body = source.split("async execute(input, context)", 1)[1]
    assert "spawn(" not in execute_body
    assert 'name: "rkb_search"' in execute_body or 'name: "rkb_search"' in source

    assert not legacy_tool.exists()


def test_stage_c_plugin_cleanup_rejects_pending_and_closes_worker():
    plugin = ROOT / ".opencode/plugins/rkb-search/index.ts"
    source = plugin.read_text(encoding="utf-8")

    assert source.count("return async () => {") == 1
    cleanup = source.split("return async () => {", 1)[1].split("\n    };", 1)[0]
    assert "if (closed) return;" in cleanup
    assert "closed = true;" in cleanup
    assert 'new Error("RKB local search plugin unloaded")' in cleanup
    assert "readyReject(error);" in cleanup
    assert "failPending(error);" in cleanup
    assert "child.stdin.end();" in cleanup
    assert 'child.once("close", () => resolveClose())' in cleanup
    assert 'child.kill("SIGTERM")' in cleanup
    assert cleanup.index("failPending(error);") < cleanup.index("child.stdin.end();")
    assert cleanup.index("child.stdin.end();") < cleanup.index('child.once("close"') < cleanup.index('child.kill("SIGTERM")')
