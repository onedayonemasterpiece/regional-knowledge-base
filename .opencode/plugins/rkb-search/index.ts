import { Plugin } from "@opencode/plugin";
import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { resolve, sep } from "node:path";

const MAX_STDOUT_LINE = 240 * 1024;
const MAX_STDERR = 8 * 1024;

type SearchInput = {
  query: string;
  source_ids?: string[];
};

type Pending = {
  resolve: (value: string) => void;
  reject: (error: Error) => void;
  cleanup: () => void;
};

export default Plugin.define({
  id: "rkb-search",
  async setup(ctx) {
    const root = resolve(ctx.location.directory);
    const script = resolve(root, "scripts/production/rkb_pg_search_cli.py");
    if (!script.startsWith(root + sep)) {
      throw new Error("RKB local CLI path escaped the OpenCode project");
    }

    // One worker per OpenCode run keeps its read-only PG connection and BGE
    // encoder resident across tool calls. No network listener exists.
    const childEnv: Record<string, string> = {};
    for (const key of [
      "PATH", "HOME", "TMPDIR", "LANG", "LC_ALL", "PYTHONPATH",
      "PYTHONHOME", "LD_LIBRARY_PATH", "HF_HOME",
      "HUGGINGFACE_HUB_CACHE", "TRANSFORMERS_CACHE",
      "RKB_PG_SOCKET_DIR", "RKB_PG_PORT", "RKB_PG_SNAPSHOT_INFO",
    ]) {
      const value = process.env[key];
      if (value !== undefined) childEnv[key] = value;
    }

    const child = spawn("python3", [script], {
      cwd: root,
      env: childEnv,
      stdio: ["pipe", "pipe", "pipe"],
    });

    let stdoutBuffer = "";
    let stderrTail = "";
    let closed = false;
    let readyResolve!: (snapshot: unknown) => void;
    let readyReject!: (error: Error) => void;
    const ready = new Promise<unknown>((resolveReady, rejectReady) => {
      readyResolve = resolveReady;
      readyReject = rejectReady;
    });
    const pending = new Map<string, Pending>();

    const failPending = (error: Error) => {
      for (const item of pending.values()) {
        item.cleanup();
        item.reject(error);
      }
      pending.clear();
    };

    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");

    child.stdout.on("data", (chunk: string) => {
      stdoutBuffer += chunk;
      if (Buffer.byteLength(stdoutBuffer, "utf8") > MAX_STDOUT_LINE && !stdoutBuffer.includes("\n")) {
        const error = new Error("RKB local CLI output exceeded its bound");
        child.kill("SIGKILL");
        readyReject(error);
        failPending(error);
        return;
      }
      while (true) {
        const boundary = stdoutBuffer.indexOf("\n");
        if (boundary < 0) break;
        const line = stdoutBuffer.slice(0, boundary);
        stdoutBuffer = stdoutBuffer.slice(boundary + 1);
        if (!line) continue;
        if (Buffer.byteLength(line, "utf8") > MAX_STDOUT_LINE) {
          const error = new Error("RKB local CLI output line exceeded its bound");
          child.kill("SIGKILL");
          readyReject(error);
          failPending(error);
          return;
        }
        try {
          const value = JSON.parse(line) as {
            type?: string;
            snapshot?: unknown;
            invocation_id?: string | null;
          };
          if (value.type === "ready") {
            readyResolve(value.snapshot);
            continue;
          }
          const invocationId = value.invocation_id;
          if (!invocationId) {
            failPending(new Error("RKB local CLI returned an uncorrelated response"));
            continue;
          }
          const item = pending.get(invocationId);
          if (!item) continue;
          pending.delete(invocationId);
          item.cleanup();
          item.resolve(JSON.stringify(value));
        } catch (error) {
          const failure = error instanceof Error ? error : new Error("RKB local CLI returned invalid JSON");
          readyReject(failure);
          failPending(failure);
        }
      }
    });

    child.stderr.on("data", (chunk: string) => {
      stderrTail = (stderrTail + chunk).slice(-MAX_STDERR);
    });
    child.on("error", (error) => {
      closed = true;
      readyReject(error);
      failPending(error);
    });
    child.on("close", (code) => {
      closed = true;
      const error = new Error("RKB local CLI exited (" + code + "): " + stderrTail.slice(-1000));
      readyReject(error);
      failPending(error);
    });
    process.once("exit", () => {
      if (!closed) child.kill("SIGKILL");
    });

    await ready;

    await ctx.tool.transform((editor) => {
      editor.add({
        name: "rkb_search",
        description:
          "Search the current read-only Regional Knowledge Base PostgreSQL/pgvector snapshot. Returns actual passage IDs, source IDs, locators and cited excerpts. The snapshot may lag recent imports; no result means only that no passage was found in this snapshot.",
        input: {
          type: "object",
          properties: {
            query: {
              type: "string",
              minLength: 1,
              maxLength: 1000,
              description: "Factual search query for the regional knowledge base.",
            },
            source_ids: {
              type: "array",
              items: { type: "string", format: "uuid" },
              minItems: 1,
              maxItems: 32,
              description: "Optional exact source UUID scope.",
            },
          },
          required: ["query"],
          additionalProperties: false,
        },
        async execute(input, context) {
          const args = input as SearchInput;
          if (closed) throw new Error("RKB local CLI is not running");
          const invocationId = randomUUID();
          const request = JSON.stringify({
            query: args.query,
            source_ids: args.source_ids ?? null,
            opencode_session_id: context.sessionID,
            opencode_message_id: context.messageID,
            opencode_tool_call_id: context.id,
            invocation_id: invocationId,
          });

          return await new Promise<{ content: string }>((resolvePromise, rejectPromise) => {
            const abort = () => {
              pending.delete(invocationId);
              rejectPromise(new Error("RKB local search was cancelled"));
            };
            const cleanup = () => context.signal.removeEventListener("abort", abort);
            pending.set(invocationId, {
              resolve: (content) => resolvePromise({ content }),
              reject: rejectPromise,
              cleanup,
            });
            context.signal.addEventListener("abort", abort, { once: true });
            if (context.signal.aborted) {
              abort();
              return;
            }
            child.stdin.write(request + "\n", (error) => {
              if (!error) return;
              const item = pending.get(invocationId);
              if (!item) return;
              pending.delete(invocationId);
              item.cleanup();
              item.reject(error);
            });
          });
        },
      });
    });

    return async () => {
      if (closed) return;
      closed = true;
      const error = new Error("RKB local search plugin unloaded");
      readyReject(error);
      failPending(error);
      child.stdin.end();
      if (child.exitCode === null && child.signalCode === null) {
        await new Promise<void>((resolveClose) => {
          child.once("close", () => resolveClose());
          child.kill("SIGTERM");
        });
      }
    };
  },
});
