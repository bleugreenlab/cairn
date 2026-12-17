import { dlopen, FFIType, suffix } from "bun:ffi";
import {
  openSync,
  writeSync,
  closeSync,
  readFileSync,
  unlinkSync,
} from "node:fs";
import { createRequire } from "node:module";
import { join } from "node:path";
import { tmpdir } from "node:os";
import vm from "node:vm";

const libcCandidates = [`libc.${suffix}`, "libSystem.B.dylib", "libc.so.6"];
let libc: ReturnType<typeof dlopen> | null = null;
for (const name of libcCandidates) {
  try {
    libc = dlopen(name, {
      dup: { args: [FFIType.i32], returns: FFIType.i32 },
      dup2: { args: [FFIType.i32, FFIType.i32], returns: FFIType.i32 },
    });
    break;
  } catch {
  }
}
if (!libc) {
  writeSync(2, "cairn-repl: could not load libc for fd-level output framing\n");
  process.exit(1);
}
const { dup, dup2 } = libc.symbols;

// WHY: captured at startup so user code that clobbers globals (JSON, Bun.inspect,
// fs.writeSync) cannot break the protocol or value serialization.
const _stringify = JSON.stringify.bind(JSON);
const _parse = JSON.parse.bind(JSON);
const _inspect = Bun.inspect;
const _writeSync = writeSync;

const PROTOCOL_FD = dup(1);
dup2(openSync("/dev/null", "w"), 1);

// WHY: deadCodeElimination must be false or Bun's transpiler drops pure trailing
// expression statements (`({a:1})`, `null`), losing the send's value.
const transpiler = new Bun.Transpiler({
  loader: "ts",
  deadCodeElimination: false,
});

(globalThis as Record<string, unknown>).require = createRequire(
  join(process.cwd(), "__cairn_repl__.ts"),
);
const dynImport = (spec: string) => import(spec);

const NOTE_WRAP_DECL =
  "This send was auto-wrapped for top-level await, so `const`/`let`/`class`/" +
  "`function` declared here are scoped to the send and do NOT persist across " +
  "sends. Use bare assignment (`x = await f()`) or `return` a value to carry " +
  "state forward.";

function writeResponse(resp: Record<string, unknown>): void {
  _writeSync(PROTOCOL_FD, _stringify(resp) + "\n");
}

let evalCounter = 0;
interface Capture {
  savedOut: number;
  savedErr: number;
  outFd: number;
  errFd: number;
  outPath: string;
  errPath: string;
}

function captureFds(): Capture {
  const id = `${process.pid}-${++evalCounter}`;
  const outPath = join(tmpdir(), `cairn-repl-out-${id}`);
  const errPath = join(tmpdir(), `cairn-repl-err-${id}`);
  const outFd = openSync(outPath, "w+");
  const errFd = openSync(errPath, "w+");
  const savedOut = dup(1);
  const savedErr = dup(2);
  dup2(outFd, 1);
  dup2(errFd, 2);
  return { savedOut, savedErr, outFd, errFd, outPath, errPath };
}

function restoreFds(cap: Capture): { stdout: string; stderr: string } {
  dup2(cap.savedOut, 1);
  dup2(cap.savedErr, 2);
  closeSync(cap.savedOut);
  closeSync(cap.savedErr);
  const stdout = readFileSync(cap.outPath, "utf8");
  const stderr = readFileSync(cap.errPath, "utf8");
  closeSync(cap.outFd);
  closeSync(cap.errFd);
  try {
    unlinkSync(cap.outPath);
  } catch {
  }
  try {
    unlinkSync(cap.errPath);
  } catch {
  }
  return { stdout, stderr };
}

// WHY: a script rejects a top-level `return` at parse time, before any statement
// runs, so retrying it once through the async wrap runs nothing twice.
function isTopLevelReturn(e: unknown): boolean {
  return (
    e instanceof SyntaxError &&
    /Return statements are only valid inside functions|Illegal return statement/.test(
      e.message,
    )
  );
}

async function execute(
  code: string,
  js: string,
  wrapped: boolean,
): Promise<Record<string, unknown>> {
  let body: string;
  if (wrapped) {
    try {
      body = transpiler.transformSync(`(async () => {\n${code}\n})()`);
    } catch (e) {
      return {
        type: "error",
        error: e instanceof Error ? e.message : String(e),
        stdout: "",
        stderr: "",
      };
    }
  } else {
    body = js;
  }

  const cap = captureFds();
  let resp: Record<string, unknown> | null = null;
  let retryAsReturn = false;
  try {
    let value = vm.runInThisContext(body, {
      filename: "<cairn-repl>",
      importModuleDynamically: dynImport,
    } as vm.RunningScriptOptions);
    if (value != null && typeof (value as { then?: unknown }).then === "function") {
      value = await value;
    }
    resp = { type: "success" };
    if (value !== undefined) {
      resp.value = _inspect(value);
    }
  } catch (e) {
    if (!wrapped && isTopLevelReturn(e)) {
      retryAsReturn = true;
    } else {
      resp = {
        type: "error",
        error: e instanceof Error && e.stack ? e.stack : String(e),
      };
    }
  }
  const { stdout, stderr } = restoreFds(cap);

  if (retryAsReturn) {
    return execute(code, js, true);
  }

  resp = resp ?? { type: "error", error: "unknown eval failure" };
  resp.stdout = stdout;
  resp.stderr = stderr;
  if (
    wrapped &&
    resp.type === "success" &&
    /\b(const|let|class|function)\b/.test(code)
  ) {
    resp.note = NOTE_WRAP_DECL;
  }
  return resp;
}

async function run(code: string): Promise<Record<string, unknown>> {
  let js: string;
  try {
    js = transpiler.transformSync(code);
  } catch (e) {
    const msg = e instanceof Error ? e.message : String(e);
    if (/Top-level return/i.test(msg)) {
      return execute(code, "", true);
    }
    return { type: "error", error: msg, stdout: "", stderr: "" };
  }

  // WHY: vm.Script parses lazily in Bun, so new Function() is the eager,
  // execution-free parser that rejects top-level await and static import up front.
  let wrapped = false;
  try {
    new Function(js);
  } catch {
    if (transpiler.scanImports(code).some((i) => i.kind === "import-statement")) {
      return {
        type: "error",
        error:
          'A static `import` statement is not supported in a REPL send. Use ' +
          '`require("pkg")` (resolves the worktree node_modules) or ' +
          '`await import("pkg")` instead.',
        stdout: "",
        stderr: "",
      };
    }
    wrapped = true;
  }

  return execute(code, js, wrapped);
}

process.on("unhandledRejection", (reason) => {
  try {
    const text =
      reason instanceof Error && reason.stack ? reason.stack : String(reason);
    _writeSync(2, `cairn-repl unhandledRejection: ${text}\n`);
  } catch {
  }
});

for await (const line of console) {
  const trimmed = line.trim();
  if (!trimmed) continue;
  let code: unknown;
  try {
    code = _parse(trimmed).code;
  } catch {
    code = undefined;
  }
  if (typeof code !== "string") {
    writeResponse({
      type: "error",
      error:
        "malformed request: expected a JSON object with a `code` field",
      stdout: "",
      stderr: "",
    });
    continue;
  }
  writeResponse(await run(code));
}
