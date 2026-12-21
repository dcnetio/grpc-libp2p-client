import { test, after } from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { getEventListeners } from "node:events";
import ts from "typescript";

// Exercise the real call lifecycle with deterministic transport boundaries.
// Type-only libp2p dependencies disappear during transpilation.
const source = await readFile(new URL("../src/index.ts", import.meta.url), "utf8");
const transpile = text => ts.transpileModule(text, {
  compilerOptions: { target: ts.ScriptTarget.ES2022, module: ts.ModuleKind.ESNext },
}).outputText;
const code = transpile(source).replace(/import \{ (HTTP2Parser|StreamWriter|Http2Frame|HPACK) \} from [^;]+;/g,
  "const { $1 } = globalThis.__unaryTransport;");
const deferred = () => {
  let resolve;
  const promise = new Promise(r => { resolve = r; });
  return { promise, resolve };
};
const tick = () => new Promise(resolve => setImmediate(resolve));
const flush = async (count = 4) => {
  for (let i = 0; i < count; i++) await tick();
};
let harness;
globalThis.__unaryTransport = {
  HPACK: class { decodeHeaderFields(headers) { return headers ?? new Map(); } },
  Http2Frame: {
    createPreface: () => new Uint8Array(),
    createSettingsFrame: () => new Uint8Array(),
    createHeadersFrame: () => new Uint8Array(),
    createDataFrames: () => [new Uint8Array(10)],
  },
  StreamWriter: class {
    constructor(stream) { this.stream = stream; this.h = harness; this.h.writer = this; }
    addEventListener() {}
    async write() { this.h.writes++; }
    async flush() {}
    async end() {}
    abort() {
      if (!this.aborted) { this.aborted = true; this.stream.abort(); }
    }
  },
  HTTP2Parser: class {
    constructor() { this.h = harness; this.h.parser = this; }
    registerOutboundStream() {}
    async processStream() {
      this.onAnyFrame?.();
      if (this.h.success) queueMicrotask(() => this.onData(new Uint8Array([0, 0, 0, 0, 1, 42]), {}));
    }
    waitForPeerSettings() {
      this.h.handshake.resolve();
      return this.h.holdHandshake ? this.h.held.promise : Promise.resolve();
    }
    waitForSettingsAck() { return this.h.holdHandshake ? this.h.held.promise : Promise.resolve(); }
    getSendWindows() { return { conn: 100, stream: 100 }; }
    waitForSendWindow() {
      this.h.flow.resolve();
      return this.h.holdFlow ? this.h.held.promise : Promise.resolve();
    }
    consumeSendWindow() { this.h.sent.resolve(); }
  },
};
const temp = await mkdtemp(join(tmpdir(), "grpc-unary-test-"));
const modulePath = join(temp, "client.mjs");
const abortSource = await readFile(new URL("../src/abort.ts", import.meta.url), "utf8");
await writeFile(join(temp, "abort.mjs"), transpile(abortSource));
await writeFile(modulePath, code.replace("./abort.js", "./abort.mjs"));
const { Libp2pGrpcClient, GrpcError } = await import(pathToFileURL(modulePath).href);
after(async () => {
  delete globalThis.__unaryTransport;
  await rm(temp, { recursive: true, force: true });
});

let nodeId = 0;
function setup() {
  const h = {
    dials: 0, opens: 0, writes: 0, aborts: 0, closes: 0,
    dialSignals: [],
    trackedConnections: [],
    held: deferred(), dialing: deferred(), opening: deferred(), handshake: deferred(), flow: deferred(), sent: deferred(),
  };
  h.stream = { abort() { h.aborts++; }, async close() { h.closes++; } };
  h.connection = {
    status: "open", addEventListener() {},
    async close() { h.closes++; },
    abort() { h.aborts++; },
    async newStream(_protocol, options) {
      h.opens++;
      h.opening.resolve();
      h.streamSignal = options.signal;
      return h.holdOpen ? h.held.promise : h.stream;
    },
  };
  h.node = { peerId: `test-${++nodeId}`, getConnections() { return h.trackedConnections; }, async dial(_addr, options) {
    h.dials++; h.dialSignals.push(options?.signal); h.dialing.resolve();
    return h.holdDial ? h.held.promise : h.connection;
  } };
  h.client = new Libp2pGrpcClient(h.node, { toString: () => "/ip4/127.0.0.1/tcp/1234" }, "token");
  harness = h;
  return h;
}
const call = (h, signal, timeout = 1000) => h.client.unaryCall("/test/Login", new Uint8Array([1]), timeout, signal);

test("pre-cancelled calls never dial", async () => {
  const h = setup();
  const c = new AbortController(); c.abort(new Error("cancelled before dial"));
  await assert.rejects(call(h, c.signal), /cancelled before dial/);
  assert.equal(h.dials, 0);
  assert.equal(getEventListeners(c.signal, "abort").length, 0);
});

test("cancellation while dialing returns promptly and preserves the shared connection for another waiter", async () => {
  const h = setup(); h.holdDial = true;
  const c = new AbortController();
  const pending = call(h, c.signal);
  await h.dialing.promise;
  const other = h.client.acquireConnection(false);
  c.abort(new Error("cancelled during dial"));
  await assert.rejects(pending, /cancelled during dial/);
  h.held.resolve(h.connection);
  assert.equal(await other, h.connection);
  await flush(20);
  assert.equal(h.opens, 0);
  h.success = true;
  assert.deepEqual(await call(h), new Uint8Array([42]));
  assert.equal(h.dials, 1);
});

test("cancelling one shared dial waiter does not abort another waiter", async () => {
  const h = setup(); h.holdDial = true;
  const first = new AbortController();
  const second = new AbortController();
  const firstPending = h.client.acquireConnection(false, first.signal);
  const secondPending = h.client.acquireConnection(false, second.signal);
  await h.dialing.promise;
  first.abort(new Error("first waiter cancelled"));
  await assert.rejects(firstPending, /first waiter cancelled/);
  assert.equal(h.dialSignals[0].aborted, false);
  h.held.resolve(h.connection);
  assert.equal(await secondPending, h.connection);
  assert.equal(h.dials, 1);
  assert.equal(h.closes, 0);
});

test("last shared dial waiter aborts the dial and closes a late connection", async () => {
  const h = setup(); h.holdDial = true;
  const c = new AbortController();
  const pending = h.client.acquireConnection(false, c.signal);
  await h.dialing.promise;
  c.abort(new Error("last waiter cancelled"));
  await assert.rejects(pending, /last waiter cancelled/);
  assert.equal(h.dialSignals[0].aborted, true);
  h.held.resolve(h.connection);
  await flush(20);
  assert.equal(h.closes, 1);

  // The aborted dial was removed from the pool, so the next request must dial again.
  const next = await h.client.acquireConnection(false);
  assert.equal(next, h.connection);
  assert.equal(h.dials, 2);
});

test("forceNew cancellation closes a connection returned after abort", async () => {
  const h = setup(); h.holdDial = true;
  const c = new AbortController();
  const pending = h.client.acquireConnection(true, c.signal);
  await h.dialing.promise;
  c.abort(new Error("forceNew cancelled"));
  await assert.rejects(pending, /forceNew cancelled/);
  assert.equal(h.dialSignals[0].aborted, true);
  h.held.resolve(h.connection);
  await flush();
  assert.equal(h.closes, 1);
});

test("late dial results already tracked by libp2p are not closed", async () => {
  const h = setup(); h.holdDial = true;
  h.trackedConnections.push(h.connection);
  const c = new AbortController();
  const pending = h.client.acquireConnection(false, c.signal);
  await h.dialing.promise;
  c.abort(new Error("tracked late result cancelled"));
  await assert.rejects(pending, /tracked late result cancelled/);
  h.held.resolve(h.connection);
  await flush();
  assert.equal(h.closes, 0);
});

test("a replacement dial is isolated from a late result of the cancelled dial", async () => {
  const firstDial = deferred();
  const secondDial = deferred();
  const firstConnection = {
    status: "open", addEventListener() {}, abort() {},
    async close() { this.closed = (this.closed ?? 0) + 1; },
  };
  const secondConnection = {
    status: "open", addEventListener() {}, abort() {},
    async close() { this.closed = (this.closed ?? 0) + 1; },
  };
  let dials = 0;
  const node = {
    peerId: `replacement-${++nodeId}`,
    getConnections() { return []; },
    dial() { return dials++ === 0 ? firstDial.promise : secondDial.promise; },
  };
  const client = new Libp2pGrpcClient(node, { toString: () => "/ip4/127.0.0.1/tcp/1234" }, "token");
  const c = new AbortController();
  const cancelled = client.acquireConnection(false, c.signal);
  await flush();
  c.abort(new Error("replace cancelled"));
  await assert.rejects(cancelled, /replace cancelled/);

  const replacement = client.acquireConnection(false);
  await flush();
  assert.equal(dials, 2);
  firstDial.resolve(firstConnection);
  secondDial.resolve(secondConnection);
  assert.equal(await replacement, secondConnection);
  await flush();
  assert.equal(firstConnection.closed, 1);
  assert.equal(secondConnection.closed ?? 0, 0);
});

test("cancelled stream-slot waiters release their listener without consuming a slot", async () => {
  const h = setup();
  const state = h.client.getConnectionState(h.connection);
  state.activeStreams = 1; state.maxConcurrentStreams = 1;
  const c = new AbortController();
  const pending = call(h, c.signal);
  await tick();
  assert.equal(state.waiters.length, 1);
  c.abort();
  await assert.rejects(pending, /abort/i);
  assert.equal(state.waiters.length, 0);
  assert.equal(state.activeStreams, 1);
  assert.equal(getEventListeners(c.signal, "abort").length, 0);
});

test("streams that finish opening after cancellation are aborted", async () => {
  const h = setup(); h.holdOpen = true;
  const c = new AbortController();
  const pending = call(h, c.signal);
  await h.opening.promise;
  c.abort(new Error("cancelled while opening"));
  await assert.rejects(pending, /cancelled while opening/);
  assert.equal(h.client.getConnectionState(h.connection).activeStreams, 0);
  h.held.resolve(h.stream);
  await tick();
  assert.equal(h.aborts, 1);
  assert.equal(h.streamSignal.aborted, true);
  assert.equal(h.streamSignal.reason, c.signal.reason);
});

for (const stage of ["handshake", "flow", "response"]) {
  test(`cancellation during ${stage} cleans up and prevents later writes`, async () => {
    const h = setup();
    h.holdHandshake = stage === "handshake";
    h.holdFlow = stage === "flow";
    const c = new AbortController();
    const pending = call(h, c.signal);
    await (stage === "response" ? h.sent.promise : h[stage].promise);
    await tick();
    c.abort(new Error(`cancelled during ${stage}`));
    await assert.rejects(pending, new RegExp(`cancelled during ${stage}`));
    const writes = h.writes;
    h.held.resolve();
    await tick();
    assert.equal(h.writes, writes);
    assert.equal(h.aborts, 1);
    assert.equal(h.closes, 1);
    assert.equal(h.client.getConnectionState(h.connection).activeStreams, 0);
    assert.equal(getEventListeners(c.signal, "abort").length, 0);
  });
}

test("successful calls remove cancellation listeners and remain compatible without a signal", async () => {
  const h = setup(); h.success = true;
  const c = new AbortController();
  assert.deepEqual(await call(h, c.signal), new Uint8Array([42]));
  assert.equal(getEventListeners(c.signal, "abort").length, 0);
  const aborts = h.aborts;
  c.abort();
  assert.equal(h.aborts, aborts);
  assert.deepEqual(await call(h), new Uint8Array([42]));
});

test("response timeouts clean up the stream and cancellation listener", async () => {
  const h = setup();
  const c = new AbortController();
  await assert.rejects(call(h, c.signal, 20), /response timeout/);
  assert.equal(h.closes, 1);
  assert.equal(h.client.getConnectionState(h.connection).activeStreams, 0);
  assert.equal(getEventListeners(c.signal, "abort").length, 0);
});


test("strict unary waits for trailers and preserves a non-OK status after DATA", async () => {
  const h = setup();
  let finished = false;
  const pending = h.client.unaryCall("/test/Login", new Uint8Array([1]), 1000, undefined, { waitForTrailers: true });
  pending.then(() => { finished = true; }, () => { finished = true; });
  await h.sent.promise;
  h.parser.onData(new Uint8Array([0, 0, 0, 0, 1, 42]), {});
  await tick();
  assert.equal(finished, false, "a message alone is not a successful auth response");
  h.parser.onHeaders(new Map([["grpc-status", "9"], ["grpc-message", "needs%20funding"], ["grpc-status-details-bin", "CgY="]]));
  h.parser.onEnd();
  await assert.rejects(pending, error => {
    assert.ok(error instanceof GrpcError);
    assert.equal(error.code, 9);
    assert.equal(error.message, "needs funding");
    assert.equal(error.metadata["grpc-status-details-bin"], "CgY=");
    return true;
  });
});

test("strict unary accepts a complete message with OK trailers", async () => {
  const h = setup();
  const pending = h.client.unaryCall("/test/Login", new Uint8Array([1]), 1000, undefined, { waitForTrailers: true });
  await h.sent.promise;
  h.parser.onData(new Uint8Array([0, 0, 0, 0, 1, 42]), {});
  h.parser.onHeaders(new Map([["grpc-status", "0"]]));
  h.parser.onEnd();
  assert.deepEqual(await pending, new Uint8Array([42]));
});

test("strict unary rejects a response without final status", async () => {
  const h = setup();
  const pending = h.client.unaryCall("/test/Login", new Uint8Array([1]), 1000, undefined, { waitForTrailers: true });
  await h.sent.promise;
  h.parser.onData(new Uint8Array([0, 0, 0, 0, 1, 42]), {});
  h.parser.onEnd();
  await assert.rejects(pending, error => error.code === 2);
});

test("strict unary enforces the response size before buffering the body", async () => {
  const h = setup();
  const pending = h.client.unaryCall("/test/Login", new Uint8Array([1]), 1000, undefined, { waitForTrailers: true, maxResponseBytes: 16 });
  await h.sent.promise;
  h.parser.onData(new Uint8Array([0, 0, 0, 1, 0]), {});
  await assert.rejects(pending, error => error.code === 8);
});

test("four-argument calls preserve a trailers-only error and decode UTF-8", async () => {
  const h = setup();
  const pending = call(h);
  await h.sent.promise;
  h.parser.onHeaders(new Map([["grpc-status", "16"], ["grpc-message", encodeURIComponent("凭证已过期")]]));
  h.parser.onEnd();
  await assert.rejects(pending, error =>
    error instanceof Error && error instanceof GrpcError &&
    error.code === 16 && error.message === "凭证已过期");
});

test("strict unary accepts a split header and body exactly at the size limit", async () => {
  const h = setup();
  const pending = h.client.unaryCall("/test/Login", new Uint8Array(), 1000, undefined,
    { waitForTrailers: true, maxResponseBytes: 3 });
  await h.sent.promise;
  for (const part of [[0], [0, 0], [0, 3, 1], [2], [3]]) {
    h.parser.onData(Uint8Array.from(part), {});
  }
  h.parser.onHeaders(new Map([["grpc-status", "0"]]));
  h.parser.onEnd();
  assert.deepEqual(await pending, new Uint8Array([1, 2, 3]));
});

test("maxResponseBytes also applies without waiting for trailers", async () => {
  const h = setup();
  const pending = h.client.unaryCall("/test/Login", new Uint8Array(), 1000, undefined,
    { maxResponseBytes: 10 });
  await h.sent.promise;
  h.parser.onData(new Uint8Array([0, 255]), {});
  h.parser.onData(new Uint8Array([255, 255, 255]), {});
  await assert.rejects(pending, error => error instanceof GrpcError && error.code === 8);
  assert.equal(h.client.getConnectionState(h.connection).activeStreams, 0);
});

test("strict unary accepts a framed empty protobuf message", async () => {
  const h = setup();
  const pending = h.client.unaryCall("/test/Login", new Uint8Array(), 1000, undefined,
    { waitForTrailers: true, maxResponseBytes: 0 });
  await h.sent.promise;
  h.parser.onData(new Uint8Array(5), {});
  h.parser.onHeaders(new Map([["grpc-status", "0"]]));
  h.parser.onEnd();
  assert.deepEqual(await pending, new Uint8Array());
});

for (const [name, parts, code] of [
  ["missing message", [], 2],
  ["truncated body", [[0, 0, 0, 0, 2, 1]], 2],
  ["extra message", [[0, 0, 0, 0, 0], [0, 0, 0, 0, 0]], 2],
  ["unsupported compression", [[1, 0, 0, 0, 0]], 12],
]) {
  test(`strict unary rejects ${name} even with OK status`, async () => {
    const h = setup();
    const pending = h.client.unaryCall("/test/Login", new Uint8Array(), 1000, undefined,
      { waitForTrailers: true });
    await h.sent.promise;
    for (const part of parts) h.parser.onData(Uint8Array.from(part), {});
    h.parser.onHeaders(new Map([["grpc-status", "0"]]));
    h.parser.onEnd();
    await assert.rejects(pending, error => error instanceof GrpcError && error.code === code);
  });
}
