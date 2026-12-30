import { describe, expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";

const dir = join(import.meta.dir, "..", "..", "..", "packages", "ui", "src", "uri-wasm");
const grammar = await import(join(dir, "cairn_uri.js"));
grammar.initSync({ module: readFileSync(join(dir, "cairn_uri_bg.wasm")) });

interface Sample {
  uri: string;
  kind: string;
  parse: string;
  label: string;
  namedLabel: string;
  surface: string;
  canonical: string;
  home: string | null;
}
interface Fixture {
  kinds: string[];
  named: string;
  samples: Sample[];
  unresolved: string[];
  queries: { query: string; keys: string; result: { Ok: string } | { Err: string } }[];
  builds: { operation: string; args: string; uri: string | null }[];
  queryBuilds: { base: string; params: string; keys: string; uri: string | null }[];
}
const fixture: Fixture = JSON.parse(readFileSync(join(dir, "samples.json"), "utf8"));

describe("cairn-uri-wasm parity with the native grammar", () => {
  test("the fixture covers every Rust resource kind with unique sample addresses", () => {
    expect(new Set(fixture.samples.map((sample) => sample.kind))).toEqual(new Set(fixture.kinds));
    expect(new Set(fixture.samples.map((sample) => sample.uri)).size).toBe(fixture.samples.length);
  });

  test.each(fixture.samples.map((sample) => [sample.uri, sample] as const))("%s", (uri, sample) => {
    expect(grammar.parse(uri)).toBe(sample.parse);
    expect(grammar.label(uri)).toBe(sample.label);
    expect(grammar.label(uri, fixture.named)).toBe(sample.namedLabel);
    expect(grammar.surface(uri)).toBe(sample.surface);
    expect(grammar.canonical(uri)).toBe(sample.canonical);
    expect(grammar.home(uri) ?? null).toBe(sample.home);
  });

  test.each([
    "cairn://recipes",
    "cairn://recipes/build",
    "cairn://p/cairn/recipes",
    "cairn://p/cairn/recipes/build",
  ])("a retired recipe address %s opens nothing", (uri) => {
    expect(grammar.parse(uri)).toBeUndefined();
    expect(grammar.surface(uri)).toBeUndefined();
  });

  test("an encoded schema segment resolves to the literal schema address", () => {
    const schema = fixture.samples.find((sample) => sample.kind === "thread-db-schema")!;
    const encoded = schema.uri.replace(/\/schema$/, "/%73chema");
    expect(encoded).not.toBe(schema.uri);
    expect(grammar.parse(encoded)).toBe(schema.parse);
    expect(grammar.canonical(encoded)).toBe(schema.canonical);
    expect(grammar.parse(`${encoded}/1`)).toBeUndefined();
  });

  test("a thread address marked with /t/ reads as its flat form", () => {
    const flat = "cairn://p/cairn/design-review";
    const threads = fixture.samples.filter((sample) => sample.uri.startsWith(flat));
    expect(threads.length).toBeGreaterThan(20);
    for (const sample of threads) {
      const marked = sample.uri.replace(flat, "cairn://p/cairn/t/design-review");
      expect(grammar.parse(marked), marked).toBe(sample.parse);
      expect(grammar.surface(marked), marked).toBe(sample.surface);
      expect(grammar.canonical(marked), marked).toBe(sample.canonical);
      expect(grammar.home(marked) ?? null, marked).toBe(sample.home);
    }
  });

  test("addresses that name nothing resolve to nothing", () => {
    for (const uri of fixture.unresolved) {
      expect(grammar.parse(uri), uri).toBeUndefined();
      expect(grammar.label(uri), uri).toBeUndefined();
      expect(grammar.surface(uri), uri).toBeUndefined();
      expect(grammar.canonical(uri), uri).toBeUndefined();
      expect(grammar.home(uri), uri).toBeUndefined();
    }
  });

  test("a malformed label context throws", () => {
    expect(() => grammar.label("cairn://p/CAIRN/42", "not json")).toThrow();
    expect(() => grammar.label("cairn://p/CAIRN/42", '{"node_label":"x"}')).toThrow();
  });
});


test("query parsing agrees with the native grammar, including failures", () => {
  for (const { query, keys, result } of fixture.queries) {
    if ("Ok" in result) expect(grammar.parseQuery(query, keys)).toBe(result.Ok);
    else expect(() => grammar.parseQuery(query, keys)).toThrow();
  }
});

test.each(fixture.builds.map((sample) => [sample.operation, sample.args, sample.uri] as const))(
  "build %s %s",
  (operation, args, expected) => {
    const uri = grammar.buildUri(operation, args) ?? null;
    expect(uri).toBe(expected);
    if (uri !== null) expect(grammar.canonical(uri)).toBe(uri);
  },
);

test.each(fixture.queryBuilds.map((sample) => [sample.base, sample] as const))(
  "build query for %s",
  (_base, { base, params, keys, uri }) => {
    expect(grammar.withQuery(base, params, keys) ?? null).toBe(uri);
  },
);

test("the generated read keys split symbol and preserve escaped grep text", () => {
  const keys = readFileSync(join(dir, "..", "generated", "query-keys.json"), "utf8");
  expect(JSON.parse(grammar.parseQuery("grep=&symbol=Foo::bar&branch=agent/x", keys))).toEqual([
    { key: "grep", value: "" },
    { key: "symbol", value: "Foo::bar" },
    { key: "branch", value: "agent/x" },
  ]);
  expect(JSON.parse(grammar.parseQuery("grep=%26symbol=Foo::bar", keys))).toEqual([
    { key: "grep", value: "&symbol=Foo::bar" },
  ]);
});

test("legacy route drafts recover their project without becoming addresses", () => {
  const draft = "cairn://p/CAIRN/0";
  expect(grammar.legacyIssueDraftProject(draft)).toBe("cairn");
  expect(grammar.parse(draft)).toBeUndefined();
  expect(grammar.buildUri("issue", '["CAIRN",0]')).toBeUndefined();
  expect(grammar.legacyIssueDraftProject("cairn://p/CAIRN/42/0")).toBeUndefined();
});
