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
  named: string;
  samples: Sample[];
  unresolved: string[];
  queries: { query: string; keys: string; result: { Ok: string } | { Err: string } }[];
  threadUris: { project: string; home: string; result: { Ok: string } | { Err: string } }[];
}
const fixture: Fixture = JSON.parse(readFileSync(join(dir, "samples.json"), "utf8"));

describe("cairn-uri-wasm parity with the native grammar", () => {
  test("the fixture covers each kind and all execution output address shapes", () => {
    const output = fixture.samples.filter((sample) => sample.kind === "execution-output");
    const sections = fixture.samples.filter((sample) => sample.kind === "settings-section");
    const childScratch = fixture.samples.find(
      (sample) => sample.uri === "cairn://p/cairn/design-review/child-x/scratch/logs/%252e%252e/run%20%231.txt",
    );
    expect(childScratch?.kind).toBe("thread-scratch");
    const childToolRoutes = [
      "cairn://p/cairn/design-review/child-x/tools",
      "cairn://p/cairn/design-review/child-x/tools/probe",
    ];
    const childTools = fixture.samples.filter((sample) => childToolRoutes.includes(sample.uri));
    const other = fixture.samples.filter(
      (sample) => !output.includes(sample) && !sections.includes(sample) && !childTools.includes(sample) && sample !== childScratch,
    );
    expect(childTools.map((sample) => sample.kind)).toEqual(["thread-tools", "thread-tool"]);
    expect(sections.map((sample) => sample.uri)).toContain("cairn://settings/storage");
    expect(output).toHaveLength(13);
    expect(new Set(other.map((sample) => sample.kind)).size).toBe(other.length);
    expect(new Set(fixture.samples.map((sample) => sample.uri)).size).toBe(fixture.samples.length);
    expect(other.length).toBeGreaterThan(200);
  });

  test.each(fixture.samples.map((sample) => [sample.uri, sample] as const))("%s", (uri, sample) => {
    expect(grammar.parse(uri)).toBe(sample.parse);
    expect(grammar.label(uri)).toBe(sample.label);
    expect(grammar.label(uri, fixture.named)).toBe(sample.namedLabel);
    expect(grammar.surface(uri)).toBe(sample.surface);
    expect(grammar.canonical(uri)).toBe(sample.canonical);
    expect(grammar.home(uri) ?? null).toBe(sample.home);
  });

  test("an encoded schema segment resolves to the literal schema address", () => {
    const schema = fixture.samples.find((sample) => sample.kind === "thread-db-schema")!;
    const encoded = schema.uri.replace(/\/schema$/, "/%73chema");
    expect(encoded).not.toBe(schema.uri);
    expect(grammar.parse(encoded)).toBe(schema.parse);
    expect(grammar.canonical(encoded)).toBe(schema.canonical);
    expect(grammar.parse(`${encoded}/1`)).toBeUndefined();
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

test("thread addresses build as the native grammar builds them, including refusals", () => {
  expect(fixture.threadUris.length).toBeGreaterThan(0);
  for (const { project, home, result } of fixture.threadUris) {
    if ("Ok" in result) expect(grammar.threadUri(project, home)).toBe(result.Ok);
    else expect(() => grammar.threadUri(project, home)).toThrow();
  }
});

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
