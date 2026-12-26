# cairn-web

`cairn-web` is the shared page-to-Markdown pipeline for plain HTTP reads and already-fetched bodies, including rendered HTML. Keeping the pipeline here lets callers share fetching, content classification and conversion without depending on the orchestrator or desktop host.

## Interfaces and boundaries

- `fetch` returns a `Fetched` response with the final URL, status, content type and bytes. `convert` returns a `Converted` result with its `PageKind`; `body_to_markdown` presents the result as text. `html_to_markdown` handles HTML directly, including the browser's rendered DOM. `Mode::Main` selects main content and `Mode::Full` converts the full page.
- `pdf_text` extracts text from supplied PDF bytes; `fetch_pdf_text` fetches and extracts it. The `github` module takes a typed `github::Address` and reads GitHub's public API through `github::read`.
- `cairn-tls` supplies HTTP client configuration and is the sole workspace dependency. `cairn-core`, `cairn-mcp` and `cairn-resources` declare dependencies on this crate; the fetch handlers in `cairn-mcp` and browser reads in `cairn-resources` call the pipeline. Choosing a fetching provider and obtaining browser DOM are host responsibilities.

## Where to start

Read [the public pipeline](src/lib.rs), [page classification](src/classify.rs), [HTML extraction](src/extract.rs) and [the GitHub reader](src/github/mod.rs). The private repository's `docs/mcp-server.md` describes where the web read invokes this pipeline; `docs/inline-browser-bridge.md` describes the rendered DOM path.

## Testing

From the public mirror repository root:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-web
```

Private-source-only wrapper: `bun run test:rust -p cairn-web`.

Library tests cover content types, HTML modes, page classification and PDF parsing. [GitHub reader tests](src/github/tests.rs) serve checked-in API responses over loopback; they do not need GitHub access or credentials.
