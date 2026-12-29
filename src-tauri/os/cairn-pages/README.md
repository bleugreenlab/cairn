# cairn-pages

Thread pages and the database browser. The crate stores and validates pages, gates and logs the reads, writes and service calls a page makes, counts badges, and renders pages headlessly. Row writes from a page or the database browser are built only in `row_writes.rs`.

It depends on the engine and reaches the callback host through the engine's `CallbackPort`. Transport, resources, and MCP use it directly.
