# cairn-gui-client

`cairn-gui-client` is the client library for a runner's remote graphical
interface. It keeps the connection, enrolled device state and local bundle
cache separate from the CLI that opens and presents the interface.

## Interfaces and boundaries

Start with the exports in [`src/lib.rs`](src/lib.rs), then follow:

- [`src/client.rs`](src/client.rs) for `GuiClient` and `GuiSocket`, the
  request and event-stream interfaces.
- [`src/dial.rs`](src/dial.rs) for `GuiDialer`, the connection seam, and
  `RunnerIdentity`, its peer identity input.
- [`src/state.rs`](src/state.rs) for `DeviceStore` and `DeviceState`, and
  [`src/bundle.rs`](src/bundle.rs) for `BundleCache` and its `BundleSource`
  input.

[`cairn-common`](../cairn-common/Cargo.toml) is the only workspace dependency
(with the `pinned-tls` feature). [`cairn-cmd`](../cairn-cmd/Cargo.toml)
consumes the library for enrollment and opening the GUI. The runner listener
is server-side code in `cairn-transport`, not part of this client library.
See `docs/cairn-orch.md` in the private repository for the enrolled remote GUI.

## Testing

[`tests/runner.rs`](tests/runner.rs) starts a loopback fixture to exercise
enrollment, device-state changes and bundle refresh without a deployed
runner. The ignored hardware-key test in
[`src/key/tpm.rs`](src/key/tpm.rs) requires Linux and a usable `/dev/tpmrm0`.

From the repository root in the public mirror:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-gui-client
```

From the private source repository only:

```sh
bun run test:rust -p cairn-gui-client
```
