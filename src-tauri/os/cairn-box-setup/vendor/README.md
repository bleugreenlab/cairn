# Box setup inputs

## CPace

Source: [1Password/cpace](https://github.com/1Password/cpace/tree/7e2e42c7d359969f4356292c2bd2cf3ff6eeeecc)
commit `7e2e42c7d359969f4356292c2bd2cf3ff6eeeecc`, tree
`a6244188bc47ec59eb711dbfdbccd1e795cd4d8a`. License: MIT OR Apache-2.0;
both upstream license texts accompany the source in `src-tauri/vendor/cpace`. The README,
licenses and five Rust files match the upstream Git blobs. The Cargo
manifest adds only a clippy allowance for one style lint, so the source
stays unmodified. The
upstream standalone lockfile is replaced by Cairn's workspace lockfile;
the upstream audit PDF remains linked below. The dependency is a local
path, not the unrelated same-name crate on crates.io.

The [December 2022 Cure53 audit](https://github.com/1Password/cpace/blob/7e2e42c7d359969f4356292c2bd2cf3ff6eeeecc/assets/2022-Cure53-Audit.pdf)
covered the pre-release implementation, roughly 750 lines according to
the audit scope. Its one informational finding concerned compilation
on the Rust toolchain available at the time. The sole public upstream
commit contains 962 lines of Rust including tests and builds on Cairn's
pinned toolchain. The audit snapshot is not in that public Git
history, so there is no verified line-by-line audit diff. Audit review
must treat the release source and resolved transitive dependency
versions as a distinct input rather than assuming the old report covers
them.

This is the upstream draft-06 Ristretto255/SHA-512 implementation with
its explicit HMAC confirmation API, not a revision-21 interoperable
implementation. [Revision 21](https://www.ietf.org/archive/id/draft-irtf-cfrg-cpace-21.html)
specifies initiator/responder and symmetric transcript forms, an
optional output session identifier when no input identifier is supplied,
and leaves explicit key confirmation to the application (§10.4). The
vendored implementation expects an input 16-byte session identifier,
uses fixed initiator/responder ordering and its draft-06 confirmation.
Cairn's v1 envelope selects that single suite, supplies the TLS exporter
identifier, includes both leaf certificate fingerprints in fixed role
order, and requires both confirmations before making application I/O
available. No source changes bring the vendor implementation up to the
later specification.

Upstream's confirmation proof is an HMAC over the sender's own message and
nothing else that names a role. With `NoAD`, a peer that returns message A
as message B can return the initiator's proof as its own and be accepted
without the password. Cairn never uses `NoAD`: its own `NetworkEncoder`
in `src/pairing.rs` prefixes each message with the sender's role, so the
transcript and the two proofs cover different bytes. Each side refuses a
message carrying its own role, and the orchestrator refuses its own point
before it sends a proof.

Independent release review covers the exact vendored source and the
final specification, the role encoding and its resistance to reflected
messages and proofs, the TLS certificate checks and exporter context,
secret handling and confirmation, what consumes each attempt, pinned
resume and token retirement, and the complete approval-to-erase
boundary. The library is not registered with production app dispatch.

## Label words

The English 2,048-word list and MIT license come from
[trezor/python-mnemonic v0.21](https://github.com/trezor/python-mnemonic/tree/d4b106cdec196202d44628026fcb8fedc8ea50c1)
at commit `d4b106cdec196202d44628026fcb8fedc8ea50c1`. Cairn uses the list
only to label a public boot identifier, not to produce a secret or to
authenticate a peer.
