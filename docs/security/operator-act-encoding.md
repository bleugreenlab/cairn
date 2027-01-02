# Operator act encoding

The runner issues canonical bytes for one operator act. A signer displays the
act and signs its SHA-256 hash. This encoding is independent of the operator
request material projection and the salted secret-act encoding.

## Envelope v1

Concatenate the following fields in order. Unsigned integers are big-endian.
Strings are UTF-8 preceded by their byte length as a u32. No terminator,
normalization, or padding is added to a length-prefixed item.

1. Literal ASCII `cairn.operator_act.v1` followed by one zero byte.
2. Envelope version, u16 (1).
3. Act type string and the act schema version, u16 (1).
4. Installation id string and relying-party id string
   (`approvals.cairn.computer`). Together these are the intended audience.
   Each is at most 4,096 bytes and contains only printable ASCII (0x20–0x7E).
   Both are encoded verbatim, without escaping or normalization.
5. Exactly 32 nonce bytes: the ASCII lowercase hexadecimal suffix of the
   ceremony id, without `skc_`. No length prefix. The runner samples 128
   random bits for the suffix.
6. Issue and expiry times, each u64 Unix milliseconds.
7. Summary string.
8. Field count, u16, then the fields in schema order. Each field is a name
   string, a one-byte type tag, and its typed value.

| Tag | Type | Value |
| --- | --- | --- |
| 1 | String | Length-prefixed UTF-8 |
| 2 | Integer | u64 |
| 3 | Boolean | 0x00 or 0x01 |
| 4 | Bytes | u32 length followed by bytes |
| 5 | Absent | No bytes |

A signer refuses unknown versions and act types, a field count, field name, or
type that differs from the schema, malformed UTF-8, unknown tags, trailing
bytes, invalid display text, and an unexpected audience. An envelope change
gets a fresh envelope version and domain; a schema change gets a fresh act
version. No version reinterprets bytes accepted by another version.

## Act schemas

Every field below is a string unless marked otherwise. Except for request ids,
string fields are displayed.

| Act type | Fields in order |
| --- | --- |
| `permission.allow_lifetime` | `request_id`, `scope`, `mode`, `lifetime` |
| `permission.allow_all` | `request_id`, `node`, `agent_id` |
| `base_merge_policy.set` | `project_id`, `state`, `approval_enrollment_id` (string or absent) |
| `base_merge_authority.set` | `project_id`, `authority` |
| `conversation.agent_text.set` | `address`, `target`, `enabled` (boolean) |
| `fence.widen_agent` | `target`, `from`, `to` |
| `fence.accept_command` | `project_id`, `command` |
| `mac_key.enroll` | `key_label` |
| `mac_key.remove` | `key_id`, `key_label` |
| `mac_key.forced_removal_cancel` | `key_id`, `key_label` |
| `security_key.enroll` | `key_label` |
| `security_key.revoke` | `key_id`, `key_label` |
| `storage.backend.set` | `from`, `to` |
| `storage.backup.reduce` | `from`, `to` |
| `storage.backup.destination.add` | `destination`, `from`, `to` |
| `storage.backup.destination.retarget` | `destination`, `from`, `to` |
| `storage.backup.destination.reduce` | `destination`, `from`, `to` |
| `storage.backup.destination.remove` | `destination`, `from`, `to` |
| `remote_client.enroll` | `device_kind`, `display_name`, optional `key_fingerprint`, `grant_expiry`, `principal`, `key_backing`, optional `host_key_fingerprints`, optional `host_identifiers`, optional `reserved_by_machine`, `ran_executor` |
| `installation.move` | `move_id`, `direction` (`outbound` or `return`), `target_name`, `target_home`, `source_machine`, `source_home`, `offer_fingerprint`, `recipient_key_fingerprint`, `gui_certificate_pin`, `ssh_host_key_fingerprints` (comma-separated), `release_by_ms` (integer), `snapshot_id`, `manifest_sha256` |
| `installation.move_override` | `move_id`, `machine`, `home`, `released_at_ms` (integer), `backup_instance_id` |

The runner encodes a `remote_client.enroll` act only when `host_identifiers`
includes the device's machine id; see
[host facts](../cairn-orch.md#host-facts-and-executor-hosts).

The `mac_key.*` acts are signed by a security key or by the Mac key itself;
`mac_key.enroll` is signed only by a security key, since the key it enrolls
does not yet exist. A `mac_key.*` `key_id` is the key's bare `mk_` record id.
The `security_key.*` acts are signed only by the Mac key: a security key
never vouches for managing security keys, and once a Mac key is active a
device-owner check no longer can. A `security_key.revoke` `key_id` is the
key's `security-key:sk_` registry reference. A Mac key signs the act's hash
inside the [Mac key assertion](mac-key-assertion.md) message.

An `installation.move` act names one export: `snapshot_id` is the snapshot's id and
`manifest_sha256` is the lowercase hex SHA-256 of its stored manifest. It keeps its signature in `security_key_proofs` and its
fields in the move journal. `installation_move::approval::verify` in
`cairn-backup` rebuilds the bytes from those fields and checks the signature
against the key registry again before the data key is released and before it is
installed, so a revoked key stops counting. The Mac key alone approves a move.
A security key shows only a touch, so an outbound move it signs also needs
Touch ID or the password on the Mac. That second check cannot be verified later,
and a stored security key signature is reported as a touch. A return approved
from an enrolled Mac needs the Mac key.

An `installation.move_override` act starts a released home again. Only the Mac key signs
it, and only through `cairn-orch move override` on that Mac. `home` is the resolved path,
and `backup_instance_id` is the new id the home's backups are kept under afterwards. Its
summary states what is lost; see
[starting the old copy again](../cairn-orch.md#starting-the-old-copy-again).

### Storage settings acts

`storage.backend.set` approves a change to `storage.backend`, and
`storage.backup.reduce` approves a `storage.backup` edit that reduces recovery
depth. Both commands have the `InForce` floor rule: the runner compares the
saved settings in force with the proposed section, and only an edit that
raises needs an act. Which edits raise is in
[Settings](../settings.md#storage-settings-from-the-desktop). `from` and `to`
are descriptors of the in-force and proposed section. The
`storage.backup.reduce` summary repeats them verbatim. The
`storage.backend.set` summary reads `Move storage from <from> to <to>`. `to`
is `Local` or `host/bucket[/prefix] (region, path-style|virtual-hosted, slot
S[, project P])`: every field the descriptor binds. `from` names its location
and only the qualifiers that differ from `to`'s, all of them when `to` is
Local. Every value, the endpoint included, is escaped as the descriptor
escapes it, and the endpoint's scheme is dropped only when it is `https://`,
so a cleartext endpoint always shows `http://`. When the in-force file does not parse, or the words
exceed the summary bound, the summary names the descriptors instead; it is
never truncated.

The four `storage.backup.destination.*` acts approve a raising edit to one
entry of `storage.backups`: adding a destination, moving it to another
target (any endpoint, region, bucket, prefix, path style, folder, slot or
project), reducing its recovery depth, or removing it. `destination` is its
id; `from` and `to` are destination descriptors, with `to` the literal
`removed` for a removal and `from` the literal `absent` for an addition. An
edit that both moves and reduces is a retarget, whose `to` carries the whole
schedule. Each summary opens with the act in plain words and the label in
double quotes, escaped as a descriptor value, then the id and the complete
target descriptor, which is the authoritative part:

- add: `Add backup destination "<label>" (id <id>): send backups to <target>; <schedule>`
- retarget: `Move backup destination "<label>" (id <id>) from <target> to <target>`,
  with `; slot labels: ...` when the slot changes
- reduce: `Reduce backup recovery depth for "<label>" (id <id>, <target>):`
  then each weakened field in words, then `<schedule> -> <schedule>`
- remove: `Remove backup destination "<label>" (id <id>, <target>); snapshots already there are kept`

A descriptor is canonical, complete and injective. It is space-separated
`key=value` pairs in a fixed key order. Every byte of a value outside RFC 3986
unreserved characters (`A-Z a-z 0-9 - . _ ~`) is written `%XX` with uppercase
hex, so no value contains a space, an `=`, or the ` -> ` that separates `from`
from `to` in the summary. `%00` stands for an absent optional value; a real
value never encodes to it, because a literal `%` is written `%25`.

- Backend: `local`, or
  `s3 endpoint=<origin> region=<r> bucket=<b> prefix=<p> pathStyle=<true|false> slot=<name> project=<id>`.
  The endpoint is the normalized origin, which is what is compared. The local
  cache budget is absent because changing it never raises.
- Backup:
  `enabled=<bool> interval=db:<secs>/jj:<secs> retention=<hourly>/<daily>/<weekly>/<minimum> minFree=<bytes>`,
  with exact integers rather than display forms such as `1d` or `20GiB`. An
  absent `storage.backup` is described by its defaults.
- A saved `storage:` that does not parse is `unreadable sha256=<hex>`, the
  digest of its exact value, so two unreadable files are two states. A save
  from one appends what comes into force with it to `to`: `; backup <backup
  descriptor>` or `; backend <backend descriptor>` when the result parses,
  otherwise `; storage unreadable`. A `;` never occurs inside an encoded
  value.
- A descriptor longer than 1800 bytes is carried as
  `digest sha256=<hex> bytes=<n>`, its SHA-256 and length. A proposed backend
  is length-bounded so its own descriptor always fits; only an over-long
  saved backend takes this form. When the slot changes, the backend
summary appends each slot's label after its authoritative name; a label is
display only and never encoded in a field.

The runner reloads the in-force settings at submit and rebuilds the act from
them, so a file that changed after the challenge was issued produces different
bytes and the claim fails. The write itself is a compare-and-set against the
same in-force settings.

### Cairnos setup acts

| Act type | Fields in order |
| --- | --- |
| `cairnos.install` | `setup_id`, `box_name`, `role`, `box_key_fingerprint`, `paired_by`, `box_challenge`, `image_channel`, `image_version`, `image_architecture`, `image_sequence` (integer), `image_digest`, `erase`, `route`, `replaces` (string or absent) |
| `cairnos.join` | `setup_id`, `box_name`, `role`, `box_key_fingerprint`, `paired_by`, `box_challenge`, `reported_image_version`, `reported_image_digest`, `reported_system_disk` (serial), `route`, `replaces` (string or absent) |

Fingerprints, image digests, and the separate box challenge are each 32
bytes represented as 64 lowercase hexadecimal characters. `role` is
`worker` or `orchestrator-layout`; `paired_by` is `console code` or
`setup stick`; `route` is `tested` or `untested until first boot`.
Only signatures made with a Mac key or security key authorize either act.
Join carries reported facts, not a verified image or an erase list, and
never authorizes erasing or formatting.

The `erase` list names exactly one system disk and any number of builds
disks. It orders disks by use (system, then builds), then
by the raw serial's byte order. Each entry is
`use=<system|builds> model=<model> serial=<serial> size_bytes=<bytes> wwn=<wwn>`;
entries are separated by `; `. Size is exact decimal bytes, and model,
serial, and WWN use the storage descriptor percent escaping above.
Absent WWN is `%00`. Empty or whitespace-only identifiers and identifiers
containing NUL are refused; serials are compared verbatim without
normalization, and duplicate serials are refused even across uses. The
encoder and the exclusive-handle recheck use the same descriptor rules.

The setup encoder creates the full summary itself, while the ordered fields
retain their raw strings (except the constructed `erase` descriptor and
hexadecimal values). The box name and disk models appear in double quotes
with printable ASCII and single spaces between words kept. A quote, percent
sign, backslash, colon, comma, control or non-ASCII byte, and any leading,
trailing or repeated space is percent-escaped, so a value cannot end its own
quotes or read like another disk's entry.
Every other variable token uses the storage descriptor escaping, which
leaves no spaces or punctuation beyond `-._~` and the escape itself.
Install starts with
`Erase <count> disks on box "<name>". System: "<model>", serial <serial>, <size> bytes, WWN <wwn>. Install cairnos <channel> <version> (<architecture>), sequence <sequence>, SHA-256: <digest>.`
One disk reads `Erase 1 disk`. Each builds disk follows the system disk as
a `Builds:` sentence of the same form, and a disk without a WWN omits it.
Join starts with
`Join installed box "<name>" without erasing or formatting disks. Box reports cairnos <version>, SHA-256: <digest>; system disk serial: <serial>.`
Both append the role sentence: `Joins as a worker.` or
`Sets up the orchestrator layout. This does not make it your orchestrator.`
They then append
`Installation <installation>; setup <setup>. Box key SHA-256: <fingerprint>. Paired by <method>. Route: <route>.`,
`Replaces <id>.` when present, and
`Cairn cannot tell which physical machine this is.`
Sentences are separated by a single space. The challenge is bound in the
act, not displayed. Over-limit text refuses the act. A remote approval
must carry this exact summary, without abbreviation or alternate wording.

## Display and verification

The runner builds the summary from the normalized act and its stored facts.
A permission grant names its scope, lifetime, and actor binding; disabling
containment names the agent and run. A fence widening identifies the
snapshot agent or the Settings operation and definition layer. The runner
binds the before-and-after fence values, including when a deletion exposes
an inherited definition. The signer renders the summary and displayed
fields on its own display before approving.

The summary is printable ASCII (0x20–0x7E). For display, encode a literal
backslash as two backslashes and a scalar outside printable ASCII as
`\u{hex}`, with lowercase hex and no leading zeroes. The summary is
encoded in its escaped form; field values retain their original UTF-8. A
signer displays the summary as provided and escapes each raw displayed
field itself. The encoding bounds the escaped summary and each escaped
string field to 4096 bytes. Nothing is truncated.

A constrained-display signer declares its own limits. The runner refuses to
offer that method before issuing a challenge if the summary or any displayed
field exceeds its limits, and the signer also rejects an over-limit act.
For example, a 320×240 Sigpad display can fit a 160-byte summary in four
40-column rows and may declare a smaller field limit than the encoding.

The runner stores the hash, act type, command, times and one-use ceremony
identifier. It reconstructs the bytes from the submitted arguments, current
stored facts and stored challenge. It checks that the reconstructed and issued
hashes match the assertion's client-data hash, verifies the assertion, and
checks expiry and consumption. A signer need not have a clock: the runner
enforces expiry independently.

## Test vectors

These vectors use `install-1`, `approvals.cairn.computer`, 32 ASCII zeroes
for the nonce, issued at 1000 and expiring at 121000.

### permission.allow_lifetime

Summary: Allow shell for this session in the workspace

Hex bytes:

```text
636169726e2e6f70657261746f725f6163742e7631000001000000197065726d697373696f6e2e616c6c6f775f6c69666574696d65000100000009696e7374616c6c2d3100000018617070726f76616c732e636169726e2e636f6d7075746572303030303030303030303030303030303030303030303030303030303030303000000000000003e8000000000001d8a80000002d416c6c6f77207368656c6c20666f7220746869732073657373696f6e20696e2074686520776f726b737061636500040000000a726571756573745f6964010000000272310000000573636f70650100000009776f726b7370616365000000046d6f646501000000057368656c6c000000086c69666574696d65010000000773657373696f6e
```

SHA-256: `5ca93c28aedfedeba808e8f4f6ac22804bc4ae179d9f8438ff62272658a3adae`

### permission.allow_all

Summary: Turn off sandbox for builder in run 1

Hex bytes:

```text
636169726e2e6f70657261746f725f6163742e7631000001000000147065726d697373696f6e2e616c6c6f775f616c6c000100000009696e7374616c6c2d3100000018617070726f76616c732e636169726e2e636f6d7075746572303030303030303030303030303030303030303030303030303030303030303000000000000003e8000000000001d8a8000000255475726e206f66662073616e64626f7820666f72206275696c64657220696e2072756e203100030000000a726571756573745f696401000000027231000000046e6f6465010000001a636169726e3a2f2f702f64656d6f2f312f312f6275696c646572000000086167656e745f696401000000076275696c646572
```

SHA-256: `92f11b660dd4d52506c70f16cfad3d8ad3377c58466aa983aad8ddbab0b789fd`

### base_merge_policy.set

Summary: Disable phone approval for demo

Hex bytes:

```text
636169726e2e6f70657261746f725f6163742e763100000100000015626173655f6d657267655f706f6c6963792e736574000100000009696e7374616c6c2d3100000018617070726f76616c732e636169726e2e636f6d7075746572303030303030303030303030303030303030303030303030303030303030303000000000000003e8000000000001d8a80000001f44697361626c652070686f6e6520617070726f76616c20666f722064656d6f00030000000a70726f6a6563745f6964010000000464656d6f000000057374617465010000000864697361626c656400000016617070726f76616c5f656e726f6c6c6d656e745f696405
```

SHA-256: `00f60937a00d3bd3e07a759220cfd573611969be7422e3214fe926c96e3541c0`

### conversation.agent_text.set

Summary: Allow agent text in Matrix room 1

Hex bytes:

```text
636169726e2e6f70657261746f725f6163742e76310000010000001b636f6e766572736174696f6e2e6167656e745f746578742e736574000100000009696e7374616c6c2d3100000018617070726f76616c732e636169726e2e636f6d7075746572303030303030303030303030303030303030303030303030303030303030303000000000000003e8000000000001d8a800000021416c6c6f77206167656e74207465787420696e204d617472697820726f6f6d20310003000000076164647265737301000000086d61747269783a31000000067461726765740100000016636169726e3a2f2f702f64656d6f2f67656e6572616c00000007656e61626c65640301
```

SHA-256: `40a718eb5f0614f3912afd218cb0b062980bc487a7ad0df036fdfeb88f07c28c`

### fence.widen_agent

Summary: Widen builder fence from deny to ask

Hex bytes:

```text
636169726e2e6f70657261746f725f6163742e76310000010000001166656e63652e776964656e5f6167656e74000100000009696e7374616c6c2d3100000018617070726f76616c732e636169726e2e636f6d7075746572303030303030303030303030303030303030303030303030303030303030303000000000000003e8000000000001d8a800000024576964656e206275696c6465722066656e63652066726f6d2064656e7920746f2061736b00030000000674617267657401000000076275696c6465720000000466726f6d010000000464656e7900000002746f010000000361736b
```

SHA-256: `e717e7025fd02f8caaf91f602608ce5cd43e4b64316a85edf6b3883e8e9883a1`

### fence.accept_command

Summary: Accept ls for demo's fence

Hex bytes:

```text
636169726e2e6f70657261746f725f6163742e76310000010000001466656e63652e6163636570745f636f6d6d616e64000100000009696e7374616c6c2d3100000018617070726f76616c732e636169726e2e636f6d7075746572303030303030303030303030303030303030303030303030303030303030303000000000000003e8000000000001d8a80000001a416363657074206c7320666f722064656d6f27732066656e636500020000000a70726f6a6563745f6964010000000464656d6f00000007636f6d6d616e6401000000026c73
```

SHA-256: `84fd7b84d0ca0a1a661818aaca53fe6e6282547cadc75a7e8edd6f887751d8f5`

### mac_key.enroll

Summary: Enroll this Mac's key "This Mac"

Hex bytes:

```text
636169726e2e6f70657261746f725f6163742e76310000010000000e6d61635f6b65792e656e726f6c6c000100000009696e7374616c6c2d3100000018617070726f76616c732e636169726e2e636f6d7075746572303030303030303030303030303030303030303030303030303030303030303000000000000003e8000000000001d8a800000020456e726f6c6c2074686973204d61632773206b6579202254686973204d6163220001000000096b65795f6c6162656c010000000854686973204d6163
```

SHA-256: `0058cb38e929743d305ab883820c4401cb120c810b5630d8c31ea8f121d9b1e8`

### mac_key.remove

Summary: Remove this Mac's key "This Mac"

Hex bytes:

```text
636169726e2e6f70657261746f725f6163742e76310000010000000e6d61635f6b65792e72656d6f7665000100000009696e7374616c6c2d3100000018617070726f76616c732e636169726e2e636f6d7075746572303030303030303030303030303030303030303030303030303030303030303000000000000003e8000000000001d8a80000002052656d6f76652074686973204d61632773206b6579202254686973204d6163220002000000066b65795f696401000000236d6b5f3030303030303030303030303030303030303030303030303030303030303031000000096b65795f6c6162656c010000000854686973204d6163
```

SHA-256: `5f2736d02e786521b98af3294857fee508e8fe52d2784720b7cd6444d53bd935`

### mac_key.forced_removal_cancel

Summary: Cancel the forced removal of this Mac's key "This Mac"

Hex bytes:

```text
636169726e2e6f70657261746f725f6163742e76310000010000001d6d61635f6b65792e666f726365645f72656d6f76616c5f63616e63656c000100000009696e7374616c6c2d3100000018617070726f76616c732e636169726e2e636f6d7075746572303030303030303030303030303030303030303030303030303030303030303000000000000003e8000000000001d8a80000003643616e63656c2074686520666f726365642072656d6f76616c206f662074686973204d61632773206b6579202254686973204d6163220002000000066b65795f696401000000236d6b5f3030303030303030303030303030303030303030303030303030303030303031000000096b65795f6c6162656c010000000854686973204d6163
```

SHA-256: `01c59090b79bf1eba9aa7f3498021cc3767162073149279f2267f08632ee089e`

### security_key.enroll

Summary: Enroll security key "YubiKey"

Hex bytes:

```text
636169726e2e6f70657261746f725f6163742e76310000010000001373656375726974795f6b65792e656e726f6c6c000100000009696e7374616c6c2d3100000018617070726f76616c732e636169726e2e636f6d7075746572303030303030303030303030303030303030303030303030303030303030303000000000000003e8000000000001d8a80000001d456e726f6c6c207365637572697479206b65792022597562694b6579220001000000096b65795f6c6162656c0100000007597562694b6579
```

SHA-256: `0216235985945efdf8639ebd7406abb1c1343348573998fcc9df1b1ecb8445d6`

### security_key.revoke

Summary: Remove security key "YubiKey"

Hex bytes:

```text
636169726e2e6f70657261746f725f6163742e76310000010000001373656375726974795f6b65792e7265766f6b65000100000009696e7374616c6c2d3100000018617070726f76616c732e636169726e2e636f6d7075746572303030303030303030303030303030303030303030303030303030303030303000000000000003e8000000000001d8a80000001d52656d6f7665207365637572697479206b65792022597562694b6579220002000000066b65795f6964010000003073656375726974792d6b65793a736b5f3030303030303030303030303030303030303030303030303030303030303032000000096b65795f6c6162656c0100000007597562694b6579
```

SHA-256: `ed45500c862eb758912b63cf434b3c8055419ec5b16f29c9a4b2de21d3c7404e`

### storage.backend.set

Summary: Change where this installation stores its data: local -> s3 endpoint=https%3A%2F%2Fs3.example.com region=us-east-1 bucket=cairn prefix=%00 pathStyle=true slot=s3.cairn project=%00

Hex bytes:

```text
636169726e2e6f70657261746f725f6163742e76310000010000001373746f726167652e6261636b656e642e736574000100000009696e7374616c6c2d3100000018617070726f76616c732e636169726e2e636f6d7075746572303030303030303030303030303030303030303030303030303030303030303000000000000003e8000000000001d8a8000000b34368616e6765207768657265207468697320696e7374616c6c6174696f6e2073746f7265732069747320646174613a206c6f63616c202d3e20733320656e64706f696e743d687474707325334125324625324673332e6578616d706c652e636f6d20726567696f6e3d75732d656173742d31206275636b65743d636169726e207072656669783d25303020706174685374796c653d7472756520736c6f743d73332e636169726e2070726f6a6563743d25303000020000000466726f6d01000000056c6f63616c00000002746f010000007a733320656e64706f696e743d687474707325334125324625324673332e6578616d706c652e636f6d20726567696f6e3d75732d656173742d31206275636b65743d636169726e207072656669783d25303020706174685374796c653d7472756520736c6f743d73332e636169726e2070726f6a6563743d253030
```

SHA-256: `2af8441af5d8354a4d4083056f7fda42161cb64859cfe7868b843b1467b6dfa1`

### storage.backup.reduce

Summary: Reduce backup recovery depth: enabled=true interval=db:86400/jj:21600 retention=24/14/8/2 minFree=10737418240 -> enabled=false interval=db:86400/jj:21600 retention=24/14/8/2 minFree=10737418240

Hex bytes:

```text
636169726e2e6f70657261746f725f6163742e76310000010000001573746f726167652e6261636b75702e726564756365000100000009696e7374616c6c2d3100000018617070726f76616c732e636169726e2e636f6d7075746572303030303030303030303030303030303030303030303030303030303030303000000000000003e8000000000001d8a8000000c1526564756365206261636b7570207265636f766572792064657074683a20656e61626c65643d7472756520696e74657276616c3d64623a38363430302f6a6a3a323136303020726574656e74696f6e3d32342f31342f382f32206d696e467265653d3130373337343138323430202d3e20656e61626c65643d66616c736520696e74657276616c3d64623a38363430302f6a6a3a323136303020726574656e74696f6e3d32342f31342f382f32206d696e467265653d313037333734313832343000020000000466726f6d010000004f656e61626c65643d7472756520696e74657276616c3d64623a38363430302f6a6a3a323136303020726574656e74696f6e3d32342f31342f382f32206d696e467265653d313037333734313832343000000002746f0100000050656e61626c65643d66616c736520696e74657276616c3d64623a38363430302f6a6a3a323136303020726574656e74696f6e3d32342f31342f382f32206d696e467265653d3130373337343138323430
```

SHA-256: `9be9bd52e7e37b34a4c24dc817e3e1521cdc5f95ea34b80f7d6861e18b12a8e3`

### storage.backup.destination.add

Summary: Add backup destination "NAS" (id nas): send backups to directory path=%2FVolumes%2Fnas; enabled=true interval=db:86400/jj:21600 retention=24/14/8/2 minFree=10737418240

Hex bytes:

```text
636169726e2e6f70657261746f725f6163742e76310000010000001e73746f726167652e6261636b75702e64657374696e6174696f6e2e616464000100000009696e7374616c6c2d3100000018617070726f76616c732e636169726e2e636f6d7075746572303030303030303030303030303030303030303030303030303030303030303000000000000003e8000000000001d8a8000000a7416464206261636b75702064657374696e6174696f6e20224e41532220286964206e6173293a2073656e64206261636b75707320746f206469726563746f727920706174683d253246566f6c756d65732532466e61733b20656e61626c65643d7472756520696e74657276616c3d64623a38363430302f6a6a3a323136303020726574656e74696f6e3d32342f31342f382f32206d696e467265653d313037333734313832343000030000000b64657374696e6174696f6e01000000036e61730000000466726f6d0100000006616273656e7400000002746f010000008969643d6e6173206c6162656c3d4e4153207461726765743d286469726563746f727920706174683d253246566f6c756d65732532466e61732920656e61626c65643d7472756520696e74657276616c3d64623a38363430302f6a6a3a323136303020726574656e74696f6e3d32342f31342f382f32206d696e467265653d3130373337343138323430
```

SHA-256: `d552f902e387a26e91b1e609b5da5028780b9644bb2e95a75e812f9aaff369ff`

### storage.backup.destination.retarget

Summary: Move backup destination "NAS" (id nas) from directory path=%2FVolumes%2Fnas to directory path=%2FVolumes%2Fnas2

Hex bytes:

```text
636169726e2e6f70657261746f725f6163742e76310000010000002373746f726167652e6261636b75702e64657374696e6174696f6e2e7265746172676574000100000009696e7374616c6c2d3100000018617070726f76616c732e636169726e2e636f6d7075746572303030303030303030303030303030303030303030303030303030303030303000000000000003e8000000000001d8a80000006f4d6f7665206261636b75702064657374696e6174696f6e20224e41532220286964206e6173292066726f6d206469726563746f727920706174683d253246566f6c756d65732532466e617320746f206469726563746f727920706174683d253246566f6c756d65732532466e61733200030000000b64657374696e6174696f6e01000000036e61730000000466726f6d010000008969643d6e6173206c6162656c3d4e4153207461726765743d286469726563746f727920706174683d253246566f6c756d65732532466e61732920656e61626c65643d7472756520696e74657276616c3d64623a38363430302f6a6a3a323136303020726574656e74696f6e3d32342f31342f382f32206d696e467265653d313037333734313832343000000002746f010000008a69643d6e6173206c6162656c3d4e4153207461726765743d286469726563746f727920706174683d253246566f6c756d65732532466e6173322920656e61626c65643d7472756520696e74657276616c3d64623a38363430302f6a6a3a323136303020726574656e74696f6e3d32342f31342f382f32206d696e467265653d3130373337343138323430
```

SHA-256: `80e288b1455f2c4ea3baf9ceaa8536be8e5e20f3ec4ad26bbf3d6cd2faebb739`

### storage.backup.destination.reduce

Summary: Reduce backup recovery depth for "NAS" (id nas, directory path=%2FVolumes%2Fnas): disable backups; enabled=true interval=db:86400/jj:21600 retention=24/14/8/2 minFree=10737418240 -> enabled=false interval=db:86400/jj:21600 retention=24/14/8/2 minFree=10737418240

Hex bytes:

```text
636169726e2e6f70657261746f725f6163742e76310000010000002173746f726167652e6261636b75702e64657374696e6174696f6e2e726564756365000100000009696e7374616c6c2d3100000018617070726f76616c732e636169726e2e636f6d7075746572303030303030303030303030303030303030303030303030303030303030303000000000000003e8000000000001d8a800000106526564756365206261636b7570207265636f7665727920646570746820666f7220224e41532220286964206e61732c206469726563746f727920706174683d253246566f6c756d65732532466e6173293a2064697361626c65206261636b7570733b20656e61626c65643d7472756520696e74657276616c3d64623a38363430302f6a6a3a323136303020726574656e74696f6e3d32342f31342f382f32206d696e467265653d3130373337343138323430202d3e20656e61626c65643d66616c736520696e74657276616c3d64623a38363430302f6a6a3a323136303020726574656e74696f6e3d32342f31342f382f32206d696e467265653d313037333734313832343000030000000b64657374696e6174696f6e01000000036e61730000000466726f6d010000008969643d6e6173206c6162656c3d4e4153207461726765743d286469726563746f727920706174683d253246566f6c756d65732532466e61732920656e61626c65643d7472756520696e74657276616c3d64623a38363430302f6a6a3a323136303020726574656e74696f6e3d32342f31342f382f32206d696e467265653d313037333734313832343000000002746f010000008a69643d6e6173206c6162656c3d4e4153207461726765743d286469726563746f727920706174683d253246566f6c756d65732532466e61732920656e61626c65643d66616c736520696e74657276616c3d64623a38363430302f6a6a3a323136303020726574656e74696f6e3d32342f31342f382f32206d696e467265653d3130373337343138323430
```

SHA-256: `2bda71117057febb0d2d8c41109030d1eea181e32c9c01f6ecf17d7471fee904`

### storage.backup.destination.remove

Summary: Remove backup destination "NAS" (id nas, directory path=%2FVolumes%2Fnas); snapshots already there are kept

Hex bytes:

```text
636169726e2e6f70657261746f725f6163742e76310000010000002173746f726167652e6261636b75702e64657374696e6174696f6e2e72656d6f7665000100000009696e7374616c6c2d3100000018617070726f76616c732e636169726e2e636f6d7075746572303030303030303030303030303030303030303030303030303030303030303000000000000003e8000000000001d8a80000006b52656d6f7665206261636b75702064657374696e6174696f6e20224e41532220286964206e61732c206469726563746f727920706174683d253246566f6c756d65732532466e6173293b20736e617073686f747320616c726561647920746865726520617265206b65707400030000000b64657374696e6174696f6e01000000036e61730000000466726f6d010000008969643d6e6173206c6162656c3d4e4153207461726765743d286469726563746f727920706174683d253246566f6c756d65732532466e61732920656e61626c65643d7472756520696e74657276616c3d64623a38363430302f6a6a3a323136303020726574656e74696f6e3d32342f31342f382f32206d696e467265653d313037333734313832343000000002746f010000000772656d6f766564
```

SHA-256: `902e6ac88cca9a28485d5cfb6f1e885eef80eff35b00fb955f28f4cd72c1f804`

### installation.move

Summary: Move this Cairn installation to halo

Hex bytes:

```text
636169726e2e6f70657261746f725f6163742e763100000100000011696e7374616c6c6174696f6e2e6d6f7665000100000009696e7374616c6c2d3100000018617070726f76616c732e636169726e2e636f6d7075746572303030303030303030303030303030303030303030303030303030303030303000000000000003e8000000000001d8a8000000244d6f7665207468697320436169726e20696e7374616c6c6174696f6e20746f2068616c6f000d000000076d6f76655f696401000000066d6f76652d3100000009646972656374696f6e01000000086f7574626f756e640000000b7461726765745f6e616d65010000000468616c6f0000000b7461726765745f686f6d6501000000172f686f6d652f636169726e2d6f7263682f2e636169726e0000000e736f757263655f6d616368696e6501000000056d61632d310000000b736f757263655f686f6d6501000000102f55736572732f6f702f2e636169726e000000116f666665725f66696e6765727072696e7401000000406161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616100000019726563697069656e745f6b65795f66696e6765727072696e74010000004062626262626262626262626262626262626262626262626262626262626262626262626262626262626262626262626262626262626262626262626262626262000000136775695f63657274696669636174655f70696e010000004063636363636363636363636363636363636363636363636363636363636363636363636363636363636363636363636363636363636363636363636363636363000000197373685f686f73745f6b65795f66696e6765727072696e7473010000000b5348413235363a686f73740000000d72656c656173655f62795f6d730200000000029331e80000000b736e617073686f745f696401000000173230323631323239543132303030305a2d3061316232630000000f6d616e69666573745f736861323536010000004064646464646464646464646464646464646464646464646464646464646464646464646464646464646464646464646464646464646464646464646464646464
```

SHA-256: `42836bd26ec0db0da4edd1e44fbbdb208c859caf1c86218056b9c768d41d8b8f`

### base_merge_authority.set

Summary: Let agents merge into demo's base branch

Hex bytes:

```text
636169726e2e6f70657261746f725f6163742e763100000100000018626173655f6d657267655f617574686f726974792e736574000100000009696e7374616c6c2d3100000018617070726f76616c732e636169726e2e636f6d7075746572303030303030303030303030303030303030303030303030303030303030303000000000000003e8000000000001d8a8000000284c6574206167656e7473206d6572676520696e746f2064656d6f27732062617365206272616e636800020000000a70726f6a6563745f6964010000000464656d6f00000009617574686f7269747901000000066167656e7473
```

SHA-256: `4d38e68e724cc95a56dc146561f7cd3b5af1b0a2d0d7a6725846ae5e0bd50ec1`

### installation.move_override

Summary: Start Cairn on this Mac again

Hex bytes:

```text
636169726e2e6f70657261746f725f6163742e76310000010000001a696e7374616c6c6174696f6e2e6d6f76655f6f76657272696465000100000009696e7374616c6c2d3100000018617070726f76616c732e636169726e2e636f6d7075746572303030303030303030303030303030303030303030303030303030303030303000000000000003e8000000000001d8a80000001d537461727420436169726e206f6e2074686973204d616320616761696e0005000000076d6f76655f696401000000066d6f76652d31000000076d616368696e6501000000056d61632d3100000004686f6d6501000000102f55736572732f6f702f2e636169726e0000000e72656c65617365645f61745f6d730200000000000003e8000000126261636b75705f696e7374616e63655f696401000000086261636b75702d32
```

SHA-256: `62113f23eb7329786250086e2b1540881e68eee1aa38679c38e240e9ccc89161`
