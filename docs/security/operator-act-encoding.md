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
| `conversation.agent_text.set` | `address`, `target`, `enabled` (boolean) |
| `fence.widen_agent` | `target`, `from`, `to` |
| `fence.accept_command` | `project_id`, `command` |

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
