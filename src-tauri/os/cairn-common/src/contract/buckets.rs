use super::specs::*;
use super::types::*;
use cairn_uri::ResourceKind;

const BUCKET_NAME: KeySpec = KeySpec::new(
    "name",
    KeyType::Str,
    "1 to 63 characters of a-z, 0-9 and '-', unique among this thread's live buckets",
);
const BUCKET_MAX_GIB: KeySpec = KeySpec::new(
    "maxGib",
    KeyType::Float,
    "the quota on live bytes, in GiB (at most 1024)",
);
const BUCKET_SENSITIVITY: KeySpec = KeySpec::new(
    "sensitivity",
    KeyType::Str,
    "internal|confidential|restricted",
);
const BUCKET_RETENTION_DAYS: KeySpec = KeySpec::new(
    "retentionDays",
    KeyType::Int,
    "how long a superseded or deleted object keeps its bytes (default 30, at most 3650)",
);
const BUCKET_LINEAGE: KeySpec = KeySpec::new(
    "lineage",
    KeyType::Str,
    "where the data comes from, as the card shows it",
);
const OBJECT_CONTENT: KeySpec = KeySpec::new(
    "content",
    KeyType::Str,
    "the object's bytes, at most 8 MiB decoded; larger objects go through `cairn bucket put`",
);
const OBJECT_ENCODING: KeySpec = KeySpec::new("encoding", KeyType::Str, "utf8 (default) or base64");
const OBJECT_UPLOAD: KeySpec = KeySpec::new(
    "upload",
    KeyType::Object,
    "{sha256, size, contentType?, capability?}: lease the path for a direct upload instead of sending content; answers with the upload descriptor (uploadId and where to send the bytes)",
);
const OBJECT_FROM: KeySpec = KeySpec::new(
    "from",
    KeyType::Str,
    "a readable synced scratch file URI, for example cairn:~/scratch/result.bin; use instead of content or upload to bind verified bytes without transferring them",
);
const OBJECT_CONTENT_TYPE: KeySpec = KeySpec::new(
    "contentType",
    KeyType::Str,
    "the media type recorded with the object",
);
const OBJECT_COMMIT: KeySpec = KeySpec::new(
    "commit",
    KeyType::Str,
    "the uploadId of a direct upload whose bytes were sent: verifies and binds them",
);

const OBJECT_PARTS: KeySpec = KeySpec::new(
    "parts",
    KeyType::Array(&KeyType::Object),
    "for a multipart upload, the list of {partNumber, etag} returned by its part PUTs",
);

pub(crate) const THREAD_BUCKETS_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ThreadBuckets,
    uri_template: "cairn://p/{project}/t/{thread}/buckets",
    name: "Thread buckets",
    description: "The thread's live buckets: durable, quota'd file storage it owns, each with its quota used and allowed, sensitivity, retention and age. The owning thread and the operator see every one; another run sees the buckets it holds a read in. Read a bucket at .../buckets/<name>; a thread hands one to a child issue with the `buckets` key when it files the issue",
    read_projections: NO_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[MutationSpec {
        mode: ChangeMode::Append,
        required: &[BUCKET_NAME, BUCKET_MAX_GIB, BUCKET_SENSITIVITY],
        optional: &[BUCKET_RETENTION_DAYS, BUCKET_LINEAGE],
        authority: Authority::Anyone,
        label: "ask the operator for a bucket this thread owns (files a request; the bucket does not exist yet, and the verdict will wake you)",
        example: "write({changes:[{target:\"cairn:~/buckets\",mode:\"append\",payload:{name:\"datasets\",maxGib:20,sensitivity:\"internal\"}}]})",
    }],
};

pub(crate) const THREAD_BUCKET_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ThreadBucket,
    uri_template: "cairn://p/{project}/t/{thread}/buckets/{name}/{path}",
    name: "Bucket path",
    description: "A bucket, a folder in it, or one object. A folder (the bucket root, or any path with nothing bound at it) lists the live objects beneath it with size, sha and the issue that bound each. An object of UTF-8 text up to 4 MiB reads inline, so grep, offset and limit work on it; a PNG, JPEG, GIF or WebP up to 4 MiB reads as an image; any other object reads as a card naming `cairn bucket get`. Writes are authorized at the path: the owning thread writes directly, and a run holding no grant there raises the operator's card",
    read_projections: &[
        ProjectionSpec { key: "after", values: "a path: list the objects after it (the `next:` cursor of the page before); a page holds 200 objects" },
        ProjectionSpec { key: "format", values: "json: a folder listing as {entries, next}" },
        ProjectionSpec { key: "history", values: "true (or bare): every binding and tombstone of this path, oldest first, with who wrote each" },
        ProjectionSpec { key: "transfer", values: "get: a JSON download descriptor (sha256, size, and where to fetch the bytes) for `cairn bucket get`" },
    ],
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[
        MutationSpec {
            mode: ChangeMode::Create,
            required: &[],
            optional: &[OBJECT_CONTENT, OBJECT_ENCODING, OBJECT_CONTENT_TYPE, OBJECT_UPLOAD, OBJECT_FROM],
            authority: Authority::OperatorApproval {
                when: ", which",
                after: " unless you own the bucket or hold a grant at this path",
            },
            label: "write a new object at a path that holds none (inline content, direct upload, or scratch source)",
            example: "write({changes:[{target:\"cairn://p/P/t/THREAD/buckets/results/run-7/metrics.json\",mode:\"create\",payload:{content:\"{\\\"loss\\\":0.12}\"}}]})",
        },
        MutationSpec {
            mode: ChangeMode::Replace,
            required: &[],
            optional: &[OBJECT_CONTENT, OBJECT_ENCODING, OBJECT_CONTENT_TYPE, OBJECT_UPLOAD, OBJECT_FROM],
            authority: Authority::OperatorApproval {
                when: ", which",
                after: " unless you own the bucket or hold read and write at this path",
            },
            label: "overwrite the object at a path (its earlier version stays in ?history)",
            example: "write({changes:[{target:\"cairn://p/P/t/THREAD/buckets/results/run-7/metrics.json\",mode:\"replace\",payload:{from:\"cairn:~/scratch/metrics.json\"}}]})",
        },
        MutationSpec {
            mode: ChangeMode::Patch,
            required: &[OBJECT_COMMIT],
            optional: &[OBJECT_PARTS],
            authority: Authority::Anyone,
            label: "commit a direct upload whose bytes were sent",
            example: "write({changes:[{target:\"cairn://p/P/t/THREAD/buckets/results/run-7/big.parquet\",mode:\"patch\",payload:{commit:\"UPLOAD_ID\"}}]})",
        },
        MutationSpec {
            mode: ChangeMode::Delete,
            required: &[],
            optional: &[],
            authority: Authority::OperatorApproval {
                when: ", which",
                after: " unless you own the bucket or hold read and write at this path; deleting the bucket root deletes the bucket, which only its thread or the operator does",
            },
            label: "delete the object at a path (a tombstone; ?history keeps it), or at the bucket root delete the bucket (its rows stay in the index as history, no longer readable at its address)",
            example: "write({changes:[{target:\"cairn://p/P/t/THREAD/buckets/results/run-7/metrics.json\",mode:\"delete\"}]})",
        },
    ],
};
