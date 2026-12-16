//! Project metric contracts (cairn/8648, tenet 1509): the project's
//! `cairn:@/metrics` collection and its items, a thread's
//! `cairn:~/metrics` view of the metrics it owns, and a node's
//! `cairn:~/metrics`, which explains that a node owns none. The service is
//! cairn-core `orchestrator::wakes::metrics`; `docs/metrics.md` is the design.

use super::specs::*;
use super::types::*;
use cairn_uri::ResourceKind;

const NAME: KeySpec = KeySpec::new(
    "name",
    KeyType::Str,
    "unique in the project: lowercase letters and digits in runs joined by `.` or `-`, at most 128 bytes (e.g. execution.queue-wait-p95); never reused, even once retired",
);
const SQL: KeySpec = KeySpec::new(
    "sql",
    KeyType::Str,
    "a read-only cairn://db query returning exactly one row: a finite number, then optionally the count of events it rests on; run as the owner thread's own read, cut at 60 s. Checked when written, including one trial read that is not stored",
);
const PUSH: KeySpec = KeySpec::new(
    "push",
    KeyType::Bool,
    "true for a metric told its readings (by its owner or the owner's service) instead of read from SQL",
);
const EVERY: KeySpec = KeySpec::new(
    "every",
    KeyType::Str,
    "how often an SQL metric is read, 5m to 30d (e.g. \"5m\", \"1h\"); a late read is coalesced, never replayed",
);
const UNIT: KeySpec = KeySpec::new(
    "unit",
    KeyType::Str,
    "free text shown with every value (e.g. seconds); null clears it",
);
const DESCRIPTION: KeySpec = KeySpec::new(
    "description",
    KeyType::Str,
    "what the number means; null clears it",
);
const ISSUE: KeySpec = KeySpec::new(
    "issue",
    KeyType::Str,
    "an open or merged issue URI whose branch or merge adds a table or column the SQL names: validation waits for a build containing the merge. If the issue closes unmerged, the metric is never read, its owner is notified, and its unanswered criteria are withdrawn",
);
const ALERT: KeySpec = KeySpec::new(
    "alert",
    KeyType::Object,
    "{comparison: < | <= | > | >= | =, threshold: number, consecutive?: 1-1000 (default 1), recipients?: [thread URIs] (default the owner)}. When the rule starts holding each recipient gets one message (it wakes an active thread), when it stops one passive line; never repeated while it holds. A reading with n = 0, a failed read and a backfilled push are no evidence. op, for and tell are accepted for comparison, consecutive and recipients. null removes it; a replaced rule starts clear without a message",
);
const OWNER: KeySpec = KeySpec::new(
    "owner",
    KeyType::Str,
    "a thread URI in this project. On definition, the operator's alone (a thread owns what it defines); on patch, a transfer by the owner or the operator to an active thread, which takes the definition rights and the default alert from then on",
);
const RETIRE: KeySpec = KeySpec::new(
    "retire",
    KeyType::Bool,
    "true, alone: stop reading, pushes and the alert for good, keeping the definition and readings (no recovery message is sent)",
);
const VALUE: KeySpec = KeySpec::new("value", KeyType::Float, "the reading: a finite number");
const N: KeySpec = KeySpec::new(
    "n",
    KeyType::Int,
    "how many events the reading rests on, 0 or more; omit when unknown. n = 0 is stored but is no evidence for the alert",
);
const AT: KeySpec = KeySpec::new(
    "at",
    KeyType::Str,
    "when it was observed, RFC 3339 with an offset (default now); not in the future nor over 365 days ago. One older than the last reading that counted is kept as history and does not move the alert",
);
const REVISION: KeySpec = KeySpec::new(
    "revision",
    KeyType::Str,
    "the full commit id (40 or 64 hex) the reading was taken at",
);

const LIST_PROJECTIONS: &[ProjectionSpec] = &[
    ProjectionSpec {
        key: "trend",
        values:
            "true with format=json: up to 24 recent attempts per metric on the page, newest first",
    },
    ProjectionSpec {
        key: "owner",
        values: "a thread URI: only the metrics it owns",
    },
    ProjectionSpec {
        key: "alerting",
        values: "bare flag: only metrics whose alert holds now",
    },
    ProjectionSpec {
        key: "after",
        values: "a metric name: the page after it",
    },
    ProjectionSpec {
        key: "limit",
        values: "metrics per page (default 50, max 200)",
    },
    ProjectionSpec {
        key: "format",
        values: "json for structured data (absent = Markdown)",
    },
];

const ITEM_PROJECTIONS: &[ProjectionSpec] = &[
    ProjectionSpec {
        key: "alerts",
        values: "true with format=json: recorded alert transitions and coverage, 50 per page newest first",
    },
    ProjectionSpec {
        key: "alert_cursor",
        values: "the alert ledger cursor from the preceding page, ordered by transition record time and ID",
    },
    ProjectionSpec {
        key: "predictions",
        values: "true with format=json: issue success criteria for this metric, 50 per page newest first",
    },
    ProjectionSpec {
        key: "prediction_cursor",
        values: "the prediction ledger cursor from the preceding page, ordered by criterion filing time and ID",
    },
    ProjectionSpec {
        key: "since",
        values: "readings observed at or after this RFC 3339 time",
    },
    ProjectionSpec {
        key: "until",
        values: "readings observed before this RFC 3339 time",
    },
    ProjectionSpec {
        key: "limit",
        values: "readings per page, newest first (default 50, max 1000)",
    },
    ProjectionSpec {
        key: "cursor",
        values: "the page after a previous one, as its continue line gives it (<observed ms>.<reading id>)",
    },
    ProjectionSpec {
        key: "format",
        values: "json for the definition, state and readings as structured data (absent = Markdown)",
    },
];

const COLLECTION_RELATED: &[RelatedSpec] = &[RelatedSpec {
    label: "project metrics",
    kind: ResourceKind::ProjectMetrics,
    actions: false,
}];

pub(crate) const PROJECT_METRICS_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ProjectMetrics,
    uri_template: "cairn://p/{project}/metrics",
    name: "Project metrics",
    description: "The project's metrics: named, owned numbers it reads on a schedule (SQL) or is told (push), every reading kept for 365 days of observed time. One line each: name, owner, latest successful value with its time and unit, alert state, and health (the latest failed read, owner unavailable, or late when more than two cadences behind; late is not failed and never moves the alert). Readings are rows of metric_readings joined to metrics in cairn://db, readable by pages. Limits: 300 SQL and 300 push metrics per project; reads run four at a time, two per owner, 24 starts a minute across Cairn; pushes 12 a minute per project and 2 per metric, refused with a retry time beyond that.",
    read_projections: LIST_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[MutationSpec {
        mode: ChangeMode::Append,
        required: &[NAME],
        optional: &[SQL, EVERY, PUSH, UNIT, DESCRIPTION, ISSUE, ALERT, OWNER],
        authority: Authority::Anyone,
        label: "define a metric, owned by the thread that defines it",
        example: "write({changes:[{target:\"cairn:@/metrics\",mode:\"append\",payload:{name:\"execution.queue-wait-p95\",sql:\"SELECT ...\",every:\"5m\",unit:\"seconds\",alert:{comparison:\">\",threshold:600,consecutive:2}}}]}) | push: write({changes:[{target:\"cairn:@/metrics\",mode:\"append\",payload:{name:\"cloudflare.errors\",push:true}}]})",
    }],
};

pub(crate) const PROJECT_METRIC_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ProjectMetric,
    uri_template: "cairn://p/{project}/metrics/{name}",
    name: "Metric",
    description: "One metric: its definition, owner and source, when it was due, last started and is next eligible, its latest successful reading (by observed time) and latest attempt, its alert rule and state, and its readings newest first with each one's status (running, ok or failed), n, revision, definition generation, and observed, recorded and completed times. n = 0 means measured and empty; a missing n means unknown. A failed read is kept as a diagnostic and never counts as a reading. History is ordered by observed time, while the alert follows live readings in the order they were accepted. Readings older than 365 days are evicted.",
    read_projections: ITEM_PROJECTIONS,
    related: COLLECTION_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[
        MutationSpec {
            mode: ChangeMode::Append,
            required: &[VALUE],
            optional: &[N, AT, REVISION],
            authority: Authority::Anyone,
            label: "push one reading to a push metric (its owner, the owner's service, or the operator)",
            example: "write({changes:[{target:\"cairn:@/metrics/cloudflare.errors\",mode:\"append\",payload:{value:12,n:4000}}]})",
        },
        MutationSpec {
            mode: ChangeMode::Patch,
            required: &[],
            optional: &[SQL, EVERY, UNIT, DESCRIPTION, ISSUE, ALERT, OWNER, RETIRE],
            authority: Authority::Anyone,
            label: "change, transfer or retire it (its owner or the operator); name and source never change",
            example: "write({changes:[{target:\"cairn:@/metrics/NAME\",mode:\"patch\",payload:{alert:{comparison:\">\",threshold:900}}}]}) | transfer: payload:{owner:\"cairn://p/PROJECT/THREAD\"} | retire: payload:{retire:true}",
        },
    ],
};

pub(crate) const THREAD_METRICS_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ThreadMetrics,
    uri_template: "cairn://p/{project}/{thread}/metrics",
    name: "Thread metrics",
    description: "The metrics this thread owns: the project collection (cairn:@/metrics) filtered to its owner, not a second store. Define one by appending to cairn:@/metrics.",
    read_projections: LIST_PROJECTIONS,
    related: COLLECTION_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const NODE_METRICS_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::NodeMetrics,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/metrics",
    name: "Node metrics",
    description: "An issue's node owns no metrics: a metric is owned by a thread. Read cairn:@/metrics for the project's, or a thread's cairn://p/{project}/{thread}/metrics.",
    read_projections: NO_PROJECTIONS,
    related: COLLECTION_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};
