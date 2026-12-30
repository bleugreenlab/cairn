use super::specs::*;
use super::types::*;
use cairn_uri::ResourceKind;

const SLUG: KeySpec = KeySpec::new(
    "slug",
    KeyType::Str,
    "unique in the project and never changed: lowercase letters and digits in runs joined by single hyphens, at most 64 bytes",
);
const TITLE: KeySpec = KeySpec::new("title", KeyType::Str, "");
const GOAL: KeySpec = KeySpec::new(
    "goal",
    KeyType::Str,
    "what is true when the whole roadmap is done; each owner reads it in the wake for their slice",
);
const LEAD: KeySpec = KeySpec::new(
    "lead",
    KeyType::Str,
    "an active thread of this project, always a thread; defaults to the creating thread, and the operator must name one. Told when the roadmap completes and when a stalled slice outlasts its owner's reminder",
);
const IDLE_AFTER_HOURS: KeySpec = KeySpec::new(
    "idle_after_hours",
    KeyType::Float,
    "how long a ready slice may sit before its owner is reminded once, and as long again before the lead is told once (default 24)",
);
const SLICES: KeySpec = KeySpec::new(
    "slices",
    KeyType::Array(&KeyType::Object),
    "[{slug, title, owner, description?, after?: [slice slugs it waits on], issues?: [issue URIs], seq?}]; owner is an active thread of this project. All of it is applied or none",
);
const PATCH_SLICES: KeySpec = KeySpec::new(
    "slices",
    KeyType::Array(&KeyType::Object),
    "[{slug, ...}], matched by slug. A slice it has takes title, description, owner, seq, after (replaces the whole list; [] clears it), attach and detach (issue URIs), dropped: true with a reason, or dropped: false to restore it. A new slug adds a slice and needs title and owner. State is never written",
);
const STATUS: KeySpec = KeySpec::new(
    "status",
    KeyType::Str,
    "active, paused (no wakes; resuming starts every wait again), or closed (ended unfinished). done is reached by itself when the last slice lands, and is refused while one has not",
);
const REASON: KeySpec = KeySpec::new(
    "reason",
    KeyType::Str,
    "why the status changes; required of a thread that pauses or closes a roadmap it does not lead, and passed on to the lead",
);

pub(crate) const PROJECT_ROADMAPS_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ProjectRoadmaps,
    uri_template: "cairn://p/{project}/roadmaps",
    name: "Project roadmaps",
    description: "The project's roadmaps: goals too big for one issue, split into slices that different threads own and that wait on each other. One line each: lead, status and how many slices have landed. For a commitment of several slices, not a place to keep the backlog",
    read_projections: &[
        ProjectionSpec {
            key: "status",
            values: "active (default), paused, done, closed, or all",
        },
        ProjectionSpec {
            key: "owner",
            values: "a thread URI or name: only roadmaps with a slice it owns",
        },
        ProjectionSpec {
            key: "lead",
            values: "a thread URI or name: only roadmaps it leads",
        },
        ProjectionSpec {
            key: "after",
            values: "a roadmap slug: the page after it",
        },
        ProjectionSpec {
            key: "limit",
            values: "roadmaps per page (default 50, max 200)",
        },
        ProjectionSpec {
            key: "format",
            values: "json for structured data (absent = Markdown)",
        },
    ],
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[MutationSpec {
        mode: ChangeMode::Append,
        required: &[SLUG, TITLE, GOAL],
        optional: &[LEAD, IDLE_AFTER_HOURS, SLICES],
        authority: Authority::Anyone,
        label: "create a roadmap",
        example: "write({changes:[{target:\"cairn:@/roadmaps\",mode:\"append\",payload:{slug:\"device-pairing\",title:\"Device pairing\",goal:\"A new machine joins with one code and no typed keys.\",slices:[{slug:\"core\",title:\"Pairing exchange\",owner:\"cairn://p/PROJECT/t/identity\",issues:[\"cairn://p/PROJECT/12\"]},{slug:\"boot\",title:\"First-boot join\",owner:\"cairn://p/PROJECT/t/execution\",after:[\"core\"]}]}}]})",
    }],
};

pub(crate) const PROJECT_ROADMAP_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ProjectRoadmap,
    uri_template: "cairn://p/{project}/roadmaps/{slug}",
    name: "Roadmap",
    description: "One roadmap: its goal, lead, status and slices, each with its owner, what it waits on, its issues and their live status. A slice's state is derived on every read: done when it has issues and all are merged or done (a closed one is not), in_progress while one is active, queued, waiting or complete, blocked while a slice it waits on has not landed, otherwise ready. While the roadmap is active, a slice that becomes ready wakes its owner once; one that stays ready for the idle window reminds the owner once, and after a second window the lead is told once. The roadmap becomes done when every slice that is not dropped has landed",
    read_projections: &[ProjectionSpec {
        key: "format",
        values: "json for the roadmap and its slices as structured data (absent = Markdown)",
    }],
    related: &[RelatedSpec {
        label: "project roadmaps",
        kind: ResourceKind::ProjectRoadmaps,
        actions: false,
    }],
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[MutationSpec {
        mode: ChangeMode::Patch,
        required: &[],
        optional: &[
            TITLE,
            GOAL,
            LEAD,
            IDLE_AFTER_HOURS,
            STATUS,
            REASON,
            PATCH_SLICES,
        ],
        authority: Authority::Anyone,
        label: "change the roadmap or its slices, pause it, or close it",
        example: "write({changes:[{target:\"cairn:@/roadmaps/device-pairing\",mode:\"patch\",payload:{slices:[{slug:\"boot\",attach:[\"cairn://p/PROJECT/14\"]},{slug:\"docs\",title:\"Pairing guide\",owner:\"cairn://p/PROJECT/t/docs\",after:[\"boot\"]}]}}]}) | drop a slice: payload:{slices:[{slug:\"docs\",dropped:true,reason:\"covered by the setup page\"}]} | close: payload:{status:\"closed\",reason:\"...\"}",
    }],
};
