//! Workspace registry & misc resource contracts.
//!
//! Verbatim `ResourceContract` table entries, assembled into
//! `RESOURCE_CONTRACTS` by the module facade in table order.

use super::specs::*;
use super::types::*;
use cairn_uri::ResourceKind;

pub(crate) const BUG_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::Bug,
        uri_template: "cairn://bug",
        name: "Bug report",
        description: "Global bug report sink — append a report with payload.category, payload.title, payload.description, and optional payload.toolName",
        read_projections: NO_PROJECTIONS,
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[MutationSpec {
            mode: ChangeMode::Append,
            required: &[BUG_CATEGORY, TITLE, DESCRIPTION],
            optional: &[KeySpec::new("toolName", KeyType::Str, "related tool")],
            label: "submit bug report",
            example: "write({changes:[{target:\"cairn://bug\",mode:\"append\",payload:{category:\"...\",title:\"...\",description:\"...\"}}]})",
        }],
    };

pub(crate) const REBUILDS_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::Rebuilds,
    uri_template: "cairn://rebuilds",
    name: "Rebuild ledger",
    description: "Private per-install rebuilds, ingested by the runner from credential-free actor journals. Read-only on every platform.",
    read_projections: &[
        ProjectionSpec { key: "offset", values: "rebuilds skipped in newest-first order (default 0)" },
        ProjectionSpec { key: "limit", values: "rebuilds per page, 1–199 (default 25)" },
    ],
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const REBUILD_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::Rebuild,
    uri_template: "cairn://rebuilds/{id}",
    name: "Rebuild",
    description: "One rebuild's ingested phases, facts, outcome and named ingestion faults. Read-only; journal emission alone does not certify success.",
    read_projections: NO_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const REPORTERS_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::Reporters,
    uri_template: "cairn://reporters",
    name: "Reporters",
    description: "The machine notice senders that wake threads in their own name rather than the operator's. Read-only.",
    read_projections: NO_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const REPORTER_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::Reporter,
    uri_template: "cairn://reporters/{name}",
    name: "Reporter",
    description: "One machine notice sender: what it reports and the address a thread mutes it by. Read-only.",
    read_projections: NO_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const PACKS_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::Packs,
        uri_template: "cairn://packs",
        name: "Resource packs",
        description: "Installable resource packs — everything the app ships plus everything installed, with per-pack state, contents, and user-modified items",
        read_projections: &[ProjectionSpec {
            key: "state",
            values: "installed | available (default: every pack)",
        }],
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[MutationSpec {
            mode: ChangeMode::Create,
            required: &[PACK_PATH],
            optional: &[],
            label: "import and install a local Agent Plugin directory",
            example: "write({changes:[{target:\"cairn://packs\",mode:\"create\",payload:{path:\"/path/to/plugin\"}}]})",
        }],
    };

pub(crate) const PACK_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::Pack,
        uri_template: "cairn://packs/{pack_id}",
        name: "Resource pack",
        description: "One pack: its manifest, install state, per-item state, and any not-ready MCP servers",
        read_projections: NO_PROJECTIONS,
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[
            MutationSpec {
                mode: ChangeMode::Patch,
                required: &[PACK_ACTION],
                optional: &[PACK_PATH, PACK_ITEM_KIND, PACK_ITEM_ID],
                label: "install, update, restore, or export pack",
                example: "write({changes:[{target:\"cairn://packs/ID\",mode:\"patch\",payload:{action:\"install\"}}]})",
            },
            MutationSpec {
                mode: ChangeMode::Delete,
                required: &[],
                optional: &[],
                label: "uninstall pack (removes pack-owned items; keeps your edited ones)",
                example: "write({changes:[{target:\"cairn://packs/ID\",mode:\"delete\"}]})",
            },
        ],
    };

pub(crate) const PACK_ITEM_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::PackItem,
        uri_template: "cairn://packs/{pack_id}/{kind}/{name}",
        name: "Pack item",
        description: "One pack's own version of a library item (`kind` is agents, recipes, skills, responses, routes or workflows), whether or not a nearer layer shadows it, with a line naming what wins resolution when something does. Launches and configs accept the same address to pin that version",
        read_projections: NO_PROJECTIONS,
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: NO_MUTATIONS,
    };

pub(crate) const SKILLS_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::Skills,
        uri_template: "cairn://skills",
        name: "Skills",
        description: "Workspace and current-project skills with canonical URI links",
        read_projections: NO_PROJECTIONS,
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[MutationSpec {
            mode: ChangeMode::Create,
            required: &[SKILL_NAME, DESCRIPTION, SKILL_PROMPT],
            optional: &[SKILL_ALLOWED_TOOLS, SKILL_SOURCE_ISSUE],
            label: "create skill",
            example: "write({changes:[{target:\"cairn://skills\",mode:\"create\",payload:{name:\"...\",description:\"...\",prompt:\"...\"}}]})",
        }],
    };

pub(crate) const SKILL_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::Skill,
        uri_template: "cairn://skills/{skill_id}",
        name: "Skill",
        description: "Skill SKILL.md content, plus references/scripts/assets package links",
        read_projections: NO_PROJECTIONS,
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[
            MutationSpec {
                mode: ChangeMode::Patch,
                required: &[],
                optional: &[
                    SKILL_NAME,
                    DESCRIPTION,
                    SKILL_PROMPT,
                    SKILL_APPEND_TO_PROMPT,
                    SKILL_REPLACE_SECTION,
                    SKILL_ALLOWED_TOOLS,
                    SKILL_SOURCE_ISSUE,
                ],
                label: "patch skill",
                example: "write({changes:[{target:\"cairn://skills/ID\",mode:\"patch\",payload:{description:\"...\"}}]})",
            },
            MutationSpec {
                mode: ChangeMode::Delete,
                required: &[],
                optional: &[KeySpec::new("reason", KeyType::Str, "why it was removed")],
                label: "delete skill",
                example: "write({changes:[{target:\"cairn://skills/ID\",mode:\"delete\"}]})",
            },
        ],
    };

pub(crate) const PROJECT_SKILLS_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::ProjectSkills,
        uri_template: "cairn://p/{project}/skills",
        name: "Project skills",
        description: "Skills available in a project's context (workspace + project)",
        read_projections: NO_PROJECTIONS,
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[MutationSpec {
            mode: ChangeMode::Create,
            required: &[SKILL_NAME, DESCRIPTION, SKILL_PROMPT],
            optional: &[SKILL_ALLOWED_TOOLS, SKILL_SOURCE_ISSUE],
            label: "create skill",
            example: "write({changes:[{target:\"cairn://p/PROJECT/skills\",mode:\"create\",payload:{name:\"...\",description:\"...\",prompt:\"...\"}}]})",
        }],
    };

pub(crate) const PROJECT_SKILL_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::ProjectSkill,
        uri_template: "cairn://p/{project}/skills/{skill_id}",
        name: "Project skill",
        description: "Project-scoped skill SKILL.md content and package files",
        read_projections: NO_PROJECTIONS,
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[
            MutationSpec {
                mode: ChangeMode::Patch,
                required: &[],
                optional: &[
                    SKILL_NAME,
                    DESCRIPTION,
                    SKILL_PROMPT,
                    SKILL_APPEND_TO_PROMPT,
                    SKILL_REPLACE_SECTION,
                    SKILL_ALLOWED_TOOLS,
                    SKILL_SOURCE_ISSUE,
                ],
                label: "patch skill",
                example: "write({changes:[{target:\"cairn://p/PROJECT/skills/ID\",mode:\"patch\",payload:{description:\"...\"}}]})",
            },
            MutationSpec {
                mode: ChangeMode::Delete,
                required: &[],
                optional: &[KeySpec::new("reason", KeyType::Str, "why it was removed")],
                label: "delete skill",
                example: "write({changes:[{target:\"cairn://p/PROJECT/skills/ID\",mode:\"delete\"}]})",
            },
        ],
    };

pub(crate) const PROJECT_REFERENCES_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::ProjectReferences,
        uri_template: "cairn://p/{project}/references",
        name: "Project references",
        description: "Project-scoped external git repos and local directories configured in .cairn/config.yaml, with resolved status and member URI links",
        read_projections: NO_PROJECTIONS,
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[MutationSpec {
            mode: ChangeMode::Create,
            required: &[REFERENCE_NAME],
            optional: &[REFERENCE_GIT, REFERENCE_PATH, DESCRIPTION, REFERENCE_BRANCH],
            label: "create project reference",
            example: "write({changes:[{target:\"cairn://p/PROJECT/references\",mode:\"create\",payload:{name:\"openpnp\",git:\"https://github.com/openpnp/openpnp.git\",description:\"OpenPnP source\"}}]})",
        }],
    };

pub(crate) const PROJECT_REFERENCE_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::ProjectReference,
        uri_template: "cairn://p/{project}/references/{name}",
        name: "Project reference",
        description: "A single project reference; patch editable source fields or delete it from project config without deleting the global clone. When switching between path and git sources, send null for the old source field so exactly one of git/path remains set.",
        read_projections: NO_PROJECTIONS,
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[
            MutationSpec {
                mode: ChangeMode::Patch,
                required: &[],
                optional: &[REFERENCE_GIT, REFERENCE_PATH, DESCRIPTION, REFERENCE_BRANCH, REFERENCE_REFRESH],
                label: "patch project reference",
                example: "write({changes:[{target:\"cairn://p/PROJECT/references/openpnp\",mode:\"patch\",payload:{description:\"Updated description\"}}]})",
            },
            MutationSpec {
                mode: ChangeMode::Delete,
                required: &[],
                optional: &[],
                label: "delete project reference",
                example: "write({changes:[{target:\"cairn://p/PROJECT/references/openpnp\",mode:\"delete\"}]})",
            },
        ],
    };

pub(crate) const LABELS_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::Labels,
        uri_template: "cairn://labels",
        name: "Labels",
        description: "Workspace label vocabulary with canonical URI links and issue usage counts",
        read_projections: NO_PROJECTIONS,
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[MutationSpec {
            mode: ChangeMode::Create,
            required: &[LABEL_NAME],
            optional: &[LABEL_COLOR],
            label: "create label",
            example: "write({changes:[{target:\"cairn://labels\",mode:\"create\",payload:{name:\"Needs Review\",color:\"#6B8F71\"}}]})",
        }],
    };

pub(crate) const LABEL_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::Label,
        uri_template: "cairn://labels/{label_id}",
        name: "Label",
        description: "A single workspace label; deleting it detaches it from all issues",
        read_projections: NO_PROJECTIONS,
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[
            MutationSpec {
                mode: ChangeMode::Patch,
                required: &[],
                optional: &[LABEL_NAME, LABEL_COLOR],
                label: "patch label",
                example: "write({changes:[{target:\"cairn://labels/needs-review\",mode:\"patch\",payload:{name:\"Reviewed\"}}]})",
            },
            MutationSpec {
                mode: ChangeMode::Delete,
                required: &[],
                optional: &[],
                label: "delete label",
                example: "write({changes:[{target:\"cairn://labels/needs-review\",mode:\"delete\"}]})",
            },
        ],
    };

pub(crate) const NODE_SYMBOLS_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::NodeSymbols,
        uri_template: "cairn://p/{project}/{number}/{exec}/{node}/symbols",
        name: "Node Symbols",
        description: "Structural code navigation over this node's worktree via the in-process ast-grep engine. Append a symbol (`/build_widget`) and pick an op with `?op=` (definition|references|callers|implementations); an absent op returns an overview (definition site, signature, and reference count). Scope with `?in=<glob>`. No language server, no index — files are parsed on demand.",
        read_projections: SYMBOLS_PROJECTIONS,
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: NO_MUTATIONS,
    };

pub(crate) const PROJECT_SYMBOLS_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::ProjectSymbols,
        uri_template: "cairn://p/{project}/symbols",
        name: "Project Symbols",
        description: "Structural code navigation over the project's main checkout — the node-less fallback to the node-scoped symbols resource. Same ops and projections; append a symbol and pick an op with `?op=`.",
        read_projections: SYMBOLS_PROJECTIONS,
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: NO_MUTATIONS,
    };

pub(crate) const NODE_MEMORIES_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::NodeMemories,
        uri_template: "cairn://p/{project}/{number}/{exec}/{node}/memories",
        name: "Node memories",
        description: "Draft intake ledger entries captured by a node; append creates a draft",
        read_projections: NO_PROJECTIONS,
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[MutationSpec {
            mode: ChangeMode::Append,
            required: &[CONTENT],
            optional: &[MEMORY_NAME, MEMORY_SCOPE],
            label: "append node memory",
            example: "write({changes:[{target:\"cairn:~/memories\",mode:\"append\",payload:{content:\"...\"}}]})",
        }],
    };

pub(crate) const NODE_MEMORY_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::NodeMemory,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/memories/{memory_seq}",
    name: "Node memory",
    description: "A single node-captured draft/pending intake ledger entry",
    read_projections: NO_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[
        MutationSpec {
            mode: ChangeMode::Patch,
            required: &[],
            optional: &[CONTENT, MEMORY_STATUS],
            label: "patch node memory",
            example: r#"write({changes:[{target:"cairn:~/memories/1",mode:"patch",payload:{content:"...",status:"draft"}}]})"#,
        },
        MutationSpec {
            mode: ChangeMode::Patch,
            required: &[MEMORY_ACTION, MEMORY_REASON],
            optional: &[MEMORY_NEW_SCOPE],
            label: "triage node memory",
            example: r#"write({changes:[{target:"cairn:~/memories/1",mode:"patch",payload:{action:"promote",reason:"..."}}]})"#,
        },
        MutationSpec {
            mode: ChangeMode::Delete,
            required: &[],
            optional: &[],
            label: "delete node memory",
            example: r#"write({changes:[{target:"cairn:~/memories/1",mode:"delete"}]})"#,
        },
    ],
};

pub(crate) const NODE_ERAS_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::NodeEras,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/eras",
    name: "Thread eras",
    description: "Persisted era summaries for a thread session, newest first — sequence, turn range, written summary, resolved children, and a live-derived .../chat range URI. Read-only: an era is minted and summarized at thread-compaction fold time, never composed here.",
    read_projections: &[
        ProjectionSpec {
            key: "limit",
            values: "max eras returned (default 50, max 200)",
        },
        ProjectionSpec {
            key: "offset",
            values: "pagination offset, newest-first (default 0)",
        },
    ],
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const NODE_ERA_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::NodeEra,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/eras/{era_seq}",
    name: "Thread era",
    description: "A single persisted era: its full written summary, the children its span resolved (with issue URIs), and a live-derived .../chat range URI. Read-only.",
    read_projections: NO_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};
