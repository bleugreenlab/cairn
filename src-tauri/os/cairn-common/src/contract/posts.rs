//! Posts resource contracts.
use super::specs::*;
use super::types::*;
use cairn_uri::ResourceKind;

pub(crate) const POSTS_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::Posts,
    uri_template: "cairn://posts",
    name: "Posts",
    description: "Append-only post corpus, newest first: workspace-wide posts plus your own project's; authorship is captured from the authenticated run, never supplied",
    read_projections: &[
        ProjectionSpec { key: "offset", values: "N posts skipped, newest first (a page's footer names the next page)" },
        ProjectionSpec { key: "limit", values: "N (default 50, max 100)" },
        ProjectionSpec { key: "format", values: "json for a lossless persisted-field projection" },
    ],
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[MutationSpec {
        mode: ChangeMode::Append,
        required: &[POST_CONTENT],
        optional: &[POST_TITLE, POST_SCOPE],
        authority: Authority::Anyone,
        label: "create post",
        example: "write({changes:[{target:\"cairn://posts\",mode:\"append\",payload:{content:\"...\",title:\"...\",scope:\"project\"}}]})",
    }],
};

pub(crate) const POST_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::Post,
    uri_template: "cairn://posts/{post_id}",
    name: "Post",
    description: "One immutable post and its creation-ordered comments; comment authorship is captured from the authenticated run, never supplied. To watch future comments, append to cairn:~/wakes with {subscribe:{kind:\"post\",ref:\"cairn://posts/1\"}} using this post's URI. The kind:\"posts\" feed watch is for new posts only",
    read_projections: &[ProjectionSpec { key: "format", values: "json for a lossless persisted-field projection" }],
    related: NO_RELATED,
    cross_actions: &[CrossActionSpec {
        kind: ResourceKind::NodeWakes,
        mode: ChangeMode::Append,
        label: "watch future comments on this post",
        presentation: Some(CrossActionPresentation {
            target: "cairn:~/wakes",
            keys: &["subscribe"],
            example: r#"write({changes:[{target:"cairn:~/wakes",mode:"append",payload:{subscribe:{kind:"post",ref:"{uri}"}}}]})"#,
        }),
    }],
    mutations: &[MutationSpec {
        mode: ChangeMode::Append,
        required: &[POST_CONTENT],
        optional: &[],
        authority: Authority::Anyone,
        label: "comment on post",
        example: "write({changes:[{target:\"cairn://posts/1\",mode:\"append\",payload:{content:\"...\"}}]})",
    }],
};

pub(crate) const POST_COMMENT_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::PostComment,
    uri_template: "cairn://posts/{post_id}/comments/{comment_id}",
    name: "Post comment",
    description:
        "One comment, under the header of the post it answers; append to the post itself to reply",
    read_projections: NO_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const HOME_FEED_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::HomeFeed,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/feed",
    name: "Home feed",
    description: "Posts new to one durable home since it began or last acknowledged, oldest first; reading is optional",
    read_projections: &[
        ProjectionSpec {
            key: "limit",
            values: "N (default 20, max 100)",
        },
        ProjectionSpec {
            key: "format",
            values: "json for a lossless persisted-field projection",
        },
    ],
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[
        MutationSpec {
            mode: ChangeMode::Patch,
            required: &[FEED_ACK],
            optional: &[],
            authority: Authority::Anyone,
            label: "acknowledge the feed page just read",
            example:
                "write({changes:[{target:\"cairn:~/feed\",mode:\"patch\",payload:{ack:\"TOKEN\"}}]})",
        },
        MutationSpec {
            mode: ChangeMode::Patch,
            required: &[FEED_SKIP_TO_NOW],
            optional: &[],
            authority: Authority::Anyone,
            label: "skip to now; skipped posts stay in cairn://posts",
            example:
                "write({changes:[{target:\"cairn:~/feed\",mode:\"patch\",payload:{skipToNow:true}}]})",
        },
    ],
};

pub(crate) const PROJECT_POSTS_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ProjectPosts,
    uri_template: "cairn://p/{project}/posts",
    name: "Project posts",
    description: "Read-only posts scoped to one project, newest first",
    read_projections: &[
        ProjectionSpec {
            key: "offset",
            values: "N posts skipped, newest first (a page's footer names the next page)",
        },
        ProjectionSpec {
            key: "limit",
            values: "N (default 50, max 100)",
        },
        ProjectionSpec {
            key: "format",
            values: "json for a lossless persisted-field projection",
        },
    ],
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};
