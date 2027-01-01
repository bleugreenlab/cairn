use cairn_common::contract::ChangeItem;
use cairn_core::internal::callback::types::{ChangeMode, McpCallbackRequest};
use cairn_core::internal::node_scratch::{
    owner::{self, ScratchOwner},
    put::{decode_mutation, put_checked, PutOptions},
    report,
    snapshot::{self, Entry, Snapshot, SnapshotBody},
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::text_content::{readable_text, ReadableText};
use cairn_core_base::{attachments, routing, run_context, storage::LocalDb};
use cairn_uri::CairnResource;
use std::fmt::Write;
use std::sync::Arc;

const SYNC_NOTE: &str = "This is the last synced head. Files written by a running batch or terminal may not appear until it syncs.";

struct AddressedScratch<'a> {
    db: Arc<LocalDb>,
    owner: ScratchOwner,
    path: &'a [String],
    privileged: bool,
}

async fn resolve<'a>(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    resource: &'a CairnResource,
    writing: bool,
) -> Result<AddressedScratch<'a>, String> {
    let project = resource
        .project()
        .ok_or("Scratch requires an owner project.")?;
    let caller = if request.is_desktop_operator() {
        None
    } else {
        if request.row_write_origin().is_some() || request.speaks_for_no_run() {
            return Err(
                "Scratch access refused: an authenticated agent run or operator is required."
                    .into(),
            );
        }
        let agent = run_context::authenticated_agent(&orch.db, request)
            .await
            .map_err(|error| format!("Scratch access refused: {error}"))?;
        let db = routing::routing_db_for_id(&orch.db, &agent.run_id)
            .await
            .map_err(|error| error.to_string())?;
        let owner = owner::owner_for_job(&db, &agent.job_id)
            .await?
            .ok_or("Scratch access refused: the calling run has no scratch owner.")?;
        Some(owner)
    };
    let db = orch.db.for_project(project).await;
    let project_id = run_context::project_id_by_key(&db, project).await;
    if caller
        .as_ref()
        .is_some_and(|caller| project_id.as_ref().ok() != Some(&caller.project_id))
    {
        return Err(
            "Scratch access refused: scratch cannot be read or written across projects.".into(),
        );
    }
    let project_id = project_id?;
    let (owner, path) = match resource {
        CairnResource::NodeScratch {
            number,
            exec_seq,
            node_id,
            path,
            ..
        } => {
            let job =
                super::common::load_node_job(&db, project, *number, *exec_seq, node_id).await?;
            let owner = owner::owner_for_job(&db, &job.id)
                .await?
                .ok_or("The addressed node has no scratch owner.")?;
            (owner, path.as_slice())
        }
        CairnResource::ThreadScratch { home, path, .. } => {
            let thread = cairn_core_base::threads::address::resolve_thread_home(&db, project, home)
                .await
                .map_err(|error| error.to_string())?
                .ok_or("The addressed thread does not exist.")?;
            (
                ScratchOwner {
                    uri: cairn_uri::build_thread_uri(project, &thread.canonical_home),
                    project_id,
                    thread_id: Some(thread.thread_id),
                    issue_id: None,
                    job_id: String::new(),
                },
                path.as_slice(),
            )
        }
        _ => return Err("Expected a node or thread scratch address.".into()),
    };
    let privileged = caller
        .as_ref()
        .is_none_or(|caller| caller.uri == owner.uri && caller.project_id == owner.project_id);
    if writing && !privileged {
        return Err("Scratch write refused: only its owner, the owner's tasks, and the operator can write here. Use a thread bucket or artifact for a shared handoff.".into());
    }
    Ok(AddressedScratch {
        db,
        owner,
        path,
        privileged,
    })
}

pub(crate) enum PromotionSource {
    Preview { size: u64 },
    Pinned(snapshot::PinnedFile),
}

pub(crate) async fn promotion_source(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    address: &str,
    dry_run: bool,
) -> Result<PromotionSource, String> {
    let resource = super::mutations::resource_for_request(orch, request, address).await?;
    let target = resolve(orch, request, &resource, false).await?;
    if target.path.is_empty() {
        return Err("payload.from must address a scratch file, not the scratch root.".into());
    }
    let path = target.path.join("/");
    if dry_run {
        let size = snapshot::preview_file_size(
            orch,
            &target.db,
            &target.owner,
            path.as_bytes(),
            target.privileged,
        )
        .await?;
        return Ok(PromotionSource::Preview { size });
    }
    snapshot::pin_file(
        orch,
        &target.db,
        &target.owner,
        path.as_bytes(),
        target.privileged,
    )
    .await
    .map(PromotionSource::Pinned)
}

pub(crate) enum Body {
    Text(String),
    File(ReadableText),
    Image { bytes: Vec<u8>, media_type: String },
}

pub(crate) async fn read(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    resource: &CairnResource,
) -> Result<Body, String> {
    let target = resolve(orch, request, resource, false).await?;
    let snapshot = snapshot::read(
        orch,
        &target.db,
        &target.owner,
        target.path,
        target.privileged,
    )
    .await?;
    render(&target, snapshot)
}

fn render(target: &AddressedScratch<'_>, snapshot: Snapshot) -> Result<Body, String> {
    let address = format!("{}/scratch", target.owner.uri);
    let missing = || {
        format!(
            "Scratch path {:?} was not found. {SYNC_NOTE}",
            target.path.join("/")
        )
    };
    let listing = |note: &str| {
        let sequence = snapshot
            .head_seq
            .map_or("none".into(), |seq| seq.to_string());
        format!(
            "# {address}\n\n{} B / {} · head sequence {sequence}\n\n{note}{SYNC_NOTE}\n",
            snapshot.head_bytes,
            report::ceiling(snapshot.ceiling_bytes),
        )
    };
    let body = match snapshot.body {
        SnapshotBody::NeverOpened if target.path.is_empty() => {
            listing("No scratch has been opened yet. ")
        }
        SnapshotBody::OpenEmpty if target.path.is_empty() => listing("Scratch is open and empty. "),
        SnapshotBody::NeverOpened | SnapshotBody::OpenEmpty | SnapshotBody::Missing => {
            return Err(missing())
        }
        SnapshotBody::Listing(entries) => {
            let mut body = listing(if entries.is_empty() {
                "Scratch is empty. "
            } else {
                ""
            });
            body.push('\n');
            for entry in entries {
                render_entry(&mut body, &address, &entry);
            }
            body
        }
        SnapshotBody::File(entry, bytes) => return Ok(render_file(entry, bytes)),
    };
    Ok(Body::Text(body))
}

fn escaped(raw: &[u8]) -> String {
    match std::str::from_utf8(raw) {
        Ok(text) => format!("{text:?}").replace('`', "\\x60"),
        Err(_) => raw
            .iter()
            .flat_map(|&byte| std::ascii::escape_default(byte))
            .map(char::from)
            .collect::<String>()
            .replace('`', "\\x60"),
    }
}

fn render_entry(out: &mut String, address: &str, entry: &Entry) {
    let path = std::str::from_utf8(&entry.path).ok().and_then(|path| {
        let parts: Vec<String> = path.split('/').map(str::to_owned).collect();
        cairn_uri::scratch::validate_segments(&parts).ok()?;
        Some(cairn_uri::bucket::encoded_path(&parts))
    });
    let name = escaped(&entry.path);
    let _ = write!(
        out,
        "- `{name}` · {} B · {:04o}",
        entry.size,
        entry.mode & 0o777
    );
    if entry.private {
        out.push_str(" · private (0600)");
    }
    if entry.is_symlink() {
        out.push_str(" · symlink");
    }
    match path {
        Some(path) => {
            let _ = write!(out, " · [read]({address}/{path})");
        }
        None => out.push_str(" · reachable only through `$TMPDIR`"),
    }
    out.push('\n');
}

fn render_file(entry: Entry, bytes: Option<Vec<u8>>) -> Body {
    let capped = bytes.is_none();
    let mut media_type = "unknown (not measured)".to_owned();
    let mut refusal = String::new();
    if let Some(bytes) = bytes {
        if entry.is_symlink() {
            return Body::Text(format!(
                "Symlink target: `{}` (not followed).",
                escaped(&bytes)
            ));
        }
        media_type = attachments::measure_media_type(&bytes, &String::from_utf8_lossy(&entry.path));
        if media_type.starts_with("image/") {
            return Body::Image { bytes, media_type };
        }
        match readable_text(&bytes) {
            Ok(text) => return Body::File(text),
            Err(reason) => refusal = format!(" Not shown as text: {reason}."),
        }
    }
    let kind = if entry.is_symlink() {
        "Symlink target (not followed)"
    } else {
        "File"
    };
    let cap_note = if capped {
        " Larger than the 4 MiB inline read limit; inspect it through `$TMPDIR`."
    } else {
        ""
    };
    Body::Text(format!(
        "{kind}: {} · media type: {media_type} · object digest: `{}`.{cap_note}{refusal}",
        report::bytes(entry.size),
        entry.digest
    ))
}

pub(crate) async fn mutate(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    resource: &CairnResource,
    item: &ChangeItem,
    dry_run: bool,
) -> Result<String, String> {
    let target = resolve(orch, request, resource, true).await?;
    let existing = owner::synced_head(orch, &target.db, &target.owner).await?;
    let path = target.path.join("/");
    let change = decode_mutation(path.clone(), item.mode, item.payload.as_ref())?;
    let scratch = match existing {
        Some(scratch) => scratch,
        None if dry_run => {
            if matches!(item.mode, ChangeMode::Patch | ChangeMode::Delete) {
                return Err(format!("Scratch file {path:?} does not exist."));
            }
            return Ok(format!("Would write scratch file {path:?}"));
        }
        None => {
            if !cairn_core::internal::callback::delivery::begin_delivery_effect() {
                return Err("The delivery ended before scratch could open.".into());
            }
            owner::open_addressed(orch, &target.db, &target.owner).await?
        }
    };
    let batch = put_checked(
        orch,
        &scratch.id,
        vec![change],
        "write",
        PutOptions {
            atomic: true,
            dry_run,
            expected_head_seq: None,
        },
    )
    .await?;
    batch
        .results
        .into_iter()
        .next()
        .ok_or("Scratch mutation was not attempted.")??;
    let sequence = batch.resulting_head_seq;
    if dry_run {
        Ok(format!(
            "Would update scratch file {path:?} at head sequence {sequence}"
        ))
    } else if item.mode == ChangeMode::Delete {
        Ok(format!(
            "Deleted scratch file {path:?} at head sequence {sequence}"
        ))
    } else {
        Ok(format!(
            "Wrote scratch file {path:?} at head sequence {sequence}"
        ))
    }
}
