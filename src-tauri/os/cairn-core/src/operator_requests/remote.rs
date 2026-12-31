use super::*;
use cairn_common::identity::Address;
use cairn_common::protocol::DispatchOrigin;
use cairn_common::secret_slot::{SecretSlotBinding, SecretSlotFacts, SlotField};
use cairn_db::storage::upstream_contribution_open as drafts;
use serde::Serialize;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteRequestCard {
    id: String,
    uri: String,
    project_id: String,
    title: String,
    kind: RequestKind,
    state: RequestState,
    revision: i64,
    answer_on_desktop: bool,
    facts: Option<RemoteRequestFacts>,
    contribution: Option<RemoteContribution>,
    #[serde(skip_serializing_if = "Option::is_none")]
    secret: Option<RemoteSecret>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    chained: Vec<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct RemoteSecret {
    name: String,
    label: String,
    description: Option<String>,
    fields: Vec<SlotField>,
    binding: SecretSlotBinding,
    replace: bool,
}

#[derive(Serialize)]
struct RemoteRequestFacts {
    version: i64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct RemoteContribution {
    act: ContributionAct,
    upstream_full_name: Option<String>,
    title: Option<String>,
    pr_number: Option<i64>,
    fields: Vec<RemoteField>,
    stack: Option<RemoteStack>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct RemoteField {
    name: String,
    required: bool,
    text: Option<String>,
    redacted: bool,
    device_id: Option<String>,
    device_label: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct RemoteStack {
    depends_on: i64,
    choice: Option<StackChoice>,
    offers_choice: bool,
    device_id: Option<String>,
    device_label: Option<String>,
}

fn require_remote_reader(origin: &DispatchOrigin) -> Result<(), String> {
    match origin {
        DispatchOrigin::EnrolledRemoteClient { principal, .. }
            if matches!(principal.as_ref(), PrincipalRef::Machine { .. }) =>
        {
            Ok(())
        }
        _ => Err("This projection requires an enrolled device".into()),
    }
}

// WHY: a chained card's origin is its parent request, which names no project. Its owner is the one
// Cairn copied from the parent, so the owner alone decides.
fn stored_project_key(request: &OperatorRequest) -> Option<String> {
    let mut owner: Option<String> = None;
    for requester in &request.requesters {
        let origin = parse_uri(&requester.origin_uri)?;
        let chained = matches!(origin, CairnResource::Request { .. });
        let origin = (!chained).then_some(origin);
        for resource in origin.into_iter().chain([parse_uri(&requester.owner_uri)?]) {
            if !matches!(resource, CairnResource::Issue { .. })
                && cairn_uri::thread_root(&resource).is_none()
            {
                return None;
            }
            let key = resource.project()?.to_ascii_lowercase();
            if owner.as_ref().is_some_and(|prior| prior != &key) {
                return None;
            }
            owner = Some(key);
        }
    }
    owner
}

async fn project_for_card(
    orch: &Orchestrator,
    request: &OperatorRequest,
) -> Result<Option<String>, String> {
    let Some(key) = stored_project_key(request) else {
        return Ok(None);
    };
    let project = orch
        .db
        .local
        .query_text(
            "SELECT id FROM projects WHERE key = ?1 COLLATE NOCASE AND is_workspace = 0",
            (key,),
        )
        .await
        .map_err(|error| error.to_string())?;
    if let Some(project) = &project {
        if request.kind == RequestKind::UpstreamContribution
            && !crate::models::contribution_filing::decode(request.target.as_deref())
                .is_ok_and(|filing| &filing.project_id == project)
        {
            return Ok(None);
        }
    }
    Ok(project)
}

pub async fn remote_project_for_request(
    orch: &Orchestrator,
    id: &str,
) -> Result<Option<String>, String> {
    match lookup(orch, id).await? {
        Some(request) => project_for_card(orch, &request).await,
        None => Ok(None),
    }
}

pub async fn list(
    orch: &Orchestrator,
    origin: &DispatchOrigin,
    project_id: &str,
    filter: RequestFilter,
    limit: usize,
) -> Result<Vec<RemoteRequestCard>, String> {
    require_remote_reader(origin)?;
    let key = orch
        .db
        .local
        .query_text(
            "SELECT lower(key) FROM projects WHERE id = ?1 AND is_workspace = 0",
            (project_id.to_owned(),),
        )
        .await
        .map_err(|error| error.to_string())?
        .ok_or("This project is not registered")?;
    let requests = store::list_project_requests(
        &orch.db.local,
        crate::authorization::WORKSPACE_ID,
        &key,
        &filter,
        limit,
    )
    .await
    .map_err(|error| error.to_string())?;
    let mut cards = Vec::with_capacity(requests.len());
    for request in requests {
        if stored_project_key(&request).as_deref() == Some(key.as_str())
            && (request.kind != RequestKind::UpstreamContribution
                || crate::models::contribution_filing::decode(request.target.as_deref())
                    .is_ok_and(|filing| filing.project_id == project_id))
        {
            cards.push(project_card(orch, request, project_id.to_owned()).await?);
        }
    }
    Ok(cards)
}

pub async fn get(
    orch: &Orchestrator,
    origin: &DispatchOrigin,
    id: &str,
) -> Result<Option<RemoteRequestCard>, String> {
    require_remote_reader(origin)?;
    let Some(request) = lookup(orch, id).await? else {
        return Ok(None);
    };
    let Some(project_id) = project_for_card(orch, &request).await? else {
        return Ok(None);
    };
    project_card(orch, request, project_id).await.map(Some)
}

pub async fn require_owned(orch: &Orchestrator, request: &OperatorRequest) -> Result<(), String> {
    if project_for_card(orch, request).await?.is_none() {
        return Err("An enrolled device can only change a project-owned request card".into());
    }
    Ok(())
}

fn device_id(appearance: &AppearanceSnapshot) -> Option<String> {
    if appearance.evidence().transport != AppearanceTransport::RemoteClient {
        return None;
    }
    match &appearance.evidence().address {
        Address::Device { enrollment_id } => Some(enrollment_id.clone()),
        _ => None,
    }
}

fn display_text(value: String) -> String {
    static LOCAL_PATH: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r#"(^|[\s`"'<(\[{])(?:~?/|[a-zA-Z]:[/\\]|\\\\)[^\s`"'<>)\]}]+"#)
            .expect("valid local-path redaction")
    });
    let value = scrub_text(value);
    LOCAL_PATH
        .replace_all(&value, "$1[local path]")
        .into_owned()
}

fn display_field(text: &str) -> (String, bool) {
    let shown = display_text(text.to_owned());
    let redacted = shown != text;
    (shown, redacted)
}

pub async fn refuse_redacted_fields(
    orch: &Orchestrator,
    request: &OperatorRequest,
    fields: &[upstream_contribution::FieldInput],
) -> Result<(), String> {
    let canonical = request.member_request_ids.first().unwrap_or(&request.id);
    let supplies = drafts::field_supplies(&orch.db.local, canonical)
        .await
        .map_err(|error| error.to_string())?;
    let current = drafts::newest_fields(&supplies);
    for field in fields {
        if current
            .get(&field.name)
            .is_some_and(|current| display_field(&current.field.text).1)
        {
            return Err(format!(
                "`{}` holds text hidden from enrolled devices, so it is edited only on the \
                 desktop; nothing was saved",
                field.name
            ));
        }
    }
    Ok(())
}

fn repository_name(name: String) -> Option<String> {
    let (owner, repo) = name.split_once('/')?;
    let slug = |word: &str| {
        !word.is_empty()
            && word
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
            && !matches!(word, "." | "..")
    };
    (slug(owner) && slug(repo)).then_some(name)
}

async fn project_card(
    orch: &Orchestrator,
    request: OperatorRequest,
    project_id: String,
) -> Result<RemoteRequestCard, String> {
    let title = match request.kind {
        RequestKind::Rebuild => "Rebuild",
        RequestKind::LiftDrain => "Lift executor drain",
        RequestKind::FencedCommand => "Run a fenced command",
        RequestKind::SecretSlot => "Supply a secret",
        RequestKind::UpstreamContribution => "Upstream contribution",
        RequestKind::CreateThread => "Create a thread",
        RequestKind::SearchUpgrade => "Upgrade search",
        RequestKind::Grant => "Grant access",
        RequestKind::CreateBucket => "Create a bucket",
        RequestKind::SettingsChange => "Change settings",
        RequestKind::ProjectPreferences => "Change agent preferences",
    }
    .to_owned();
    let is_contribution = request.kind == RequestKind::UpstreamContribution;
    let facts = request.facts.as_ref().map(|facts| RemoteRequestFacts {
        version: facts.version,
    });
    let desktop_only = match request.kind {
        RequestKind::SettingsChange => super::settings_change::draft(request.target.as_deref())
            .is_ok_and(|draft| {
                draft.section == cairn_uri::SettingsSection::Accounts
                    || !draft.secret_slots.is_empty()
            }),
        _ => false,
    };
    let secret = secret(&request);
    let chained = request
        .chains
        .iter()
        .filter_map(|link| link.child_request_uri.clone())
        .collect();
    let contribution = if is_contribution {
        contribution(orch, &request).await?
    } else {
        None
    };
    Ok(RemoteRequestCard {
        id: request.id,
        uri: request.uri,
        project_id,
        title,
        kind: request.kind,
        state: request.state,
        revision: request.revision,
        answer_on_desktop: desktop_only,
        facts,
        contribution,
        secret,
        chained,
    })
}

fn secret(request: &OperatorRequest) -> Option<RemoteSecret> {
    if request.kind != RequestKind::SecretSlot {
        return None;
    }
    let facts: SecretSlotFacts = serde_json::from_value(actor_facts(request)?.document).ok()?;
    let spec = facts.spec;
    Some(RemoteSecret {
        name: spec.name,
        label: display_text(spec.label),
        description: spec.description.map(display_text),
        fields: spec
            .fields
            .into_iter()
            .map(|field| SlotField {
                label: display_text(field.label),
                ..field
            })
            .collect(),
        binding: SecretSlotBinding {
            scope: spec.scope,
            consumer: spec.consumer,
            audience: spec.audience,
        },
        replace: facts.replace,
    })
}

fn actor_facts(request: &OperatorRequest) -> Option<ActorFacts> {
    let facts = request.facts.as_ref()?;
    serde_json::from_value(facts.document.clone()).ok()
}

pub fn displayed_fields(request: &OperatorRequest) -> Vec<(String, bool)> {
    let Some(facts) = actor_facts(request) else {
        return Vec::new();
    };
    #[derive(serde::Deserialize)]
    struct Field {
        name: String,
        required: bool,
    }
    let mut fields = Vec::new();
    if let Some(shown) = facts.document.get("fields").and_then(Value::as_array) {
        for field in shown {
            if let Ok(Field { name, required }) = serde_json::from_value(field.clone()) {
                fields.push((name, required));
            }
        }
    }
    fields
}

async fn contribution(
    orch: &Orchestrator,
    request: &OperatorRequest,
) -> Result<Option<RemoteContribution>, String> {
    let filing = crate::models::contribution_filing::decode(request.target.as_deref())?;
    let Some(facts) = actor_facts(request) else {
        return Ok(None);
    };
    let (repo, title, pr_number, stack) = if let Some(open) = facts.upstream_contribution_open {
        (open.upstream_full_name, Some(open.title), None, open.stack)
    } else if let Some(act) = facts.upstream_contribution {
        (act.upstream_full_name, act.title, Some(act.pr_number), None)
    } else {
        return Ok(None);
    };
    let canonical = request.member_request_ids.first().unwrap_or(&request.id);
    let mut fields = Vec::new();
    let supplies = drafts::field_supplies(&orch.db.local, canonical)
        .await
        .map_err(|error| error.to_string())?;
    let choice = drafts::stack_choice(&orch.db.local, canonical)
        .await
        .map_err(|error| error.to_string())?;
    let aliases = if supplies.is_empty() && choice.is_none() {
        Default::default()
    } else {
        cairn_core_base::identity::display::principal_aliases(&orch.db.local).await
    };
    let device = |appearance: Option<&AppearanceSnapshot>| {
        let id = appearance.and_then(device_id);
        let label = appearance
            .filter(|_| id.is_some())
            .map(|appearance| display_text(aliases.appearance_label(appearance)));
        (id, label)
    };
    for (name, required) in displayed_fields(request) {
        let supplied = supplies.iter().rev().find_map(|supply| {
            supply
                .fields
                .iter()
                .rev()
                .find(|field| field.name == name)
                .map(|field| (field, supply))
        });
        let appearance = supplied.and_then(|(_, supply)| {
            serde_json::from_str::<AppearanceSnapshot>(&supply.appearance_json).ok()
        });
        let (device_id, device_label) = device(appearance.as_ref());
        let (text, redacted) = supplied
            .map(|(field, _)| display_field(&field.text))
            .map_or((None, false), |(text, redacted)| (Some(text), redacted));
        fields.push(RemoteField {
            name,
            required,
            text,
            redacted,
            device_id,
            device_label,
        });
    }
    let (device_id, device_label) = device(
        choice
            .as_ref()
            .and_then(|record| record.appearance.as_ref()),
    );
    let stack = stack.map(|stack| RemoteStack {
        depends_on: stack.depends_on,
        choice: choice.as_ref().map(|record| record.choice).or(stack.choice),
        offers_choice: stack.offers_choice(),
        device_id,
        device_label,
    });
    Ok(Some(RemoteContribution {
        act: filing.act,
        upstream_full_name: repository_name(repo),
        title: title.map(display_text),
        pr_number,
        fields,
        stack,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn contribution_prose_hides_local_paths_but_keeps_web_links() {
        assert_eq!(
            display_text(
                r#"See /Users/alice/repo, C:\Users\alice\repo and https://example.test/1"#.into()
            ),
            "See [local path] [local path] and https://example.test/1"
        );
    }

    #[test]
    fn a_field_is_redacted_exactly_when_its_shown_text_differs() {
        for (text, shown, redacted) in [
            (
                "See https://example.test/1",
                "See https://example.test/1",
                false,
            ),
            (
                "Shows [local path] literally",
                "Shows [local path] literally",
                false,
            ),
            (
                "Adds the `/settings` route",
                "Adds the `[local path]` route",
                true,
            ),
        ] {
            assert_eq!(display_field(text), (shown.to_owned(), redacted));
        }
    }
}
