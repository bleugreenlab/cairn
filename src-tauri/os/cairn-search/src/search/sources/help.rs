use std::hash::{Hash, Hasher};

use cairn_common::contract::contract_for;
use cairn_db::storage::{queue_external, ExternalDoc, ExternalEntry, ExternalOp, ExternalSource};
use cairn_uri::ResourceKind;

use cairn_core::internal::resource_support::affordance::{
    is_shared_read_filter, shared_read_filters,
};
use cairn_core::models::SearchContentType;
use cairn_core_base::storage::{DbResult, LocalDb};

pub const SOURCE: &str = "help";

const SCOPE: &str = "";

pub struct HelpPages;

pub fn documents() -> Vec<ExternalDoc> {
    let general = ExternalDoc {
        content_type: SearchContentType::Help,
        key: String::new(),
        title: "Cairn help: the read catalog and mutation reference".to_string(),
        body: format!(
            "{}\n\nRead filters on every resource:\n{}",
            cairn_core::system_prompt::cairn_help(),
            shared_read_filters()
        ),
        created_at: 0,
    };
    std::iter::once(general)
        .chain(
            ResourceKind::ALL
                .iter()
                .filter_map(|kind| kind_document(*kind)),
        )
        .collect()
}

fn kind_document(kind: ResourceKind) -> Option<ExternalDoc> {
    let contract = contract_for(kind)?;
    let mut body = format!("{}\n{}\n", contract.uri_template, contract.description);
    for projection in contract.read_projections {
        if !is_shared_read_filter(projection.key) {
            body.push_str(&format!("{}= {}\n", projection.key, projection.values));
        }
    }
    for mutation in contract.mutations {
        body.push_str(&format!(
            "{} ({}): {}\n",
            mutation.label,
            mutation.mode.as_str(),
            mutation.accepted_keys_display().unwrap_or_default()
        ));
    }
    for related in contract.related {
        let address = contract_for(related.kind)
            .map(|related| related.uri_template)
            .unwrap_or_default();
        body.push_str(&format!("related: {} {address}\n", related.label));
    }
    for action in contract.cross_actions {
        body.push_str(&format!(
            "action: {} ({})\n",
            action.label,
            action.mode.as_str()
        ));
    }
    Some(ExternalDoc {
        content_type: SearchContentType::Help,
        key: kind.slug(),
        title: format!("{} {}", contract.name, contract.uri_template),
        body,
        created_at: 0,
    })
}

pub fn stamp() -> String {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    for document in documents() {
        document.key.hash(&mut hasher);
        document.title.hash(&mut hasher);
        document.body.hash(&mut hasher);
    }
    format!("{:016x}", hasher.finish())
}

#[doc(hidden)]
pub async fn sweep(db: &LocalDb) -> DbResult<()> {
    let current = stamp();
    if super::cursor(db, SOURCE, SCOPE).await?.as_deref() == Some(current.as_str()) {
        return Ok(());
    }
    queue_external(
        db,
        vec![ExternalEntry {
            source_table: SOURCE,
            content_type: SearchContentType::Help,
            source_id: SCOPE.to_string(),
            op: ExternalOp::Resync,
        }],
    )
    .await?;
    super::set_cursor(db, SOURCE, SCOPE, &current).await
}

#[async_trait::async_trait]
impl ExternalSource for HelpPages {
    fn source_table(&self) -> &'static str {
        SOURCE
    }

    fn content_types(&self) -> &'static [SearchContentType] {
        &[SearchContentType::Help]
    }

    async fn scopes(&self, _db: &LocalDb) -> DbResult<Vec<String>> {
        Ok(vec![SCOPE.to_string()])
    }

    async fn documents(
        &self,
        _db: &LocalDb,
        scope: &str,
        keys: Option<&[String]>,
    ) -> DbResult<Vec<ExternalDoc>> {
        if scope != SCOPE {
            return Ok(Vec::new());
        }
        Ok(documents()
            .into_iter()
            .filter(|document| keys.is_none_or(|keys| keys.contains(&document.key)))
            .collect())
    }
}
