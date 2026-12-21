use cairn_common::authorization::SlotConsumer;
use cairn_common::requests::{
    FileOperatorRequest, FiledOperatorRequest, OperatorRequest, RequestKind,
    STORAGE_SETTINGS_RATIONALE,
};
use cairn_common::secret_slot::{valid_slot_name, HttpOrigin, SlotScope};
use cairn_db::storage::requests as store;
use serde_json::json;

use crate::authorization::WORKSPACE_ID;
use crate::operator_requests::OperatorOrigin;
use crate::orchestrator::Orchestrator;

const LAST_SUFFIX: u32 = 20;

#[derive(Debug)]
pub enum SettingsCredential {
    Filled {
        slot_name: String,
    },
    Requested {
        filed: Box<FiledOperatorRequest>,
        slot_name: String,
    },
}

enum Candidate {
    Filled,
    Taken,
    Free,
}

pub async fn request(
    orch: &Orchestrator,
    operator: &OperatorOrigin,
    bucket: &str,
    origin: &str,
) -> Result<SettingsCredential, String> {
    let origin = HttpOrigin::parse(origin)?.to_string();
    let base = slot_base(bucket);
    for suffix in 1..=LAST_SUFFIX {
        let slot_name = if suffix == 1 {
            base.clone()
        } else {
            format!("{base}-{suffix}")
        };
        match candidate(orch, &slot_name, &origin).await? {
            Candidate::Filled => return Ok(SettingsCredential::Filled { slot_name }),
            Candidate::Taken => continue,
            Candidate::Free => {}
        }
        match super::super::file_from_storage_settings(orch, operator, filing(&slot_name, &origin))
            .await
        {
            Ok(filed) if filed.contribution_id.is_empty() => {
                return Ok(SettingsCredential::Filled { slot_name })
            }
            Ok(filed) => {
                return Ok(SettingsCredential::Requested {
                    filed: Box::new(filed),
                    slot_name,
                })
            }
            Err(error) => match candidate(orch, &slot_name, &origin).await? {
                Candidate::Taken => continue,
                _ => return Err(error),
            },
        }
    }
    Err(format!("No free credential name for {bucket}"))
}

pub(crate) fn slot_base(bucket: &str) -> String {
    let kept = format!("s3.{bucket}");
    if valid_slot_name(&format!("{kept}-{LAST_SUFFIX}")) {
        return kept;
    }
    let mut segment: String = bucket
        .chars()
        .map(|c| match c.to_ascii_lowercase() {
            c @ ('a'..='z' | '0'..='9') => c,
            _ => '-',
        })
        .collect();
    if !segment.starts_with(|c: char| c.is_ascii_lowercase()) {
        segment.insert(0, 'b');
    }
    segment.truncate(29);
    while segment.len() > 1 && segment.ends_with('-') {
        segment.pop();
    }
    let name = format!("s3.{segment}");
    if valid_slot_name(&format!("{name}-{LAST_SUFFIX}")) {
        name
    } else {
        "s3.bucket".into()
    }
}

fn filing(name: &str, origin: &str) -> FileOperatorRequest {
    FileOperatorRequest {
        kind: RequestKind::SecretSlot,
        target: Some(json!({
            "slot": {
                "name": name,
                "label": name,
                "scope": "workspace",
                "fields": [
                    {"name": "accessKeyId", "label": "Access key ID"},
                    {"name": "secretAccessKey", "label": "Secret access key"},
                    {"name": "sessionToken", "label": "Session token", "optional": true},
                ],
                "consumer": {"kind": "storage_backend"},
                "audience": origin,
            },
            "rotate": false,
        })),
        act: None,
        draft: None,
        rationale: STORAGE_SETTINGS_RATIONALE.into(),
        waiting: Vec::new(),
        requirements: Default::default(),
    }
}

async fn candidate(orch: &Orchestrator, name: &str, origin: &str) -> Result<Candidate, String> {
    if let Some(filled) = super::filled(orch, &SlotScope::Workspace, name).await? {
        let here = filled.consumer == SlotConsumer::StorageBackend
            && filled.audience.as_ref().map(ToString::to_string).as_deref() == Some(origin);
        return Ok(if here {
            Candidate::Filled
        } else {
            Candidate::Taken
        });
    }
    let key = format!("{}:{}:{name}", super::KIND, SlotScope::Workspace.key());
    let open = store::open_request_for_key(&orch.db.local, WORKSPACE_ID, &key)
        .await
        .map_err(|error| error.to_string())?;
    Ok(match open {
        None => Candidate::Free,
        Some(open) if super::settings_request(&open) && frozen_origin(&open) == Some(origin) => {
            Candidate::Free
        }
        Some(_) => Candidate::Taken,
    })
}

fn frozen_origin(request: &OperatorRequest) -> Option<&str> {
    request
        .requesters
        .iter()
        .find_map(|c| c.normalized_target.pointer("/slot/slot/audience")?.as_str())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_bucket_always_names_a_valid_slot_with_room_for_its_suffixes() {
        for (bucket, expected) in [
            ("cairn", "s3.cairn"),
            ("cairn.archive", "s3.cairn.archive"),
            ("cairn-archive", "s3.cairn-archive"),
            ("Cairn.Archive_2026", "s3.cairn-archive-2026"),
            ("123data", "s3.b123data"),
            ("", "s3.b"),
            (
                "a-bucket-name-that-runs-well-past-thirty-two-characters",
                "s3.a-bucket-name-that-runs-well",
            ),
        ] {
            let base = slot_base(bucket);
            assert_eq!(base, expected, "{bucket}");
            assert!(valid_slot_name(&base), "{base}");
            assert!(valid_slot_name(&format!("{base}-{LAST_SUFFIX}")), "{base}");
        }
    }
}
