use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::allotment::AllotmentEntry;

pub const AGENT_PINS_FILE: &str = "agent-pins.yaml";
pub(crate) static LIBRARY_PIN_WRITES: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentPin {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub icon: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub models: Option<Vec<AllotmentEntry>>,
    // WHY: the retired `tier` and `backend` keys stay so old pin documents
    // still parse under deny_unknown_fields; the next save drops them.
    #[serde(default, skip_serializing)]
    pub tier: Option<String>,
    #[serde(default, skip_serializing)]
    pub backend: Option<String>,
}

impl AgentPin {
    pub fn is_empty(&self) -> bool {
        self.icon.is_none() && self.models.is_none()
    }

    fn migrated(mut self) -> Self {
        let tier = self.tier.take();
        self.backend = None;
        if self.models.is_none() {
            self.models = tier
                .as_deref()
                .map(str::trim)
                .filter(|tier| !tier.is_empty() && !tier.contains('/'))
                .map(|tier| vec![AllotmentEntry::Pool(tier.to_string())]);
        }
        self
    }

    pub fn apply(&self, agent: &mut crate::agents::FileAgent) {
        if let Some(icon) = &self.icon {
            agent.icon = Some(icon.clone());
        }
        if let Some(models) = &self.models {
            agent.models = models.clone();
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentPins {
    #[serde(default)]
    pub agents: BTreeMap<String, AgentPin>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub addons: BTreeMap<String, AddonPin>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AddonPin {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub models: Option<Vec<AllotmentEntry>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delegate_models: Option<Vec<AllotmentEntry>>,
}

impl AddonPin {
    pub(crate) fn normalize(&mut self) {
        for slot in [&mut self.models, &mut self.delegate_models] {
            if slot.as_ref().is_some_and(Vec::is_empty) {
                *slot = None;
            }
        }
    }

    pub fn is_empty(&self) -> bool {
        self.models.is_none() && self.delegate_models.is_none()
    }
}

impl AgentPins {
    pub fn get(&self, agent_id: &str) -> Option<&AgentPin> {
        self.agents.get(agent_id)
    }

    pub fn set(&mut self, agent_id: &str, pin: AgentPin) {
        if pin.is_empty() {
            self.agents.remove(agent_id);
        } else {
            self.agents.insert(agent_id.to_string(), pin);
        }
    }
}

pub fn pins_path(config_dir: &Path) -> PathBuf {
    config_dir.join(AGENT_PINS_FILE)
}

pub fn load_pins(config_dir: &Path) -> AgentPins {
    let path = pins_path(config_dir);
    let Ok(text) = std::fs::read_to_string(&path) else {
        return AgentPins::default();
    };
    match serde_yaml::from_str::<Option<AgentPins>>(&text) {
        Ok(pins) => {
            let mut pins = pins.unwrap_or_default();
            pins.agents = pins
                .agents
                .into_iter()
                .map(|(id, pin)| (id, pin.migrated()))
                .filter(|(_, pin)| !pin.is_empty())
                .collect();
            pins.addons.retain(|_, pin| {
                pin.normalize();
                !pin.is_empty()
            });
            pins
        }
        Err(error) => {
            log::warn!("Ignoring unreadable agent pins at {path:?}: {error}");
            AgentPins::default()
        }
    }
}

// WHY: an emptied document is written rather than deleted, so the commit that
// follows always has a path to stage.
pub fn save_pins(config_dir: &Path, pins: &AgentPins) -> Result<PathBuf, String> {
    let path = pins_path(config_dir);
    let body = serde_yaml::to_string(pins)
        .map_err(|error| format!("Failed to serialize agent pins: {error}"))?;
    let text = format!(
        "# Overrides for agents and addons shipped by packs. They apply over the definition,\n\
         # so the pack keeps updating it. Edit pins in Cairn to change them.\n{body}"
    );
    std::fs::write(&path, text).map_err(|error| format!("Failed to write {path:?}: {error}"))?;
    Ok(path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pins_round_trip_and_empty_entries_disappear() {
        let temp = tempfile::tempdir().unwrap();
        assert_eq!(load_pins(temp.path()), AgentPins::default());

        let mut pins = AgentPins::default();
        pins.set(
            "build",
            AgentPin {
                icon: Some("hammer".into()),
                models: Some(vec![AllotmentEntry::Pool("lg".into())]),
                ..AgentPin::default()
            },
        );
        pins.set("explore", AgentPin::default());
        save_pins(temp.path(), &pins).unwrap();

        let read = load_pins(temp.path());
        assert_eq!(read, pins);
        assert!(read.get("explore").is_none());
    }

    #[test]
    fn legacy_tier_and_backend_pins_still_load() {
        let temp = tempfile::tempdir().unwrap();
        std::fs::write(
            pins_path(temp.path()),
            "agents:\n  build:\n    backend: codex\n    icon: hammer\n    tier: lg\n  explore:\n    backend: codex\n",
        )
        .unwrap();
        let pins = load_pins(temp.path());
        let build = pins.get("build").unwrap();
        assert_eq!(build.icon.as_deref(), Some("hammer"));
        assert_eq!(build.models, Some(vec![AllotmentEntry::Pool("lg".into())]));
        assert!(pins.get("explore").is_none());

        save_pins(temp.path(), &pins).unwrap();
        assert_eq!(load_pins(temp.path()), pins);
    }

    #[test]
    fn a_malformed_document_pins_nothing() {
        let temp = tempfile::tempdir().unwrap();
        std::fs::write(pins_path(temp.path()), "agents: [not, a, map]\n").unwrap();
        assert_eq!(load_pins(temp.path()), AgentPins::default());
    }
}
