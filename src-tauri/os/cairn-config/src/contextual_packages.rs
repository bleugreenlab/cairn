use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ContextualPackageKind {
    Skill,
    Agent,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContextualPackageRef {
    pub kind: ContextualPackageKind,
    pub id: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContextualPackagesConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    bundles: Option<Vec<String>>,
    #[serde(
        default,
        deserialize_with = "super::pack::skip_recipe_items",
        skip_serializing_if = "Vec::is_empty"
    )]
    enabled: Vec<ContextualPackageRef>,
    #[serde(
        default,
        deserialize_with = "super::pack::skip_recipe_items",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub disabled: Vec<ContextualPackageRef>,
    #[serde(skip)]
    owning_packs: BTreeMap<ContextualPackageRef, String>,
}

impl PartialEq for ContextualPackagesConfig {
    fn eq(&self, other: &Self) -> bool {
        self.bundles == other.bundles
            && self.enabled == other.enabled
            && self.disabled == other.disabled
    }
}

impl Eq for ContextualPackagesConfig {}

pub fn pack_ownership_index(
    config_dir: &std::path::Path,
) -> BTreeMap<ContextualPackageRef, String> {
    let mut index = BTreeMap::new();
    for lock in super::pack::installed_packs(config_dir) {
        for item in &lock.items {
            let kind = match item.kind {
                super::pack::PackItemKind::Agent => ContextualPackageKind::Agent,
                super::pack::PackItemKind::Skill => ContextualPackageKind::Skill,
                _ => continue,
            };
            index.insert(
                ContextualPackageRef {
                    kind,
                    id: item.id.clone(),
                },
                lock.id.clone(),
            );
        }
    }
    index
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ContextualPackageSelection {
    Universal,
    AllBundles,
    SelectedBundle(String),
    ExplicitlyEnabled,
    ExplicitlyDisabled,
    OutsideConsumedBundles,
}

fn normalize_bundle_name(value: &str) -> Result<String, String> {
    let normalized = value.trim().to_ascii_lowercase();
    if normalized.is_empty()
        || normalized.starts_with('-')
        || normalized.ends_with('-')
        || !normalized
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    {
        return Err(format!(
            "invalid bundle name `{value}`: expected non-empty kebab-case"
        ));
    }
    Ok(normalized)
}

pub fn normalize_bundles(values: &mut Vec<String>) -> Result<(), String> {
    let normalized = values
        .iter()
        .map(|value| normalize_bundle_name(value))
        .collect::<Result<BTreeSet<_>, _>>()?;
    *values = normalized.into_iter().collect();
    Ok(())
}

pub fn load_contextual_packages(
    source: Option<&crate::project_source::ProjectConfigSource<'_>>,
) -> ContextualPackagesConfig {
    let config = source
        .map(super::project_settings::load_project_settings_read_only)
        .and_then(|settings| settings.contextual_packages)
        .unwrap_or_default();
    config.with_pack_ownership()
}

impl ContextualPackagesConfig {
    pub fn with_pack_ownership(mut self) -> Self {
        self.owning_packs = pack_ownership_index(&cairn_common::paths::cairn_home());
        self
    }

    pub fn normalize(&mut self) -> Result<(), String> {
        if let Some(bundles) = &mut self.bundles {
            normalize_bundles(bundles)?;
        }
        self.enabled.sort();
        self.enabled.dedup();
        self.disabled.sort();
        self.disabled.dedup();
        Ok(())
    }

    fn effective_bundles(
        &self,
        package_ref: &ContextualPackageRef,
        declared: &[String],
    ) -> Vec<String> {
        if declared.is_empty() {
            return Vec::new();
        }
        let mut bundles = declared.to_vec();
        if let Some(pack_id) = self.owning_packs.get(package_ref) {
            if !bundles.contains(pack_id) {
                bundles.push(pack_id.clone());
            }
        }
        bundles
    }

    pub fn selection(
        &self,
        kind: ContextualPackageKind,
        id: &str,
        package_bundles: &[String],
    ) -> ContextualPackageSelection {
        let package_ref = ContextualPackageRef {
            kind,
            id: id.to_string(),
        };
        if self.disabled.contains(&package_ref) {
            return ContextualPackageSelection::ExplicitlyDisabled;
        }
        if self.enabled.contains(&package_ref) {
            return ContextualPackageSelection::ExplicitlyEnabled;
        }
        let package_bundles = self.effective_bundles(&package_ref, package_bundles);
        if package_bundles.is_empty() {
            return ContextualPackageSelection::Universal;
        }
        let Some(consumed) = &self.bundles else {
            return ContextualPackageSelection::AllBundles;
        };
        if let Some(bundle) = package_bundles
            .iter()
            .find(|bundle| consumed.contains(bundle))
        {
            ContextualPackageSelection::SelectedBundle(bundle.clone())
        } else {
            ContextualPackageSelection::OutsideConsumedBundles
        }
    }

    pub fn unresolved_bundles(&self, declared_tags: &BTreeSet<String>) -> Vec<String> {
        let Some(consumed) = &self.bundles else {
            return Vec::new();
        };
        let pack_ids: BTreeSet<&String> = self.owning_packs.values().collect();
        consumed
            .iter()
            .filter(|name| !declared_tags.contains(*name) && !pack_ids.contains(name))
            .cloned()
            .collect()
    }

    pub fn with_owning_packs(
        mut self,
        owning_packs: BTreeMap<ContextualPackageRef, String>,
    ) -> Self {
        self.owning_packs = owning_packs;
        self
    }

    pub fn is_selected(
        &self,
        kind: ContextualPackageKind,
        id: &str,
        package_bundles: &[String],
    ) -> bool {
        !matches!(
            self.selection(kind, id, package_bundles),
            ContextualPackageSelection::ExplicitlyDisabled
                | ContextualPackageSelection::OutsideConsumedBundles
        )
    }

    pub fn enable(&mut self, package_ref: ContextualPackageRef) {
        self.disabled.retain(|entry| entry != &package_ref);
        if !self.enabled.contains(&package_ref) {
            self.enabled.push(package_ref);
        }
        self.enabled.sort();
    }

    pub fn remove_disabled(&mut self, package_ref: &ContextualPackageRef) {
        self.disabled.retain(|entry| entry != package_ref);
    }

    pub fn disable(&mut self, package_ref: ContextualPackageRef) {
        self.enabled.retain(|entry| entry != &package_ref);
        if !self.disabled.contains(&package_ref) {
            self.disabled.push(package_ref);
        }
        self.disabled.sort();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_project_config_naming_recipes_keeps_its_other_settings() {
        let (settings, _) = crate::project_settings::parse_project_settings(
            "defaultBranch: trunk\ncontextualPackages:\n  enabled:\n  - {kind: recipe, id: ship}\n  - {kind: skill, id: inspect}\n  disabled:\n  - {kind: recipe, id: build}\n",
        )
        .unwrap();
        assert_eq!(settings.default_branch.as_deref(), Some("trunk"));
        let policy = settings.contextual_packages.unwrap();
        assert_eq!(
            policy.enabled,
            [reference(ContextualPackageKind::Skill, "inspect")]
        );
        assert!(policy.disabled.is_empty());
    }

    fn reference(kind: ContextualPackageKind, id: &str) -> ContextualPackageRef {
        ContextualPackageRef {
            kind,
            id: id.into(),
        }
    }

    #[test]
    fn a_pack_id_resolves_as_a_bundle_name_for_a_tagged_item() {
        let kind = ContextualPackageKind::Skill;
        let owning = BTreeMap::from([(reference(kind, "inspect"), "matlab".to_string())]);
        let mut policy = ContextualPackagesConfig::default().with_owning_packs(owning);

        policy.bundles = Some(vec!["matlab".into()]);
        assert_eq!(
            policy.selection(kind, "inspect", &["science".into()]),
            ContextualPackageSelection::SelectedBundle("matlab".into())
        );

        policy.bundles = Some(vec!["science".into()]);
        assert_eq!(
            policy.selection(kind, "inspect", &["science".into()]),
            ContextualPackageSelection::SelectedBundle("science".into())
        );

        policy.bundles = Some(vec!["coding".into()]);
        assert_eq!(
            policy.selection(kind, "inspect", &["science".into()]),
            ContextualPackageSelection::OutsideConsumedBundles
        );
    }

    #[test]
    fn an_untagged_item_stays_universal_even_when_a_pack_installed_it() {
        let kind = ContextualPackageKind::Agent;
        let owning = BTreeMap::from([(reference(kind, "helper"), "acme".to_string())]);
        let mut policy = ContextualPackagesConfig::default().with_owning_packs(owning);
        policy.bundles = Some(vec!["coding".into()]);

        assert_eq!(
            policy.selection(kind, "helper", &[]),
            ContextualPackageSelection::Universal
        );
        assert!(policy.is_selected(kind, "helper", &[]));
    }

    #[test]
    fn an_unresolved_bundle_name_is_reported_but_never_fatal() {
        let owning = BTreeMap::from([(
            reference(ContextualPackageKind::Skill, "inspect"),
            "matlab".to_string(),
        )]);
        let mut policy = ContextualPackagesConfig::default().with_owning_packs(owning);
        policy.bundles = Some(vec!["matlab".into(), "coding".into(), "typo-bundle".into()]);

        let declared = BTreeSet::from(["coding".to_string()]);
        assert_eq!(
            policy.unresolved_bundles(&declared),
            vec!["typo-bundle".to_string()]
        );

        assert!(ContextualPackagesConfig::default()
            .unresolved_bundles(&declared)
            .is_empty());
    }

    #[test]
    fn compatibility_and_precedence() {
        let kind = ContextualPackageKind::Skill;
        let mut policy = ContextualPackagesConfig::default();
        assert!(policy.is_selected(kind, "tagged", &["coding".into()]));

        policy.bundles = Some(vec![]);
        assert!(!policy.is_selected(kind, "tagged", &["coding".into()]));

        policy.enable(reference(kind, "tagged"));
        assert!(policy.is_selected(kind, "tagged", &["coding".into()]));
        policy.disabled.push(reference(kind, "tagged"));
        assert!(!policy.is_selected(kind, "tagged", &["coding".into()]));
    }

    #[test]
    fn normalization_is_deterministic() {
        let mut policy = ContextualPackagesConfig {
            bundles: Some(vec!["Rust".into(), "coding".into(), "rust".into()]),
            enabled: vec![
                reference(ContextualPackageKind::Skill, "b"),
                reference(ContextualPackageKind::Skill, "b"),
            ],
            disabled: vec![],
            owning_packs: BTreeMap::new(),
        };
        policy.normalize().unwrap();
        assert_eq!(policy.bundles, Some(vec!["coding".into(), "rust".into()]));
        assert_eq!(policy.enabled.len(), 1);
        assert!(normalize_bundle_name("bad name").is_err());
    }
}
