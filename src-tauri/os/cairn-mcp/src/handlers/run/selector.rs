use cairn_common::executor_protocol::ExecutorSelector;
use cairn_core::internal::fleet::placement_default::PlacementDefault;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SelectorSource {
    Call,
    NodeDefault,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct EffectiveSelector {
    pub(super) selector: ExecutorSelector,
    pub(super) source: SelectorSource,
    pub(super) default: Option<PlacementDefault>,
}

impl EffectiveSelector {
    pub(super) fn declared(
        call: Option<&ExecutorSelector>,
        default: Option<PlacementDefault>,
    ) -> Option<Self> {
        if let Some(selector) = call.filter(|selector| !selector.is_empty()) {
            return Some(Self {
                selector: selector.clone(),
                source: SelectorSource::Call,
                default: None,
            });
        }
        let default = default.filter(|default| !default.selector.is_empty())?;
        Some(Self {
            selector: default.selector.clone(),
            source: SelectorSource::NodeDefault,
            default: Some(default),
        })
    }

    pub(super) fn node_default(&self) -> Option<&PlacementDefault> {
        match self.source {
            SelectorSource::NodeDefault => self.default.as_ref(),
            SelectorSource::Call => None,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct BatchSelectors {
    pub(super) placement: Option<ExecutorSelector>,
    pub(super) shell_pin: Option<ExecutorSelector>,
    pub(super) declared: Option<ExecutorSelector>,
}

impl BatchSelectors {
    pub(super) fn explicit_executor_name(&self) -> Option<&str> {
        self.declared.as_ref()?.name.as_deref()
    }

    // WHY: never the shell's pin. A nested call resolves its own run's network and requires its own
    // machine.
    pub(super) fn require_relay_only(&mut self) {
        for selector in [&mut self.placement, &mut self.declared] {
            selector.get_or_insert_with(Default::default).containment =
                Some(cairn_common::executor_protocol::WorkloadEnvelope::relay_only());
        }
    }

    pub(super) fn of(effective: Option<&EffectiveSelector>) -> Self {
        let Some(effective) = effective else {
            return Self::default();
        };
        Self {
            placement: Some(effective.selector.clone()),
            shell_pin: match effective.source {
                SelectorSource::Call => Some(effective.selector.clone()),
                SelectorSource::NodeDefault => None,
            },
            declared: Some(effective.selector.clone()),
        }
    }
}

pub(super) fn default_applies(page_call: bool, has_process: bool, has_run_context: bool) -> bool {
    !page_call && has_process && has_run_context
}

pub(super) fn with_clear_notice(notice: Option<&str>, text: String) -> String {
    match notice {
        Some(notice) => format!("{notice}\n\n{text}"),
        None => text,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn named(name: &str) -> ExecutorSelector {
        ExecutorSelector {
            name: Some(name.to_string()),
            ..ExecutorSelector::default()
        }
    }

    fn on(os: &str) -> ExecutorSelector {
        ExecutorSelector {
            os: Some(os.to_string()),
            ..ExecutorSelector::default()
        }
    }

    fn default_on(os: &str) -> PlacementDefault {
        PlacementDefault::active_for_test(on(os))
    }

    #[test]
    fn a_call_beats_a_default_and_a_default_beats_nothing() {
        let call =
            EffectiveSelector::declared(Some(&named("mac")), Some(default_on("linux"))).unwrap();
        assert_eq!(call.source, SelectorSource::Call);
        assert_eq!(call.selector, named("mac"));
        assert_eq!(call.node_default(), None);

        let defaulted = EffectiveSelector::declared(None, Some(default_on("linux"))).unwrap();
        assert_eq!(defaulted.source, SelectorSource::NodeDefault);
        assert_eq!(defaulted.selector, on("linux"));
        assert_eq!(defaulted.node_default(), Some(&default_on("linux")));

        let empty = EffectiveSelector::declared(
            Some(&ExecutorSelector::default()),
            Some(default_on("linux")),
        )
        .unwrap();
        assert_eq!(empty.source, SelectorSource::NodeDefault);

        assert_eq!(EffectiveSelector::declared(None, None), None);
    }

    #[test]
    fn a_default_places_the_batch_but_is_never_the_shells_pin() {
        let defaulted = EffectiveSelector::declared(None, Some(default_on("linux")));
        let selectors = BatchSelectors::of(defaulted.as_ref());
        assert_eq!(selectors.explicit_executor_name(), None);
        assert_eq!(
            selectors,
            BatchSelectors {
                placement: Some(on("linux")),
                shell_pin: None,
                declared: Some(on("linux")),
            }
        );
        let call = EffectiveSelector::declared(Some(&named("mac")), Some(default_on("linux")));
        assert_eq!(
            BatchSelectors::of(call.as_ref()),
            BatchSelectors {
                placement: Some(named("mac")),
                shell_pin: Some(named("mac")),
                declared: Some(named("mac")),
            }
        );
    }

    #[test]
    fn an_unselected_batch_does_not_pin_nested_checks() {
        let selectors = BatchSelectors::of(None);
        assert_eq!(selectors, BatchSelectors::default());

        let env = cairn_core::internal::runs::batches::process_env::placed_process_env(
            Some("run-7"),
            None,
            None,
            None,
            selectors.shell_pin.as_ref(),
        );
        assert!(
            !env.iter()
                .any(|(key, _)| key == cairn_common::executor_protocol::BATCH_EXECUTOR_ENV),
            "a scratch holder's machine must not narrow a nested check lane"
        );

        let call = EffectiveSelector::declared(Some(&named("explicit-machine")), None);
        let selectors = BatchSelectors::of(call.as_ref());
        let env = cairn_core::internal::runs::batches::process_env::placed_process_env(
            Some("run-7"),
            None,
            None,
            None,
            selectors.shell_pin.as_ref(),
        );
        let (_, pin) = env
            .iter()
            .find(|(key, _)| key == cairn_common::executor_protocol::BATCH_EXECUTOR_ENV)
            .expect("a call-level selector still narrows nested checks");
        assert_eq!(
            serde_json::from_str::<ExecutorSelector>(pin).unwrap(),
            named("explicit-machine")
        );
    }
}
