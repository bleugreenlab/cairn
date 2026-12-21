// WHY: A release can arrive late (a timed-out invoke may still be processed), so every release
// names its issuance, or it could clear a later secret's hold. Issuances are random rather than
// counted, so one from before a restart never names one after it.

use std::sync::Mutex;
use std::time::Duration;

use super::registry::{registry, SecretGuard};
use super::secret::{SecretCategory, SecretId, SecretMaterial};

pub const SHOWN_FOR: Duration = Duration::from_secs(15 * 60);

pub fn recovery_code_forms(code: &str) -> Vec<String> {
    let mut forms = vec![
        code.to_string(),
        code.replace('-', ""),
        code.replace('-', " "),
    ];
    forms.dedup();
    forms
}

pub struct ShownHold {
    held: Mutex<Option<(u64, Vec<SecretGuard<'static>>)>>,
}

impl Default for ShownHold {
    fn default() -> Self {
        Self::new()
    }
}

impl ShownHold {
    pub const fn new() -> Self {
        Self {
            held: Mutex::new(None),
        }
    }

    pub fn hold(
        &self,
        id: &str,
        category: SecretCategory,
        provenance: &str,
        forms: Vec<String>,
    ) -> Result<u64, String> {
        let mut guards = Vec::with_capacity(forms.len());
        for form in forms {
            guards.push(
                registry()
                    .register(
                        SecretId::new(id),
                        category,
                        provenance,
                        SecretMaterial::from_string(form),
                    )
                    .map_err(|refused| format!("the secret could not be protected: {refused:?}"))?,
            );
        }
        let mut bytes = [0u8; 8];
        getrandom::fill(&mut bytes)
            .map_err(|error| format!("no randomness for an issuance: {error}"))?;
        // WHY: JSON numbers are exact only to 2^53, and the issuance crosses JSON on its way to the
        // webview and back.
        let issuance = u64::from_le_bytes(bytes) & ((1 << 53) - 1);
        *self.lock() = Some((issuance, guards));
        Ok(issuance)
    }

    pub fn release(&self, issuance: u64) -> bool {
        let mut held = self.lock();
        let current = held.as_ref().is_some_and(|(at, _)| *at == issuance);
        if current {
            *held = None;
        }
        current
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Option<(u64, Vec<SecretGuard<'static>>)>> {
        self.held
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CODE: &str =
        "CAIRN1-7KQ2M-ABCDE-FGHJK-MNPQR-STVWX-YZ012-34567-89ABC-DEFGH-JKMNP-QRSTV-WXYZ0-1234Q";

    fn scrubbed(text: &str) -> String {
        registry()
            .snapshot()
            .scrub_str(text, &mut super::super::Detections::new())
            .unwrap_or_else(|| text.to_string())
    }

    #[test]
    fn every_shown_form_is_scrubbed_until_released() {
        let hold = ShownHold::new();
        let issuance = hold
            .hold(
                "test/shown-code",
                SecretCategory::RecoveryCode,
                "test",
                recovery_code_forms(CODE),
            )
            .unwrap();
        for form in recovery_code_forms(CODE) {
            assert!(!scrubbed(&format!("log: {form}")).contains(&form), "{form}");
        }
        assert!(!hold.release(issuance ^ 1));
        assert!(
            !scrubbed(CODE).contains(CODE),
            "another issuance's release leaves it"
        );
        assert!(hold.release(issuance));
        assert!(scrubbed(CODE).contains(CODE), "released once closed");
    }

    #[test]
    fn a_late_release_of_an_earlier_issuance_leaves_the_current_one() {
        let hold = ShownHold::new();
        let first = hold
            .hold(
                "test/late",
                SecretCategory::RecoveryCode,
                "test",
                vec!["CAIRN1-first-code-0001-aaaa".into()],
            )
            .unwrap();
        let second = hold
            .hold(
                "test/late",
                SecretCategory::RecoveryCode,
                "test",
                vec![CODE.into()],
            )
            .unwrap();
        assert_ne!(first, second);
        assert!(!hold.release(first));
        assert!(!scrubbed(CODE).contains(CODE));
        assert!(hold.release(second));
    }
}
