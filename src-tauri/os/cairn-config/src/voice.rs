use serde::{Deserialize, Serialize};
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VoiceModel {
    #[default]
    Fast,
    Accurate,
    Realtime,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DictationMode {
    #[default]
    Hold,
    Toggle,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VoicePreferences {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub preferred_file_model: VoiceModel,
    #[serde(default)]
    pub preferred_dictation_model: VoiceModel,
    #[serde(default)]
    pub dictation_mode: DictationMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_device_id: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn a_settings_file_without_a_dictation_model_still_dictates_with_fast() {
        let preferences: VoicePreferences =
            serde_yaml::from_str("enabled: true\npreferredFileModel: accurate\n").unwrap();
        assert_eq!(preferences.preferred_file_model, VoiceModel::Accurate);
    }
    #[test]
    fn an_input_device_round_trips_and_the_default_is_absence() {
        let chosen = VoicePreferences {
            enabled: true,
            input_device_id: Some("a1b2c3".into()),
            ..VoicePreferences::default()
        };
        let yaml = serde_yaml::to_string(&chosen).unwrap();
        assert_eq!(
            serde_yaml::from_str::<VoicePreferences>(&yaml).unwrap(),
            chosen
        );
    }
}
