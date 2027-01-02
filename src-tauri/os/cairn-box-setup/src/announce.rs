use serde::Serialize;

pub const SERVICE: &str = "_cairn-setup._tcp.local.";
pub const SETUP_PORT: u16 = 3852;
const VERSION: &str = "1";
const MAX_TEXT_BYTES: usize = 64;
const MAX_PROPERTIES: usize = 16;
const MAX_CORES: u32 = 65_536;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    Install,
    Join,
}

// WHY: anyone on the network can send one, so it is a hint for finding a box and never evidence of which box it is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Announcement {
    pub boot_id: [u8; 16],
    pub mode: Mode,
    pub stick_id: Option<String>,
    pub model: String,
    pub cores: u32,
    pub memory_gib: u32,
}

impl Announcement {
    pub fn to_properties(&self) -> Vec<(&'static str, String)> {
        let mode = match self.mode {
            Mode::Install => "install",
            Mode::Join => "join",
        };
        let mut properties = vec![
            ("v", VERSION.to_owned()),
            ("boot", hex::encode(self.boot_id)),
            ("mode", mode.to_owned()),
            ("model", self.model.clone()),
            ("cores", self.cores.to_string()),
            ("mem", self.memory_gib.to_string()),
        ];
        if let Some(stick_id) = &self.stick_id {
            properties.push(("stick", stick_id.clone()));
        }
        properties
    }

    pub fn from_properties<'a>(
        properties: impl IntoIterator<Item = (&'a str, &'a [u8])>,
    ) -> Option<Self> {
        let mut known: [Option<&str>; 7] = [None; 7];
        for (index, (key, value)) in properties.into_iter().enumerate() {
            if index >= MAX_PROPERTIES {
                return None;
            }
            let Some(slot) = ["v", "boot", "mode", "model", "cores", "mem", "stick"]
                .iter()
                .position(|name| *name == key)
            else {
                continue;
            };
            if value.len() > MAX_TEXT_BYTES || known[slot].is_some() {
                return None;
            }
            known[slot] = Some(std::str::from_utf8(value).ok()?);
        }
        let [version, boot, mode, model, cores, memory, stick] = known;
        if version? != VERSION {
            return None;
        }
        let mut boot_id = [0; 16];
        hex::decode_to_slice(boot?, &mut boot_id).ok()?;
        let is_id = |text: &str| {
            !text.is_empty()
                && text
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        };
        if stick.is_some_and(|stick| !is_id(stick)) {
            return None;
        }
        Some(Self {
            boot_id,
            mode: match mode? {
                "install" => Mode::Install,
                "join" => Mode::Join,
                _ => return None,
            },
            stick_id: stick.map(str::to_owned),
            model: plain(model?),
            cores: number(cores?, MAX_CORES)?,
            memory_gib: number(memory?, u32::MAX)?,
        })
    }
}

fn number(text: &str, max: u32) -> Option<u32> {
    if !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    text.parse()
        .ok()
        .filter(|number| (1..=max).contains(number))
}

// WHY: everything but printable ASCII is escaped, so a name cannot hide text, reverse its direction or break a line.
pub fn plain(text: &str) -> String {
    text.chars()
        .flat_map(|character| {
            let plain = character == ' ' || character.is_ascii_graphic();
            let escaped = (!plain).then(|| character.escape_default());
            plain
                .then_some(character)
                .into_iter()
                .chain(escaped.into_iter().flatten())
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn announcement() -> Announcement {
        Announcement {
            boot_id: [7; 16],
            mode: Mode::Install,
            stick_id: Some("stk_0123456789abcdef0123456789abcdef".into()),
            model: "Framework Desktop".into(),
            cores: 32,
            memory_gib: 128,
        }
    }

    fn read(properties: &[(&str, &[u8])]) -> Option<Announcement> {
        Announcement::from_properties(properties.iter().copied())
    }

    fn changed(key: &str, value: &[u8]) -> Option<Announcement> {
        let good = announcement().to_properties();
        let mut properties: Vec<(&str, &[u8])> = good
            .iter()
            .filter(|(name, _)| *name != key)
            .map(|(name, text)| (*name, text.as_bytes()))
            .collect();
        properties.push((key, value));
        read(&properties)
    }

    #[test]
    fn what_a_box_announces_is_what_the_app_reads() {
        let mut sent = announcement();
        for (mode, stick_id) in [(Mode::Install, sent.stick_id.clone()), (Mode::Join, None)] {
            sent.mode = mode;
            sent.stick_id = stick_id;
            let properties = sent.to_properties();
            let properties: Vec<_> = properties
                .iter()
                .map(|(name, text)| (*name, text.as_bytes()))
                .collect();
            assert_eq!(read(&properties), Some(sent.clone()));
        }
    }

    #[test]
    fn malformed_repeated_or_oversized_records_are_ignored() {
        for (key, value) in [
            ("v", b"2".as_slice()),
            ("boot", b"07"),
            ("mode", b"erase"),
            ("cores", b"0"),
            ("cores", b"+8"),
            ("mem", b"99999999999"),
            ("stick", b"stk/../x"),
            ("model", &[0xff]),
            ("model", &[b'x'; MAX_TEXT_BYTES + 1]),
        ] {
            assert_eq!(changed(key, value), None, "{key}");
        }
        assert!(changed("later", b"field").is_some());
        let good = announcement().to_properties();
        let mut twice: Vec<(&str, &[u8])> = good
            .iter()
            .map(|(name, text)| (*name, text.as_bytes()))
            .collect();
        twice.push(("model", b"other"));
        assert_eq!(read(&twice), None);
        twice.pop();
        twice.extend([("x", b"".as_slice()); MAX_PROPERTIES]);
        assert_eq!(read(&twice), None);
    }

    #[test]
    fn a_model_name_cannot_hide_or_reorder_text() {
        let model = changed("model", "A\n\u{1b}[2J\u{202e}\u{200b}é".as_bytes())
            .unwrap()
            .model;
        assert_eq!(model, r"A\n\u{1b}[2J\u{202e}\u{200b}\u{e9}");
    }

    proptest! {
        #[test]
        fn any_record_is_read_within_bounds_or_ignored(
            records in proptest::collection::vec(
                (
                    prop_oneof![
                        Just("v"), Just("boot"), Just("mode"), Just("model"),
                        Just("cores"), Just("mem"), Just("stick"), Just("other"),
                    ],
                    prop_oneof![
                        proptest::collection::vec(any::<u8>(), 0..80),
                        "1|install|join|[0-9a-f]{32}|[0-9]{1,12}".prop_map(String::into_bytes),
                    ],
                ),
                0..20,
            )
        ) {
            let found = Announcement::from_properties(
                records.iter().map(|(key, value)| (*key, value.as_slice())),
            );
            if let Some(found) = found {
                check(&found)?;
            }
        }

        #[test]
        fn any_model_and_size_is_shown_as_bounded_plain_text(
            model in proptest::collection::vec(any::<u8>(), 0..80),
            cores in any::<u32>(),
        ) {
            if let Some(found) = changed("model", &model) {
                check(&found)?;
            }
            if let Some(found) = changed("cores", cores.to_string().as_bytes()) {
                check(&found)?;
            }
        }
    }

    fn check(found: &Announcement) -> Result<(), TestCaseError> {
        prop_assert!(found.model.len() <= MAX_TEXT_BYTES * 10);
        prop_assert!(found
            .model
            .chars()
            .all(|character| character == ' ' || character.is_ascii_graphic()));
        prop_assert!((1..=MAX_CORES).contains(&found.cores));
        prop_assert!(found.memory_gib > 0);
        Ok(())
    }
}
