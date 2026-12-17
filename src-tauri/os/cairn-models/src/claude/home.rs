use std::path::Path;

use serde_json::Value;

pub const CLI_STATE_FILE: &str = ".claude.json";
pub const ACCOUNT_PROFILE_KEY: &str = "oauthAccount";
pub const STRIPPED_ACCOUNT_FIELDS: [&str; 1] = ["emailAddress"];

pub fn strip_account_identity(home: &Path) -> Result<bool, String> {
    let path = home.join(CLI_STATE_FILE);
    let raw = match std::fs::read_to_string(&path) {
        Ok(raw) => raw,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(err) => return Err(format!("Failed to read {}: {err}", path.display())),
    };
    let Some(stripped) = without_account_identity(&raw).map_err(|err| {
        format!(
            "{} cannot be cleared of the account email: {err}",
            path.display()
        )
    })?
    else {
        return Ok(false);
    };
    // WHY: a CLI starting on this home may read the file at any moment, so it
    // must see the old file or the new one, never a torn write.
    let staged = home.join(format!(
        "{CLI_STATE_FILE}.cairn-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_nanos())
            .unwrap_or_default()
    ));
    let written = std::fs::write(&staged, stripped.as_bytes()).and_then(|()| {
        let permissions = std::fs::metadata(&path)?.permissions();
        std::fs::set_permissions(&staged, permissions)?;
        std::fs::rename(&staged, &path)
    });
    if let Err(err) = written {
        let _ = std::fs::remove_file(&staged);
        return Err(format!("Failed to rewrite {}: {err}", path.display()));
    }
    Ok(true)
}

pub fn without_account_identity(raw: &str) -> Result<Option<String>, String> {
    let parsed: Value = serde_json::from_str(raw).map_err(|err| err.to_string())?;
    if !parsed.is_object() {
        return Err("the state is not a JSON object".to_string());
    }
    let mut text = raw.to_string();
    let mut changed = false;
    while let Some(cut) = next_cut(&text)? {
        text.replace_range(cut, "");
        changed = true;
    }
    if !changed {
        return Ok(None);
    }
    let mut expected = parsed;
    if let Some(profile) = expected
        .get_mut(ACCOUNT_PROFILE_KEY)
        .and_then(Value::as_object_mut)
    {
        for field in STRIPPED_ACCOUNT_FIELDS {
            profile.remove(field);
        }
    }
    let result: Value = serde_json::from_str(&text).map_err(|err| err.to_string())?;
    if result != expected {
        return Err("removing the account email changed other state".to_string());
    }
    Ok(Some(text))
}

fn next_cut(text: &str) -> Result<Option<std::ops::Range<usize>>, String> {
    let mut scan = Scan {
        bytes: text.as_bytes(),
        at: 0,
    };
    scan.space();
    let top = scan.object()?;
    let Some(profile) = top
        .members
        .iter()
        .rev()
        .find(|member| member.key == ACCOUNT_PROFILE_KEY)
    else {
        return Ok(None);
    };
    let mut inner = Scan {
        bytes: text.as_bytes(),
        at: profile.value_start,
    };
    if inner.peek() != Some(b'{') {
        return Ok(None);
    }
    let object = inner.object()?;
    let members = &object.members;
    let Some(index) = members
        .iter()
        .position(|member| STRIPPED_ACCOUNT_FIELDS.contains(&member.key.as_str()))
    else {
        return Ok(None);
    };
    Ok(Some(if members.len() == 1 {
        object.open + 1..object.close
    } else if index + 1 < members.len() {
        members[index].key_start..members[index + 1].key_start
    } else {
        members[index - 1].value_end..members[index].value_end
    }))
}

struct Member {
    key: String,
    key_start: usize,
    value_start: usize,
    value_end: usize,
}

struct Object {
    open: usize,
    close: usize,
    members: Vec<Member>,
}

struct Scan<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl Scan<'_> {
    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.at).copied()
    }

    fn space(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\t' | b'\n' | b'\r')) {
            self.at += 1;
        }
    }

    fn expect(&mut self, byte: u8) -> Result<(), String> {
        if self.peek() != Some(byte) {
            return Err(format!("expected `{}` at byte {}", byte as char, self.at));
        }
        self.at += 1;
        Ok(())
    }

    fn string(&mut self) -> Result<std::ops::Range<usize>, String> {
        let start = self.at;
        self.expect(b'"')?;
        loop {
            match self.peek() {
                None => return Err("unterminated string".to_string()),
                Some(b'\\') => self.at += 2,
                Some(b'"') => {
                    self.at += 1;
                    return Ok(start..self.at);
                }
                Some(_) => self.at += 1,
            }
        }
    }

    fn value(&mut self) -> Result<(), String> {
        match self.peek() {
            Some(b'"') => self.string().map(|_| ()),
            Some(b'{') => self.object().map(|_| ()),
            Some(b'[') => {
                self.at += 1;
                self.space();
                if self.peek() == Some(b']') {
                    self.at += 1;
                    return Ok(());
                }
                loop {
                    self.space();
                    self.value()?;
                    self.space();
                    match self.peek() {
                        Some(b',') => self.at += 1,
                        Some(b']') => {
                            self.at += 1;
                            return Ok(());
                        }
                        _ => return Err(format!("malformed array at byte {}", self.at)),
                    }
                }
            }
            Some(_) => {
                while !matches!(
                    self.peek(),
                    None | Some(b',' | b'}' | b']' | b' ' | b'\t' | b'\n' | b'\r')
                ) {
                    self.at += 1;
                }
                Ok(())
            }
            None => Err("unexpected end of input".to_string()),
        }
    }

    fn object(&mut self) -> Result<Object, String> {
        let open = self.at;
        self.expect(b'{')?;
        let mut members = Vec::new();
        self.space();
        if self.peek() == Some(b'}') {
            self.at += 1;
            return Ok(Object {
                open,
                close: self.at - 1,
                members,
            });
        }
        loop {
            self.space();
            let literal = self.string()?;
            let key: String = serde_json::from_slice(&self.bytes[literal.clone()])
                .map_err(|err| err.to_string())?;
            self.space();
            self.expect(b':')?;
            self.space();
            let value_start = self.at;
            self.value()?;
            members.push(Member {
                key,
                key_start: literal.start,
                value_start,
                value_end: self.at,
            });
            self.space();
            match self.peek() {
                Some(b',') => self.at += 1,
                Some(b'}') => {
                    self.at += 1;
                    return Ok(Object {
                        open,
                        close: self.at - 1,
                        members,
                    });
                }
                _ => return Err(format!("malformed object at byte {}", self.at)),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CLI_STATE: &str = r#"{
  "numStartups": 3,
  "hasCompletedOnboarding": true,
  "oauthAccount": {
    "accountUuid": "00000000-0000-4000-8000-00000000c0de",
    "displayName": "Ada",
    "emailAddress": "ada@example.com",
    "organizationName": "Ada's Org",
    "organizationUuid": "00000000-0000-4000-8000-0000000000a1",
    "profileFetchedAt": 1762000000000
  },
  "userID": "6c9da9892be2824133054486a18a5f58",
  "pluginUsage": {
    "cc-plugin-agents-md@builtin": {
      "usageCount": 0,
      "emailAddress": "not-the-profile@example.com"
    }
  },
  "tags": ["a", {"b": "c\"}"}, 1.5e3, null]
}"#;

    #[test]
    fn the_email_is_cut_and_every_other_byte_is_kept() {
        let stripped = without_account_identity(CLI_STATE).unwrap().unwrap();
        let expected = CLI_STATE.replace("    \"emailAddress\": \"ada@example.com\",\n", "");
        assert_ne!(expected, CLI_STATE);
        assert_eq!(stripped, expected);
    }

    #[test]
    fn a_trailing_or_only_email_member_leaves_valid_json() {
        let last = "{\"oauthAccount\": {\"displayName\": \"Ada\", \"emailAddress\": \"ada@example.com\"}, \"x\": 1}";
        assert_eq!(
            without_account_identity(last).unwrap().unwrap(),
            "{\"oauthAccount\": {\"displayName\": \"Ada\"}, \"x\": 1}"
        );
        let only = "{\"oauthAccount\": {\n  \"emailAddress\": \"ada@example.com\"\n}}";
        assert_eq!(
            without_account_identity(only).unwrap().unwrap(),
            "{\"oauthAccount\": {}}"
        );
    }

    #[test]
    fn a_repeated_email_member_is_cut_every_time() {
        let twice = r#"{"oauthAccount": {"emailAddress": "a@x", "emailAddress": "b@x", "k": 1}}"#;
        assert_eq!(
            without_account_identity(twice).unwrap().unwrap(),
            r#"{"oauthAccount": {"k": 1}}"#
        );
    }

    #[test]
    fn state_without_the_email_is_left_alone() {
        for raw in [
            r#"{"numStartups": 1}"#,
            r#"{"oauthAccount": null}"#,
            r#"{"oauthAccount": {"displayName": "Ada"}}"#,
        ] {
            assert_eq!(without_account_identity(raw).unwrap(), None, "{raw}");
        }
    }

    #[test]
    fn unreadable_state_is_an_error() {
        for raw in ["", "{\"oauthAccount\": ", "[]"] {
            assert!(without_account_identity(raw).is_err(), "{raw:?}");
        }
    }

    #[test]
    fn the_home_file_is_rewritten_once_and_keeps_its_permissions() {
        let home = tempfile::tempdir().unwrap();
        let path = home.path().join(CLI_STATE_FILE);
        assert!(
            !strip_account_identity(home.path()).unwrap(),
            "no file, no change"
        );
        std::fs::write(&path, CLI_STATE).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        assert!(strip_account_identity(home.path()).unwrap());
        let after = std::fs::read_to_string(&path).unwrap();
        assert!(!after.contains("ada@example.com"));
        assert!(after.contains("not-the-profile@example.com"));
        assert!(
            !strip_account_identity(home.path()).unwrap(),
            "already clear"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
        let leftovers: Vec<_> = std::fs::read_dir(home.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(leftovers, [std::ffi::OsString::from(CLI_STATE_FILE)]);
    }

    #[test]
    fn an_unreadable_home_file_refuses_and_is_left_as_it_was() {
        let home = tempfile::tempdir().unwrap();
        let path = home.path().join(CLI_STATE_FILE);
        std::fs::write(&path, "{not json").unwrap();
        assert!(strip_account_identity(home.path()).is_err());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "{not json");
    }
}
