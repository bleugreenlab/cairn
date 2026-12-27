pub fn machine_id() -> Option<String> {
    #[cfg(target_os = "macos")]
    let id = crate::spawn::command("ioreg")
        .args(["-rd1", "-c", "IOPlatformExpertDevice"])
        .output()
        .ok()
        .and_then(|output| platform_uuid(&String::from_utf8_lossy(&output.stdout)));
    #[cfg(target_os = "linux")]
    let id = std::fs::read_to_string("/etc/machine-id")
        .ok()
        .map(|id| id.trim().to_owned());
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    let id: Option<String> = None;
    id.filter(|id| !id.is_empty())
}

pub fn is_machine_id(value: &str) -> bool {
    let hex = |text: &str, length: usize| {
        text.len() == length && text.bytes().all(|b| b.is_ascii_hexdigit())
    };
    hex(value, 32) || {
        let groups: Vec<&str> = value.split('-').collect();
        groups.len() == 5
            && groups
                .iter()
                .zip([8, 4, 4, 4, 12])
                .all(|(group, length)| hex(group, length))
    }
}

#[cfg(any(target_os = "macos", test))]
fn platform_uuid(ioreg: &str) -> Option<String> {
    ioreg
        .lines()
        .find(|line| line.contains("IOPlatformUUID"))
        .and_then(|line| line.split('"').nth(3))
        .map(str::to_owned)
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_platform_uuid_is_read_from_its_own_line() {
        let ioreg = r#"  "IOPlatformSerialNumber" = "XYZ"
  "IOPlatformUUID" = "AB-12"
"#;
        assert_eq!(super::platform_uuid(ioreg).as_deref(), Some("AB-12"));
        assert_eq!(super::platform_uuid("nothing"), None);
    }

    #[test]
    fn only_a_machine_id_or_platform_uuid_has_the_shape_of_one() {
        for id in [
            "0123456789abcdef0123456789abcdef",
            "5C2D1B0E-0F3A-4B7E-9C11-2233445566AA",
        ] {
            assert!(super::is_machine_id(id), "{id}");
        }
        for other in [
            "",
            "uninitialized",
            "tablet.local",
            "100.64.0.9",
            "0123abcd",
        ] {
            assert!(!super::is_machine_id(other), "{other}");
        }
    }
}
