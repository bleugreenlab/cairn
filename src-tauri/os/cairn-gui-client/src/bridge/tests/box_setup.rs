use super::*;
use cairn_common::operator_floor::WITHHELD_COMMANDS;

#[tokio::test]
async fn no_remote_window_reaches_any_part_of_box_setup() {
    let commands: Vec<_> = WITHHELD_COMMANDS
        .iter()
        .map(|entry| entry.floor.command)
        .filter(|command| command.starts_with("box_setup_"))
        .chain(["new_box"])
        .collect();
    assert_eq!(commands.len(), 9);
    for acts_as_desktop in [false, true] {
        for approver in [None, Some(Arc::new(Nobody) as Arc<dyn Approver>)] {
            let rig = rig_signing(None, approver, CODE_TTL).await;
            let (cookie, csrf) = rig.login().await;
            rig.bridge.set_status(DeviceStatus {
                expires_at: i64::MAX,
                last_active: true,
                acts_as_desktop,
            });
            for command in &commands {
                let body = json!({"command": command, "args": {}}).to_string();
                let reply = rig.post(&cookie, Some(&csrf), &body).await;
                assert_eq!(reply.status, 403, "{command} {acts_as_desktop}");
            }
            assert!(rig.fake.invoked.lock().unwrap().is_empty());
            let session = rig
                .send("GET", "/_cairn/session", &[("Cookie", &cookie)], "")
                .await;
            let session: Value = serde_json::from_str(&session.body).unwrap();
            let offered = session["capabilities"]["commands"].to_string();
            for command in &commands {
                assert!(!offered.contains(&format!("\"{command}\"")), "{command}");
            }
        }
    }
}
