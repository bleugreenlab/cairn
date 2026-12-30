use crate::callback_fixtures::read_resource;
use crate::common;
use cairn_core_base::attachments::{
    store_attachment_bytes, AttachmentAnchor, AttachmentProvenance, AttachmentScope,
};

const PNG: &[u8] = b"\x89PNG\r\n\x1a\nfixture-bytes";

async fn attach(
    db: &cairn_core_base::storage::LocalDb,
    project_id: &str,
    bytes: &[u8],
    file_name: &str,
) -> String {
    let scope = AttachmentScope {
        project_id: project_id.to_string(),
        project_key: "att".to_string(),
        anchor: AttachmentAnchor::Issue(7),
    };
    store_attachment_bytes(
        db,
        &scope,
        bytes.to_vec(),
        file_name,
        None,
        &AttachmentProvenance::default(),
    )
    .await
    .unwrap_or_else(|error| panic!("attaching {file_name} failed: {error}"))
    .uri
}

#[tokio::test]
async fn a_removed_image_reads_as_its_tombstone() {
    let (_temp, db, orch) = common::resource_orchestrator_fixture().await;
    let project_id = common::create_project(&db, "att").await;
    let uri = attach(&db, &project_id, PNG, "screen.png").await;

    cairn_core_base::attachments::remove_attachment(
        &db,
        &project_id,
        "att",
        &cairn_uri::AttachmentScopeRef::Issue(7),
        1,
        &cairn_core_base::attachments::RemovalRequest {
            removed_by: "the desktop operator".into(),
            reason: "captured private data by mistake".into(),
            decision_id: None,
            include_shared: false,
        },
    )
    .await
    .unwrap();

    let rendered = read_resource(&orch, &uri).await;
    assert!(
        rendered.contains("captured private data by mistake"),
        "{rendered}"
    );

    let images = read_resource(&orch, "cairn://p/att/7/images").await;
    assert!(images.contains("cairn://p/att/7/images/1"), "{images}");
}

#[tokio::test]
async fn a_coloured_log_reads_as_text_whatever_type_its_row_recorded() {
    let (_temp, db, orch) = common::resource_orchestrator_fixture().await;
    let project_id = common::create_project(&db, "att").await;
    let uri = attach(
        &db,
        &project_id,
        b"\x1b[31mFA\x1b[1mIL\x1b[0m\n",
        "full.log",
    )
    .await;
    for recorded in ["text/plain", "application/octet-stream"] {
        db.execute("UPDATE attachments SET media_type = ?1", (recorded,))
            .await
            .unwrap();
        let rendered = read_resource(&orch, &uri).await;
        assert!(rendered.contains("FAIL\n"), "{recorded}: {rendered}");
        assert!(!rendered.contains('\u{1b}'), "{recorded}: {rendered:?}");
    }
    let binary = attach(&db, &project_id, b"FAIL\0", "zero.log").await;
    let rendered = read_resource(&orch, &binary).await;
    assert!(rendered.contains("zero byte"), "{rendered}");
}

#[tokio::test]
async fn a_filtered_upload_keeps_its_note_outside_the_text() {
    use std::io::Write;
    const LOG: &[u8] = b"zebra\n\x1b[31mFA\x1b[1mIL\x1b[0m needle\nyak\n";
    const NOTE: &str = "stored bytes differ";
    let (_temp, db, orch) = common::resource_orchestrator_fixture().await;
    let project_id = common::create_project(&db, "att").await;
    let mut zip = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    zip.start_file("full.log", zip::write::SimpleFileOptions::default())
        .unwrap();
    zip.write_all(LOG).unwrap();
    let zip = zip.finish().unwrap().into_inner();
    let plain = attach(&db, &project_id, LOG, "full.log").await;
    let zip = attach(&db, &project_id, &zip, "logs.zip").await;
    let read = |address: String| {
        let orch = &orch;
        async move {
            cairn_mcp::handlers::read::batch::testing::read_batch_envelope_for_run(
                orch,
                serde_json::json!([address]),
                None,
            )
            .await
            .text
        }
    };
    for base in [format!("{plain}?"), format!("{zip}?entry=full.log&")] {
        for query in ["grep=FAIL", "offset=5&limit=1"] {
            let shown = read(format!("{base}{query}")).await;
            assert!(shown.contains("FAIL needle"), "{base}{query}: {shown}");
            assert!(!shown.contains("zebra"), "{base}{query}: {shown}");
            assert_eq!(shown.matches(NOTE).count(), 1, "{base}{query}: {shown}");
        }
        let missed = read(format!("{base}grep=stored%20bytes")).await;
        assert_eq!(missed.matches(NOTE).count(), 1, "{base}: {missed}");
    }
}

#[tokio::test]
async fn zip_entry_reply_address_round_trips_reserved_query_characters() {
    use std::io::Write;
    let (_temp, db, orch) = common::resource_orchestrator_fixture().await;
    let project_id = common::create_project(&db, "att").await;
    let mut zip = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    for (name, content) in [("report&limit=1", "first entry"), ("report", "other entry")] {
        zip.start_file(name, zip::write::SimpleFileOptions::default())
            .unwrap();
        zip.write_all(content.as_bytes()).unwrap();
    }
    let bytes = zip.finish().unwrap().into_inner();
    let uri = attach(&db, &project_id, &bytes, "reports.zip").await;
    let first = read_resource(&orch, &format!("{uri}?entry=report%26limit%3D1")).await;
    let address = first.lines().next().unwrap().split(" — ").last().unwrap();
    let again = read_resource(&orch, address).await;
    assert!(again.contains("first entry"), "{again}");
    assert!(!again.contains("other entry"), "{again}");
}
