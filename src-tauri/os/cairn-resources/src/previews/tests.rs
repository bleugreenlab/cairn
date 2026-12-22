use super::*;

fn card(screenshots: Vec<PreviewScreenshot>) -> PreviewCard {
    PreviewCard {
        branch: "agent/one".into(),
        issue_number: Some(1),
        head_commit_id: Some("bbbbbbbbbbbbbbbb".into()),
        screenshots,
    }
}

#[test]
fn an_empty_gallery_names_the_command_and_the_write_that_fill_it() {
    let text = render_card(&card(Vec::new()), "cairn://p/prj/1/preview");
    assert!(
        text.contains("No preview screenshots attached yet"),
        "{text}"
    );
    assert!(
        text.contains("bun run screenshot <scene.tsx> --publish"),
        "{text}"
    );
    assert!(
        text.contains(r#"target:"cairn://p/prj/1/preview",mode:"replace""#),
        "{text}"
    );
}

#[test]
fn an_entry_shows_its_image_facets_and_whether_it_is_stale() {
    let shot = |commit: &str| {
        PreviewScreenshot::at_head(
            screenshots::Screenshot {
                id: "shot".into(),
                label: "Review, empty".into(),
                scene: Some("ReviewPanel".into()),
                state: Some("empty".into()),
                theme: Some("dark".into()),
                viewport: Some(screenshots::Viewport {
                    width: 390,
                    height: 844,
                }),
                image_uri: "cairn://p/prj/1/images/4".into(),
                commit_id: Some(commit.into()),
                captured_at: 1,
            },
            Some("bbbbbbbbbbbbbbbb"),
        )
    };
    let current = render_card(&card(vec![shot("bbbbbbbbbbbbbbbb")]), "u");
    assert!(
        current.contains("![Review, empty](cairn://p/prj/1/images/4)"),
        "{current}"
    );
    assert!(
        current.contains("scene ReviewPanel · state empty · dark theme · 390×844"),
        "{current}"
    );
    assert!(current.contains("the current branch head"), "{current}");
    let stale = render_card(&card(vec![shot("aaaaaaaaaaaaaaaa")]), "u");
    assert!(
        stale.contains("`aaaaaaaaaaaa`, stale: the branch head is now `bbbbbbbbbbbb`"),
        "{stale}"
    );
}
