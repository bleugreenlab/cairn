use super::render_artifact_markdown;

#[test]
fn single_string_field_unwraps_to_real_lines() {
    let rendered = render_artifact_markdown("{\"content\":\"line1\\nline2\\nline3\"}");
    assert_eq!(rendered, "line1\nline2\nline3");
}

#[test]
fn title_and_body_render_titled_sections() {
    let rendered = render_artifact_markdown(
        "{\"title\":\"My PR\",\"body\":\"Body line one\\nBody line two\"}",
    );
    assert_eq!(rendered, "# My PR\n\nBody line one\nBody line two");
}

#[test]
fn non_textual_payload_falls_back_to_raw_json() {
    let raw = "{\"count\":3,\"ok\":true}";
    assert_eq!(render_artifact_markdown(raw), raw);
}

#[test]
fn non_object_payload_is_verbatim() {
    assert_eq!(render_artifact_markdown("plain text"), "plain text");
}

#[test]
fn deep_research_report_surfaces_findings_and_source_urls() {
    let data = r#"{
            "summary": "The sky is blue from Rayleigh scattering.",
            "question": "Why is the sky blue?",
            "caveats": "A simplified account.",
            "findings": [
                {
                    "claim": "Rayleigh scattering dominates",
                    "confidence": "high",
                    "evidence": "Shorter wavelengths scatter more strongly",
                    "sources": ["https://example.com/rayleigh", "https://example.com/optics"]
                },
                {
                    "claim": "Sunset reddening is the same effect",
                    "confidence": "medium",
                    "evidence": "Longer atmospheric path length",
                    "sources": ["https://example.com/sunset"]
                }
            ],
            "stats": { "sourcesConsulted": 12, "verified": 8 }
        }"#;
    let rendered = render_artifact_markdown(data);

    assert!(rendered.contains("The sky is blue from Rayleigh scattering."));

    assert!(rendered.contains("Rayleigh scattering dominates"));
    assert!(rendered.contains("Longer atmospheric path length"));

    assert!(
        rendered.contains("https://example.com/rayleigh"),
        "{rendered}"
    );
    assert!(
        rendered.contains("https://example.com/optics"),
        "{rendered}"
    );
    assert!(
        rendered.contains("https://example.com/sunset"),
        "{rendered}"
    );

    assert!(rendered.contains("**sourcesConsulted**: 12"));
}

#[test]
fn single_string_plus_structured_field_keeps_the_structured_field() {
    let rendered =
        render_artifact_markdown(r#"{"summary":"S","sources":["https://a","https://b"]}"#);
    assert!(rendered.contains("- https://a"), "{rendered}");
}
