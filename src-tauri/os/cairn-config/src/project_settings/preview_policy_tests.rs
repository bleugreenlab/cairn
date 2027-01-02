use super::*;

#[test]
fn preview_impact_can_only_narrow_served_roots() {
    for pattern in [
        "web/**",
        "**/*.tsx",
        "src*/**",
        "packages/uix/**",
        "{src,web}/**",
        "src/../web/**",
    ] {
        let yaml = format!("previews: {{required: {{impact: ['{pattern}']}}}}");
        let error = parse_project_settings(&yaml).unwrap_err();
        assert!(error.contains(pattern), "{error}");
        if pattern != "src/../web/**" {
            assert!(error.contains("src, packages/ui"), "{error}");
        }
    }
    for pattern in [
        "src",
        "packages/ui",
        "src/**",
        "src/components/*.tsx",
        "packages/ui/{src,styles}/**",
    ] {
        let yaml = format!("previews: {{required: {{impact: ['{pattern}']}}}}");
        parse_project_settings(&yaml).unwrap();
    }
    for yaml in ["{}", "previews: {}", "previews: {required: {impact: []}}"] {
        parse_project_settings(yaml).unwrap();
    }
}
