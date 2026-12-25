use cairn_core::internal::backends::retention::*;
use cairn_models::interface::retention::ZdrBasis;

#[test]
fn a_custom_endpoint_keeps_zero_retention_only_on_a_private_host() {
    let met = private_endpoint("Studio", "http://192.168.1.20:8000/v1").unwrap();
    assert_eq!(met.basis, ZdrBasis::PrivateHost);
    assert!(private_endpoint("Box", "http://gpu.lan/v1").is_ok());
    assert!(private_endpoint("Me", "http://localhost:11434").is_ok());
    private_endpoint("Together", "https://api.together.xyz/v1").unwrap_err();
    assert!(private_endpoint("Broken", "not a url")
        .unwrap_err()
        .contains("names no host"));
}
