use cairn_core::internal::backends::endpoint_needs_host_network as needs;

#[test]
fn only_loopback_endpoints_skip_the_host_network() {
    assert!(!needs("http://localhost:11434"));
    assert!(!needs("http://127.0.0.1:8080/v1"));
    assert!(!needs("http://[::1]:8080/v1"));
    assert!(
        needs("http://192.168.1.20:11434"),
        "a LAN machine needs the route"
    );
    assert!(needs("http://10.0.0.5:8080"));
    assert!(needs("https://api.example.com/v1"));
    assert!(needs("not a url"));
}
