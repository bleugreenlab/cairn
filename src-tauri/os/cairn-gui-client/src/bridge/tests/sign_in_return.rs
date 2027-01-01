use super::super::sign_in_return::MAX_RETURNS;
use super::*;

#[tokio::test]
async fn a_sign_in_s_return_is_kept_for_its_window_and_leaves_the_address_bar() {
    let rig = rig().await;
    let (cookie, csrf) = rig.login().await;
    let origin = rig.origin();
    let take = async |state: &str, csrf: &str| {
        let headers = [
            ("Cookie", cookie.as_str()),
            ("Origin", origin.as_str()),
            (CSRF_HEADER, csrf),
        ];
        let body = json!({ "state": state }).to_string();
        rig.send("POST", "/_cairn/sign-in-return", &headers, &body)
            .await
    };
    let taken =
        |reply: &Reply| serde_json::from_str::<Value>(&reply.body).unwrap()["address"].clone();
    let path = "/callback?code=maplefern&state=mine";
    let sent_on = rig.send("GET", path, &[], "").await;
    assert_eq!(sent_on.status, 303);
    assert_eq!(sent_on.header("location"), Some("/callback"));
    assert_eq!(sent_on.header("cache-control"), Some("no-store"));
    assert!(!sent_on.body.contains("maplefern"));

    assert_eq!(take("mine", "wrong").await.status, 403);
    assert_eq!(taken(&take("other", &csrf).await), Value::Null);
    assert_eq!(
        taken(&take("mine", &csrf).await),
        format!("{origin}{path}").as_str()
    );
    assert_eq!(taken(&take("mine", &csrf).await), Value::Null, "once");

    for state in 0..=MAX_RETURNS {
        rig.send("GET", &format!("/callback?code=c&state={state}"), &[], "")
            .await;
    }
    assert_eq!(taken(&take("0", &csrf).await), Value::Null);
    assert_ne!(taken(&take("1", &csrf).await), Value::Null);

    let page = rig.send("GET", "/callback", &[], "").await;
    assert_eq!(page.status, 200);
    assert_eq!(page.header("cache-control"), Some("no-store"));
    assert_eq!(page.header("referrer-policy"), Some("no-referrer"));
    assert!(page
        .header("content-security-policy")
        .unwrap()
        .starts_with("default-src 'none'"));
    assert_eq!(page.header("set-cookie"), None);
}
