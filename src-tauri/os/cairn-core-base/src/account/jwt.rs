use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};

#[derive(Debug, Clone)]
pub struct JwtClaims {
    pub sub: String,
    pub org_id: String,
    pub org_role: String,
    pub exp: i64,
    pub name: Option<String>,
    pub email: Option<String>,
}

pub fn decode_jwt_claims(jwt: &str) -> Result<JwtClaims, String> {
    let parts: Vec<&str> = jwt.split('.').collect();
    if parts.len() != 3 {
        return Err("Invalid JWT format".to_string());
    }

    let payload_bytes = BASE64
        .decode(parts[1])
        .or_else(|_| base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(parts[1]))
        .map_err(|e| format!("Failed to decode JWT payload: {}", e))?;

    let payload: serde_json::Value = serde_json::from_slice(&payload_bytes)
        .map_err(|e| format!("Failed to parse JWT payload: {}", e))?;

    Ok(JwtClaims {
        sub: payload["sub"]
            .as_str()
            .ok_or("Missing 'sub' claim")?
            .to_string(),
        org_id: payload["org_id"]
            .as_str()
            .ok_or("Missing 'org_id' claim")?
            .to_string(),
        org_role: payload["org_role"]
            .as_str()
            .ok_or("Missing 'org_role' claim")?
            .to_string(),
        exp: payload["exp"].as_i64().ok_or("Missing 'exp' claim")?,
        name: payload["name"].as_str().map(|s| s.to_string()),
        email: payload["email"].as_str().map(|s| s.to_string()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_decode_jwt_claims() {
        use base64::engine::general_purpose::URL_SAFE_NO_PAD;
        let header = URL_SAFE_NO_PAD.encode(r#"{"alg":"EdDSA"}"#);
        let payload = URL_SAFE_NO_PAD.encode(
            r#"{"sub":"user-1","org_id":"org-1","org_role":"admin","exp":9999999999,"name":"Test","email":"t@t.com"}"#,
        );
        let token = format!("{}.{}.fake-sig", header, payload);

        let claims = decode_jwt_claims(&token).unwrap();
        assert_eq!(claims.sub, "user-1");
        assert_eq!(claims.org_id, "org-1");
        assert_eq!(claims.org_role, "admin");
        assert_eq!(claims.exp, 9999999999);
        assert_eq!(claims.name, Some("Test".to_string()));
    }
}
