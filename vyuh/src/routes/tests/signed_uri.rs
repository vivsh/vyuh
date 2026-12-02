use super::*;

/// Pins the versioned, length-delimited MAC input against an independently generated HMAC vector.
#[test]
fn stable_read_tag() {
    let bytes: Vec<u8> = (0..32).collect();
    let key = hmac::Key::new(hmac::HMAC_SHA256, &bytes);
    let origin = Uri::from_static("https://reports.example:8443");
    let result = tag(&key, &origin, "share", "/reports/%C3%A9", 2_000_000_000);
    assert_eq!(
        result.map(|v| URL_SAFE_NO_PAD.encode(v)).as_deref(),
        Some("RnAMvqZbHviDudDaufAYItHkOr1uAgP0rx3RzWJ23nQ")
    );
}

/// Reject ambiguous templates even when ambiguity is introduced by a final bundle prefix.
#[test]
fn template_boundaries() {
    for template in [
        "/{id}/{id}",
        "/%2e/{id}",
        "/x/{*p}",
        "/{}/",
        "/{{x}}",
        "/../x",
        "//x",
    ] {
        assert_eq!(
            validate_template(template),
            Err(SignedUriError::InvalidPath)
        );
    }
    for template in [
        "/",
        "/docs/",
        "/org/{org}/reports/{id}",
        "/test-file_v1.json",
    ] {
        assert_eq!(validate_template(template), Ok(()));
    }
}
