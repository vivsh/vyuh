use crate::{AbsoluteUriError, Data, Error, Site, SiteConf, bundles, commands::CommandConf};

#[derive(serde::Deserialize, serde::Serialize, schemars::JsonSchema)]
struct Args {}

async fn check_link(site: Site, _: Data<Args>) -> Result<(), Error> {
    assert_eq!(
        site.routes().absolute_uri("/invoices/?page=2")?.to_string(),
        "https://billing.example:8443/invoices/?page=2"
    );
    Ok(())
}

/// Commands can generate public links without an HTTP request or running server.
#[tokio::test]
async fn command_uses_configured_origin() {
    let command = bundles::command::<Args, _, _>(check_link, CommandConf::new("check-link"));
    Site::run_with_args(
        SiteConf::default()
            .log_init(false)
            .public_origin("https://billing.example:8443"),
        bundles::bundle([command]),
        ["check-link".to_owned()],
    )
    .await
    .unwrap();
}

/// The bind address is never substituted for an absent public origin.
#[tokio::test]
async fn missing_origin_is_only_an_error_on_use() {
    let site = Site::build(SiteConf::default().log_init(false), bundles::bundle([]))
        .await
        .unwrap();
    assert_eq!(
        site.routes().absolute_uri("/"),
        Err(AbsoluteUriError::MissingOrigin)
    );
}

/// Configuration does not accept credentials, paths, queries or non-HTTP origins.
#[test]
fn rejects_invalid_origins() {
    for invalid in [
        "https://user:pass@example.com",
        "https://example.com/a",
        "https://example.com/?q=2",
        "ftp://example.com",
        "http://",
        "//other.test",
        "https://example.com/#fragment",
    ] {
        assert!(
            SiteConf::default()
                .public_origin(invalid)
                .validate()
                .is_err(),
            "{invalid}"
        );
    }
}
