use axum::http::{Method, StatusCode};
use std::time::Duration;
use vyuh::{
    Error, SignedUri, Site, SiteConf, StoreBackendConf, StoreName, UploadConf, bundles,
    routes::{FileResponse, Files, Path},
    testing::TestSite,
};

const REPORTS: StoreName<'static> = StoreName::new("reports");
const KEY: &str = "private-integration-test-site-secret-for-signing";
const TTL: Duration = Duration::from_secs(60);
type TestResult = Result<(), TestError>;

#[derive(thiserror::Error, Debug)]
enum TestError {
    #[error(transparent)]
    Site(#[from] vyuh::SiteError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Storage(#[from] vyuh::FileStorageError),
    #[error(transparent)]
    Signing(#[from] vyuh::SignedUriError),
    #[error("{0}")]
    Missing(&'static str),
}
impl From<&'static str> for TestError {
    fn from(value: &'static str) -> Self {
        Self::Missing(value)
    }
}

#[bundles::route(path = "/reports/{id}")]
async fn share(_: SignedUri, Path(id): Path<String>, files: Files) -> Result<FileResponse, Error> {
    Ok(files
        .using(REPORTS)?
        .serve(id)
        .await?
        .content_type("application/pdf")?
        .attachment("report.pdf")?)
}

fn config(dir: &tempfile::TempDir) -> SiteConf {
    SiteConf::default()
        .log_init(false)
        .project_dir(dir.path().to_string_lossy())
        .secret_key(KEY)
        .public_origin("https://reports.example")
        .uploads(UploadConf::default().store(
            REPORTS,
            StoreBackendConf::Local {
                dir: "reports".into(),
                base_url: None,
                nginx: None,
            },
        ))
}

/// A prefixed named-store download validates before serving, including on HEAD and byte-range resumes.
#[tokio::test]
async fn signed_download() -> TestResult {
    let dir = tempfile::tempdir()?;
    let site = Site::build(config(&dir), bundles::bundle! {share}.with_prefix("/v1")).await?;
    site.file_storage()
        .using(REPORTS)?
        .write("résumé 1", b"abcdef".as_slice())
        .await?;
    let link = site
        .routes()
        .signed_uri("share", &[("id", "résumé 1")], TTL)?;
    assert_eq!(link.host(), Some("reports.example"));
    assert_eq!(link.path(), "/v1/reports/r%C3%A9sum%C3%A9%201");
    let url = link.path_and_query().ok_or("missing query")?.as_str();
    let client = TestSite::new(site);
    for (method, range, status, body) in [
        (Method::GET, false, StatusCode::OK, "abcdef"),
        (Method::HEAD, false, StatusCode::OK, ""),
        (Method::GET, true, StatusCode::PARTIAL_CONTENT, "bc"),
    ] {
        let mut req = client.request(method, url);
        if range {
            req = req.header("range", "bytes=1-2");
        }
        let res = req.send().await;
        assert_eq!(res.status(), status);
        assert_eq!(
            res.header("content-type").ok_or("no type")?,
            "application/pdf"
        );
        assert!(res.header("content-disposition").is_some());
        assert_eq!(
            res.header("cache-control").ok_or("missing policy")?,
            "private, no-store"
        );
        assert_eq!(
            res.header("x-content-type-options").ok_or("no nosniff")?,
            "nosniff"
        );
        assert_eq!(res.text().await, body);
    }
    Ok(())
}

use std::sync::atomic::{AtomicUsize, Ordering};
static REDEMPTIONS: AtomicUsize = AtomicUsize::new(0);

#[bundles::route(path = "/inspect/{id}/")]
async fn inspect(_: SignedUri, files: Files) -> Result<FileResponse, Error> {
    REDEMPTIONS.fetch_add(1, Ordering::SeqCst);
    Ok(files.serve("missing").await?)
}

/// Invalid tokens, changed paths, and expired range resumes cannot reach even the first file open.
#[tokio::test]
async fn rejected_before_storage() -> TestResult {
    let dir = tempfile::tempdir()?;
    let site = Site::build(config(&dir), bundles::bundle! {inspect, share}).await?;
    let uri = site.routes().signed_uri("inspect", &[("id", "42")], TTL)?;
    let short = site
        .routes()
        .signed_uri("inspect", &[("id", "42")], Duration::from_secs(1))?;
    let query = uri.query().ok_or("no query")?;
    let client = TestSite::new(site);
    reject_mutations(&client, query).await?;
    let target = uri.path_and_query().ok_or("no target")?.as_str();
    assert_eq!(
        client.post(target).send().await.status(),
        StatusCode::METHOD_NOT_ALLOWED
    );
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let resume = short.path_and_query().ok_or("no target")?.as_str();
    assert_eq!(
        client
            .get(resume)
            .header("range", "bytes=1-")
            .send()
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(REDEMPTIONS.load(Ordering::SeqCst), 0);
    assert_eq!(
        client.get(target).send().await.status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(REDEMPTIONS.load(Ordering::SeqCst), 1);
    Ok(())
}

/// Each mutated credential or path must receive the same non-redirecting private response.
async fn reject_mutations(client: &TestSite, query: &str) -> TestResult {
    for url in [
        "/inspect/42/".into(),
        format!("/inspect/42/?{query}&{query}"),
        format!("/inspect/42/?{query}&extra=1"),
        format!("/inspect/42/?{query}X"),
        format!("/inspect/43/?{query}"),
        format!("/inspect/%34%32/?{query}"),
        format!("/inspect/42?{query}"),
        format!("/reports/42?{query}"),
        format!("/inspect/42/?{}", query.replace("v1.", "v1.0")),
        format!("/inspect/42/?{}", query.replace("v1.", "v1.1")),
        format!(
            "/inspect/42/?{}.{}",
            query.rsplit_once('.').ok_or("bad signature")?.0,
            "A".repeat(43)
        ),
    ] {
        let res = client.get(&url).send().await;
        assert_eq!(res.status(), StatusCode::FORBIDDEN);
        assert!(res.header("location").is_none());
        assert_eq!(
            res.header("cache-control").ok_or("missing policy")?,
            "private, no-store"
        );
    }
    Ok(())
}

async fn read(_: SignedUri) -> vyuh::routes::Json<bool> {
    vyuh::routes::Json(true)
}
async fn plain() -> vyuh::routes::Json<bool> {
    vyuh::routes::Json(true)
}

fn route_conf(name: &'static str, path: &'static str) -> vyuh::routes::RouteConf {
    vyuh::routes::RouteConf {
        name: name.into(),
        path: path.into(),
        ..Default::default()
    }
}

/// Direct registration enforces the same guard and refuses ambiguous resources or accidental extras.
#[tokio::test]
async fn issuance_boundaries() -> TestResult {
    use vyuh::SignedUriError::*;
    let dir = tempfile::tempdir()?;
    let site = Site::build(
        config(&dir),
        bundles::bundle([
            bundles::route(read, route_conf("read", "/{id}")),
            bundles::route(plain, route_conf("plain", "/private")),
        ]),
    )
    .await?;
    let routes = site.routes();
    reject_arguments(&routes);
    assert_eq!(routes.signed_uri("plain", &[], TTL), Err(IneligibleRoute));
    assert_eq!(
        routes.signed_uri("read", &[("id", "private")], TTL),
        Err(IneligibleRoute)
    );
    assert_eq!(routes.signed_uri("absent", &[], TTL), Err(UnknownRoute));
    let link = routes.signed_uri("read", &[("id", "x")], TTL)?;
    let client = TestSite::new(site);
    assert_eq!(
        client
            .get(link.path_and_query().ok_or("no query")?.as_str())
            .send()
            .await
            .status(),
        StatusCode::OK
    );
    Ok(())
}

/// The issuer rejects incomplete or ambiguous argument sets and invalid lifetimes.
fn reject_arguments(routes: &vyuh::routes::Routes<'_>) {
    use vyuh::SignedUriError::*;
    for value in ["", ".", "..", "a/b", "a\\b", "%2F", "a?x", "a#x", "a\nx"] {
        assert_eq!(
            routes.signed_uri("read", &[("id", value)], TTL),
            Err(InvalidPath)
        );
    }
    for args in [
        &[][..],
        &[("id", "x"), ("id", "y")],
        &[("id", "x"), ("tenant", "a")],
    ] {
        assert_eq!(routes.signed_uri("read", args, TTL), Err(InvalidPath));
    }
    for ttl in [
        Duration::ZERO,
        Duration::from_millis(500),
        Duration::from_secs(604801),
    ] {
        assert_eq!(
            routes.signed_uri("read", &[("id", "x")], ttl),
            Err(InvalidExpiry)
        );
    }
}

#[bundles::route(path = "/me")]
async fn signed_identity(_: vyuh::auth::AuthUser, _: SignedUri) -> vyuh::routes::Json<bool> {
    vyuh::routes::Json(true)
}

/// A bearer link never supplies an AuthUser, and bad links fail before other extractors.
#[tokio::test]
async fn independent_auth() -> TestResult {
    let dir = tempfile::tempdir()?;
    let site = Site::build(
        config(&dir).auth(vyuh::auth::AuthConf::development()),
        bundles::bundle! {signed_identity},
    )
    .await?;
    let link = site.routes().signed_uri("signed_identity", &[], TTL)?;
    let client = TestSite::new(site);
    assert_eq!(
        client.get("/me").send().await.status(),
        StatusCode::FORBIDDEN
    );
    let res = client
        .get(link.path_and_query().ok_or("missing target")?.as_str())
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        res.header("cache-control").ok_or("missing policy")?,
        "private, no-store"
    );
    Ok(())
}

/// Route names, configured origin and fallback keys (not per-process IDs or Host) govern verification.
#[tokio::test]
async fn rotation_and_origin() -> TestResult {
    let dir = tempfile::tempdir()?;
    let build = |conf| {
        Site::build(
            conf,
            bundles::bundle([bundles::route(read, route_conf("read", "/x"))]),
        )
    };
    let site = build(config(&dir)).await?;
    let link = site.routes().signed_uri("read", &[], TTL)?;
    let target = link.path_and_query().ok_or("missing target")?.as_str();
    let rotated = config(&dir).secret_key("new-private-integration-test-secret-for-signing");
    for (conf, status) in [
        (rotated.clone().secret_key_fallbacks([KEY]), StatusCode::OK),
        (rotated, StatusCode::FORBIDDEN),
        (
            config(&dir).public_origin("https://other.example"),
            StatusCode::FORBIDDEN,
        ),
    ] {
        let client = TestSite::new(build(conf).await?);
        assert_eq!(
            client
                .get(target)
                .header("host", "reports.example")
                .send()
                .await
                .status(),
            status
        );
    }
    let other = Site::build(
        config(&dir),
        bundles::bundle([bundles::route(read, route_conf("other", "/x"))]),
    )
    .await?;
    assert_eq!(
        TestSite::new(other).get(target).send().await.status(),
        StatusCode::FORBIDDEN
    );
    Ok(())
}

/// HTTP is loopback-development only, missing origin fails on issuance, and known keys cannot sign.
#[tokio::test]
async fn signing_configuration() -> TestResult {
    use vyuh::SignedUriError::{InsecureOrigin, MissingOrigin};
    let dir = tempfile::tempdir()?;
    let build = |conf| Site::build(conf, bundles::bundle! {share});
    let args = &[("id", "42")];
    let mut conf = config(&dir);
    conf.public_origin = None;
    assert_eq!(
        build(conf).await?.routes().signed_uri("share", args, TTL),
        Err(MissingOrigin)
    );
    for host in ["http://example.com", "http://localhost.example.org"] {
        assert_eq!(
            build(config(&dir).public_origin(host))
                .await?
                .routes()
                .signed_uri("share", args, TTL),
            Err(InsecureOrigin)
        );
    }
    for host in [
        "http://localhost:3000",
        "http://127.0.0.1",
        "http://[::1]:8080",
    ] {
        assert!(
            build(config(&dir).public_origin(host))
                .await?
                .routes()
                .signed_uri("share", args, TTL)
                .is_ok()
        );
    }
    let known = SiteConf::default().secret_key;
    for conf in [
        config(&dir).secret_key(&known),
        config(&dir).secret_key_fallbacks([known]),
    ] {
        let err = build(conf)
            .await
            .err()
            .ok_or("accepted known development secret")?;
        assert!(matches!(err, vyuh::SiteError::ConfError(_)));
        assert!(err.to_string().contains("secret_key"));
    }
    Ok(())
}

/// Unsafe templates, non-read methods and recoverable proof are invalid before serving starts.
#[tokio::test]
async fn invalid_declarations() -> TestResult {
    use vyuh::routes::Methods;
    async fn bypass(_: Result<SignedUri, StatusCode>) -> vyuh::routes::Json<bool> {
        vyuh::routes::Json(true)
    }
    let dir = tempfile::tempdir()?;
    let mut post = route_conf("post", "/x");
    post.methods = Methods::POST;
    for part in [
        bundles::route(read, post),
        bundles::route(read, route_conf("wild", "/x/{*rest}")),
        bundles::route(bypass, route_conf("optional", "/x")),
        bundles::route(read, route_conf("altered", "/x")).patch(
            vyuh::callables::PatchOp::new()
                .arg(0)
                .typed::<Files>()
                .done(),
        ),
    ] {
        assert!(
            Site::build(config(&dir), bundles::bundle([part]))
                .await
                .is_err()
        );
    }
    let mut head = route_conf("head", "/x");
    head.methods = Methods::HEAD;
    let site = Site::build(
        config(&dir),
        bundles::bundle([
            bundles::route(read, route_conf("read", "/x")),
            bundles::route(plain, head),
        ]),
    )
    .await?;
    assert_eq!(
        site.routes().signed_uri("read", &[], TTL),
        Err(vyuh::SignedUriError::IneligibleRoute)
    );
    Ok(())
}

/// Changing media type after disposition keeps the body and headers; unsafe overrides are typed errors.
#[test]
fn file_presentation() -> TestResult {
    use axum::{body::Body, response::IntoResponse};
    let file = || FileResponse::new(Body::from("content"), "application/octet-stream");
    let res = file()
        .attachment("report.pdf")?
        .content_type("text/plain; charset=utf-8")?
        .into_response();
    assert_eq!(
        res.headers().get("content-type").ok_or("missing type")?,
        "text/plain; charset=utf-8"
    );
    assert!(res.headers().contains_key("content-disposition"));
    for invalid in [
        "",
        "unknown",
        "text/*",
        "*/*",
        "application/*+json",
        "text/html\r\nx-evil: 1",
    ] {
        assert!(matches!(
            file().content_type(invalid),
            Err(vyuh::FileStorageError::InvalidContentType)
        ));
    }
    Ok(())
}

/// Expose the exact required query name (not the Rust argument) and rejection in generated docs.
#[tokio::test]
async fn signed_openapi() -> TestResult {
    let dir = tempfile::tempdir()?;
    let spec = bundles::OpenApiConf::default()
        .spec("/openapi.json")
        .public();
    let bundle = bundles::bundle! { share }.with_conf(bundles::conf().openapi(spec));
    let site = Site::build(config(&dir), bundle).await?;
    let json: serde_json::Value = TestSite::new(site)
        .get("/openapi.json")
        .send()
        .await
        .json()
        .await;
    let get = json
        .pointer("/paths/~1reports~1{id}/get")
        .ok_or("missing operation")?;
    let params = get
        .get("parameters")
        .and_then(|v| v.as_array())
        .ok_or("missing params")?;
    assert!(
        params
            .iter()
            .any(|p| p.get("name").is_some_and(|v| v == "vyuh_sig")
                && p.get("required").and_then(|v| v.as_bool()) == Some(true))
    );
    assert!(get.pointer("/responses/403").is_some());
    Ok(())
}

/// Even on successful redemption the built-in HTTP span records a path, not the bearer query.
#[tokio::test]
async fn trace_omits_signature() -> TestResult {
    use tracing::instrument::WithSubscriber;
    use tracing_subscriber::{
        Layer,
        layer::{Context, SubscriberExt},
    };
    #[derive(Default, Clone)]
    struct Inspect(std::sync::Arc<AtomicUsize>);
    impl<S: tracing::Subscriber> Layer<S> for Inspect {
        fn on_new_span(
            &self,
            attrs: &tracing::span::Attributes<'_>,
            _: &tracing::Id,
            _: Context<'_, S>,
        ) {
            if attrs.metadata().name() == "request" {
                attrs.record(
                    &mut |_: &tracing::field::Field, value: &dyn std::fmt::Debug| {
                        assert!(!format!("{value:?}").contains("vyuh_sig="));
                    },
                );
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
    }
    let dir = tempfile::tempdir()?;
    let mut conf = config(&dir);
    conf.http.trace.enabled = true;
    let site = Site::build(
        conf,
        bundles::bundle([bundles::route(read, route_conf("read", "/x"))]),
    )
    .await?;
    let link = site.routes().signed_uri("read", &[], TTL)?;
    let capture = Inspect::default();
    let client = TestSite::new(site);
    let res = client
        .get(link.path_and_query().ok_or("missing target")?.as_str())
        .send()
        .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    assert!(capture.0.load(Ordering::SeqCst) > 0);
    Ok(())
}

/// A valid signed request may hand off an unopened named file; rejection never emits a handoff header.
#[tokio::test]
async fn signed_handoff() -> TestResult {
    use axum::{body::Body, extract::ConnectInfo, http::Request};
    use std::net::{Ipv4Addr, SocketAddr};
    use tower::ServiceExt;
    let dir = tempfile::tempdir()?;
    let local = StoreBackendConf::Local {
        dir: "reports".into(),
        base_url: None,
        nginx: Some(vyuh::NginxConf {
            internal_prefix: "/_reports/".into(),
            trusted_peers: vec![Ipv4Addr::LOCALHOST.into()],
        }),
    };
    let site = Site::build(
        config(&dir).uploads(UploadConf::default().store(REPORTS, local)),
        bundles::bundle! {share},
    )
    .await?;
    let link = site
        .routes()
        .signed_uri("share", &[("id", "missing")], TTL)?;
    let valid = link.path_and_query().ok_or("missing target")?.as_str();
    for (target, allowed) in [(valid, true), ("/reports/missing", false)] {
        let request = Request::get(target)
            .extension(ConnectInfo(SocketAddr::from((Ipv4Addr::LOCALHOST, 1234))))
            .header("x-vyuh-accel", "1")
            .body(Body::empty())
            .map_err(|_| "invalid request")?;
        let response = vyuh::testing::router(&site)
            .oneshot(request)
            .await
            .map_err(|_| "router failure")?;
        if allowed {
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                response
                    .headers()
                    .get("x-accel-redirect")
                    .ok_or("no handoff")?,
                "/_reports/missing"
            );
            assert_eq!(
                response.headers().get("content-type").ok_or("no type")?,
                "application/pdf"
            );
        } else {
            assert_eq!(response.status(), StatusCode::FORBIDDEN);
            assert!(!response.headers().contains_key("x-accel-redirect"));
        }
    }
    Ok(())
}
