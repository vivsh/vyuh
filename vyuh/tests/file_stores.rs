use vyuh::{
    Error, Site, SiteConf, StoreBackendConf, StoreName, UploadConf, bundles,
    routes::{FileResponse, Files},
    testing::TestSite,
};

const REPORTS: StoreName<'static> = StoreName::new("reports");

/// R2 configuration requires a cloud feature and never enables remote listing.
#[tokio::test]
async fn r2_feature_gate() -> Result<(), String> {
    let dir = tempfile::tempdir().map_err(|err| err.to_string())?;
    let backend = StoreBackendConf::S3 {
        base_url: None,
        location: vyuh::S3Conf {
            bucket: "private-reports".into(),
            region: "auto".into(),
            endpoint: Some("https://example.r2.cloudflarestorage.com".into()),
            prefix: None,
            credential_env_prefix: None,
        },
    };
    let result = site_at(&dir, UploadConf::default().store(REPORTS, backend)).await;
    if cfg!(any(feature = "storage-r2", feature = "storage-s3")) {
        let site = result.map_err(|err| err.to_string())?;
        let reports = site
            .file_storage()
            .using(REPORTS)
            .map_err(|err| err.to_string())?;
        assert!(matches!(
            reports.list().await,
            Err(vyuh::FileStorageError::Unsupported {
                operation: "list",
                ..
            })
        ));
    } else {
        let err = result
            .err()
            .ok_or("R2 mount built without a cloud feature")?;
        assert!(err.to_string().contains("storage-r2"));
    }
    Ok(())
}

async fn site_at(dir: &tempfile::TempDir, uploads: UploadConf) -> Result<Site, vyuh::SiteError> {
    Site::build(
        SiteConf::default()
            .log_init(false)
            .project_dir(dir.path().to_string_lossy())
            .uploads(uploads),
        bundles::bundle! {report},
    )
    .await
}
fn mounts() -> UploadConf {
    UploadConf::default().store(
        REPORTS,
        StoreBackendConf::Local {
            dir: "reports".into(),
            base_url: None,
            nginx: None,
        },
    )
}
#[bundles::route(path = "/report")]
async fn report(files: Files) -> Result<FileResponse, Error> {
    Ok(files.using(REPORTS)?.serve("latest").await?)
}

/// Named delivery and idempotent deletion never consult another mount holding the same key.
#[tokio::test]
async fn named_delivery_isolated() {
    use axum::http::StatusCode;
    let dir = tempfile::tempdir().unwrap();
    let site = Site::build(
        SiteConf::default()
            .log_init(false)
            .project_dir(dir.path().to_string_lossy())
            .uploads(mounts()),
        bundles::bundle! {report},
    )
    .await
    .unwrap();
    let stores = site.file_storage();
    let named = stores.using(REPORTS).unwrap();
    stores.write("latest", b"default".as_slice()).await.unwrap();
    named.write("latest", b"report".as_slice()).await.unwrap();
    let client = TestSite::new(site.clone());
    let res = client
        .get("/report")
        .send()
        .await
        .assert_status(StatusCode::OK);
    assert_eq!(res.bytes().await.as_ref(), b"report");
    for _ in 0..2 {
        named.delete("latest").await.unwrap();
    }
    client
        .get("/report")
        .send()
        .await
        .assert_status(StatusCode::NOT_FOUND);
    assert!(stores.open("latest").await.is_ok());
    assert!(named.delete("../latest").await.is_err());
    assert!(matches!(
        stores.using(StoreName::new("absent")),
        Err(vyuh::FileStorageError::UnknownStore { .. })
    ));
}

/// Disk continuation is query-bound, bounded and lexical across several pages.
#[tokio::test]
async fn disk_pages() {
    let dir = tempfile::tempdir().unwrap();
    let site = site_at(&dir, mounts().default_store(REPORTS))
        .await
        .unwrap();
    let store = site.file_storage();
    assert_eq!(store.name(), REPORTS);
    let keys = [
        "reports/2026/z",
        "reports/2026/May",
        "reports/2026/a",
        "reports/2026-summary",
        "reports/2026/%25",
        "reports/2026/子",
        "reports/2027",
        "other",
    ];
    for key in keys {
        store.write(key, &[][..]).await.unwrap();
    }
    let actual = collect_pages(store).await;
    let mut expected: Vec<_> = keys
        .into_iter()
        .filter(|k| k.starts_with("reports/2026/"))
        .collect();
    expected.sort_unstable();
    assert_eq!(actual, expected);
    check_filters(store, keys.len()).await;
}

/// Reads every page and checks that cursors do not transfer to an adjacent query.
async fn collect_pages(store: &vyuh::FileStores) -> Vec<String> {
    let mut actual = Vec::new();
    let mut cursor = None;
    loop {
        let query = store.list().prefix("reports/2026/").limit(2);
        let query = if let Some(token) = cursor.as_deref() {
            query.after(token)
        } else {
            query
        };
        let page = query.await.unwrap();
        actual.extend(page.names.into_iter().map(String::from));
        cursor = page.next_cursor;
        let Some(token) = cursor.as_deref() else {
            break;
        };
        for invalid in [
            store.list().prefix("reports/2026").limit(2),
            store.list().prefix("reports/2026/").limit(1),
            store
                .using(vyuh::DEFAULT_STORE)
                .unwrap()
                .list()
                .prefix("reports/2026/")
                .limit(2),
        ] {
            assert!(matches!(
                invalid.after(token).await,
                Err(vyuh::FileStorageError::InvalidCursor)
            ));
        }
    }
    actual
}

/// Root, partial, absent, and invalid prefixes remain distinct.
async fn check_filters(store: &vyuh::FileStorage, count: usize) {
    assert_eq!(
        store
            .list()
            .prefix("reports/2026")
            .await
            .unwrap()
            .names
            .len(),
        6
    );
    assert!(
        store
            .list()
            .prefix("REPORTS/2026/")
            .await
            .unwrap()
            .names
            .is_empty()
    );
    assert_eq!(store.list().await.unwrap().names.len(), count);
    assert!(
        store
            .list()
            .prefix("not-created/")
            .await
            .unwrap()
            .next_cursor
            .is_none()
    );
    for bad in ["/", "../", "a//b", "a/./", "a\\b", ".vyuh-stage-x/"] {
        assert!(store.list().prefix(bad).await.is_err());
    }
    for limit in [0, 1001] {
        assert!(store.list().limit(limit).await.is_err());
    }
    assert!(store.list().after("tampered").await.is_err());
}

/// Duplicate names, missing default mounts and nested roots fail before startup.
#[tokio::test]
async fn invalid_mounts() {
    let dir = tempfile::tempdir().unwrap();
    for (name, root) in [
        ("reports", "other"),
        ("default", "other"),
        ("bad name", "other"),
        ("nested", "reports/child"),
        ("alias", "REPORTS/child"),
    ] {
        let conf = mounts().store(
            StoreName::new(name),
            StoreBackendConf::Local {
                dir: root.into(),
                base_url: None,
                nginx: None,
            },
        );
        assert!(site_at(&dir, conf).await.is_err());
    }
    assert!(
        site_at(&dir, mounts().default_store(StoreName::new("missing")))
            .await
            .is_err()
    );
    assert!(!dir.path().join("reports").exists());
}

/// The proxy marker is authorized for the named object's store, never the default's peer list.
#[tokio::test]
async fn named_proxy_policy() {
    use axum::{
        body::Body,
        extract::ConnectInfo,
        http::{Request, StatusCode},
    };
    use tower::ServiceExt;
    let dir = tempfile::tempdir().unwrap();
    let proxy = |ip, prefix: &str| vyuh::NginxConf {
        internal_prefix: prefix.into(),
        trusted_peers: vec![ip],
    };
    let local = std::net::Ipv4Addr::LOCALHOST.into();
    let other = std::net::Ipv4Addr::new(192, 0, 2, 1).into();
    let conf = UploadConf {
        nginx: Some(proxy(local, "/_default/")),
        ..Default::default()
    }
    .store(
        REPORTS,
        StoreBackendConf::Local {
            dir: "reports".into(),
            base_url: None,
            nginx: Some(proxy(other, "/_reports/")),
        },
    );
    let site = site_at(&dir, conf).await.unwrap();
    for (ip, status, header) in [
        (local, StatusCode::NOT_FOUND, None),
        (other, StatusCode::OK, Some("/_reports/latest")),
    ] {
        let req = Request::get("/report")
            .header("X-Vyuh-Accel", "1")
            .extension(ConnectInfo(std::net::SocketAddr::new(ip, 80)))
            .body(Body::empty())
            .unwrap();
        let res = vyuh::testing::router(&site).oneshot(req).await.unwrap();
        assert_eq!(res.status(), status);
        assert_eq!(
            res.headers()
                .get("X-Accel-Redirect")
                .map(|v| v.to_str().unwrap()),
            header
        );
    }
}

/// An S3 mount never lists (or falls back to disk), even when the provider cannot be reached.
#[cfg(feature = "storage-s3")]
#[tokio::test]
async fn remote_listing_unsupported() {
    let config = |prefix| StoreBackendConf::S3 {
        base_url: None,
        location: vyuh::S3Conf {
            bucket: "private".into(),
            region: "us-east-1".into(),
            endpoint: Some("http://127.0.0.1:1".into()),
            prefix: None,
            credential_env_prefix: prefix,
        },
    };
    let dir = tempfile::tempdir().unwrap();
    let site = site_at(&dir, UploadConf::default().store(REPORTS, config(None)))
        .await
        .unwrap();
    assert!(
        matches!(site.file_storage().using(REPORTS).unwrap().list().await,
        Err(vyuh::FileStorageError::Unsupported{store,operation:"list",..}) if store=="reports")
    );
    assert!(
        site_at(
            &dir,
            UploadConf::default().store(REPORTS, config(Some("MISSING_FIXTURE_47D8_".into())))
        )
        .await
        .is_err()
    );
}

/// Exercises a named S3 and a local default with the same key and independent content and deletion.
#[cfg(feature = "storage-s3")]
#[tokio::test]
#[ignore = "requires a disposable VYUH_TEST_S3_ENDPOINT and FILE_TEST_AWS_ credentials"]
async fn mixed_mounts() {
    use tokio::io::AsyncReadExt;
    let dir = tempfile::tempdir().unwrap();
    let conf = UploadConf::default().store(
        REPORTS,
        StoreBackendConf::S3 {
            base_url: None,
            location: vyuh::S3Conf {
                bucket: "vyuh-contract".into(),
                region: "us-east-1".into(),
                endpoint: Some(std::env::var("VYUH_TEST_S3_ENDPOINT").unwrap()),
                prefix: Some(vyuh::StorageName::new(uuid::Uuid::now_v7().to_string()).unwrap()),
                credential_env_prefix: Some("FILE_TEST_".into()),
            },
        },
    );
    let site = site_at(&dir, conf).await.unwrap();
    let default = site.file_storage();
    let remote = default.using(REPORTS).unwrap();
    default.write("latest", b"disk".as_slice()).await.unwrap();
    remote.write("latest", b"cloud".as_slice()).await.unwrap();
    let client = TestSite::new(site.clone());
    assert_eq!(
        client
            .get("/report")
            .send()
            .await
            .assert_status(axum::http::StatusCode::OK)
            .bytes()
            .await
            .as_ref(),
        b"cloud"
    );
    for _ in 0..2 {
        remote.delete("latest").await.unwrap();
    }
    client
        .get("/report")
        .send()
        .await
        .assert_status(axum::http::StatusCode::NOT_FOUND);
    let mut text = String::new();
    default
        .open("latest")
        .await
        .unwrap()
        .read_to_string(&mut text)
        .await
        .unwrap();
    assert_eq!(text, "disk");
}

/// Private staging files and symlinked subtrees never appear as stored names.
#[cfg(unix)]
#[tokio::test]
async fn listing_stays_confined() {
    let dir = tempfile::tempdir().unwrap();
    let site = site_at(&dir, mounts()).await.unwrap();
    let store = site.file_storage();
    store.write("visible", b"bytes".as_slice()).await.unwrap();
    let root = dir.path().join("uploads");
    std::fs::write(root.join(".vyuh-stage-test"), b"pending").unwrap();
    std::os::unix::fs::symlink(dir.path(), root.join("outside")).unwrap();
    assert_eq!(store.list().await.unwrap().names.len(), 1);
    assert!(
        store
            .list()
            .prefix("outside/")
            .await
            .unwrap()
            .names
            .is_empty()
    );
}

/// Tagged store configuration rejects cross-backend delivery options.
#[test]
fn store_config_roundtrip() {
    use serde_json::{from_value, json, to_value};
    for mut value in [
        json!({"name":"r","backend":"s3","region":"auto","bucket":"x","base_url":"https://example.test"}),
        json!({"name":"l","backend":"local","dir":"tmp"}),
    ] {
        let conf: vyuh::NamedStoreConf = from_value(value.clone()).unwrap();
        let again = to_value(conf).unwrap();
        assert_eq!(again["backend"], value["backend"]);
        value["unexpected"] = json!(1);
        assert!(from_value::<vyuh::NamedStoreConf>(value).is_err());
    }
}
