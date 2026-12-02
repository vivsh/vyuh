//! Dependency contract for the native ListObjectsV2 API.
#![cfg(feature = "storage-s3")]
use axum::{Router, extract::Query, http::StatusCode, routing::get};
use object_store::{
    aws::AmazonS3Builder,
    list::{PaginatedListOptions, PaginatedListStore},
};
use std::collections::HashMap;

async fn list(Query(query): Query<HashMap<String, String>>) -> (StatusCode, &'static str) {
    match query.get("prefix").map(String::as_str) {
        Some("reports/2026")
            if query.get("max-keys").is_some_and(|s| s == "2")
                && !query.contains_key("delimiter") =>
        {
            (
                StatusCode::OK,
                "<ListBucketResult><NextContinuationToken>page2</NextContinuationToken></ListBucketResult>",
            )
        }
        Some("reports/2026/")
            if query
                .get("continuation-token")
                .is_some_and(|s| s == "page2") =>
        {
            (StatusCode::OK, "<ListBucketResult/>")
        }
        Some("denied") => (
            StatusCode::FORBIDDEN,
            "<Error><Code>AccessDenied</Code></Error>",
        ),
        Some("unsupported") => (
            StatusCode::NOT_IMPLEMENTED,
            "<Error><Code>NotImplemented</Code></Error>",
        ),
        _ => (
            StatusCode::BAD_REQUEST,
            "<Error><Code>InvalidContinuationToken</Code></Error>",
        ),
    }
}

/// Confirms raw prefix handling and detects when the SDK starts exposing actionable list errors.
#[tokio::test]
#[ignore = "binds an ephemeral loopback listener; no cloud credentials or bucket needed"]
async fn list_sdk_contract() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(listener, Router::new().route("/bucket", get(list))).await
    });
    let client = AmazonS3Builder::new()
        .with_endpoint(endpoint)
        .with_allow_http(true)
        .with_access_key_id("fixture")
        .with_secret_access_key("fixture")
        .with_bucket_name("bucket")
        .with_region("us-east-1")
        .with_retry(object_store::RetryConfig {
            max_retries: 0,
            ..Default::default()
        })
        .build()
        .unwrap();
    let first = client
        .list_paginated(
            Some("reports/2026"),
            PaginatedListOptions {
                max_keys: Some(2),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(first.page_token.as_deref(), Some("page2"));
    assert!(
        client
            .list_paginated(
                Some("reports/2026/"),
                PaginatedListOptions {
                    page_token: first.page_token,
                    ..Default::default()
                }
            )
            .await
            .unwrap()
            .page_token
            .is_none()
    );
    for prefix in ["denied", "unsupported", "invalid"] {
        let error = client
            .list_paginated(Some(prefix), Default::default())
            .await
            .unwrap_err();
        assert!(
            matches!(error, object_store::Error::Generic { .. }),
            "{error}"
        );
    }
    server.abort();
}
