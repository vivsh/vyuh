use super::*;

/// Revocation writes to the invoking site's pool, and a failed write returns no logout response.
#[tokio::test]
async fn revoke_uses_invoking_site() -> Result<(), AuthError> {
    let auth = AuthConf::default().provider(
        DEFAULT_AUTH_PROVIDER,
        TokenProvider::new(Jwt::hs256_site_secret())
            .access(TokenConf::cookie("access"))
            .without_refresh()
            .lifecycle(DatabaseRevoker),
    );
    let site = build_site(auth.clone()).await?;
    let other = build_site(auth).await?;
    create_revocations(&other).await?;

    let provider = site.auth().using(DEFAULT_AUTH_PROVIDER);
    let login = provider.issue(AuthUser::new("user-1"), &[REPORTS]).await?;
    let request = axum::http::Request::builder()
        .header("cookie", format!("access={}", login.credentials().access()))
        .body(())
        .map_err(auth_error)?;
    let (parts, _) = request.into_parts();
    assert!(matches!(
        provider.logout(&site, &parts).await,
        Err(AuthError::ProviderUnavailable)
    ));

    create_revocations(&site).await?;
    let response = provider.logout(&site, &parts).await?.into_response();
    assert_eq!(response.headers().get_all("set-cookie").iter().count(), 2);
    assert_eq!(revocation_count(&site).await?, 1);
    assert_eq!(revocation_count(&other).await?, 0);
    Ok(())
}

struct DatabaseRevoker;

impl TokenLifecycle for DatabaseRevoker {
    async fn validate(&self, _: &AuthToken) -> Result<(), AuthError> {
        Ok(())
    }

    async fn rotate(&self, _: &AuthToken, _: &RefreshMetadata) -> Result<(), AuthError> {
        Err(AuthError::UnsupportedProviderCapability)
    }

    async fn revoke(&self, site: &Site, token: &AuthToken) -> Result<(), AuthError> {
        sqlx::query("INSERT INTO test_revocations (subject) VALUES (?)")
            .bind(token.subject())
            .execute(site.db().as_sqlx())
            .await
            .map_err(|_| AuthError::ProviderUnavailable)?;
        Ok(())
    }
}

async fn build_site(auth: AuthConf) -> Result<Site, AuthError> {
    let database = vyuh::db::DbConf::from_url("sqlite::memory:").map_err(auth_error)?;
    Site::build(
        config().auth(auth).database(database),
        bundles::Bundle::default(),
    )
    .await
    .map_err(auth_error)
}

async fn create_revocations(site: &Site) -> Result<(), AuthError> {
    sqlx::query("CREATE TABLE test_revocations (subject TEXT NOT NULL)")
        .execute(site.db().as_sqlx())
        .await
        .map_err(auth_error)?;
    Ok(())
}

async fn revocation_count(site: &Site) -> Result<i64, AuthError> {
    sqlx::query_scalar("SELECT COUNT(*) FROM test_revocations")
        .fetch_one(site.db().as_sqlx())
        .await
        .map_err(auth_error)
}

/// A failed state write cannot issue credentials, and only one concurrent completion can succeed.
#[tokio::test]
async fn consume_uses_invoking_site() -> Result<(), AuthError> {
    let method = PasswordLogin::new(TestPasswords).then(MfaLogin::new(TestFactors).totp());
    let auth = AuthConf::development()
        .method(PASSWORD_MFA, method)
        .login_state_store(DatabaseLoginStates);
    let site = build_site(auth.clone()).await?;
    let other = build_site(auth).await?;
    create_login_states(&other).await?;

    let login = site.auth().using(DEFAULT_AUTH_PROVIDER).via(PASSWORD_MFA);
    let challenge = login
        .begin(
            &site,
            PasswordCredentials::new("user@example.com", "correct-password"),
            &[REPORTS],
        )
        .await?;
    let token = challenge.token().ok_or(AuthError::InvalidLoginState)?;
    assert!(matches!(
        login
            .complete(&site, MfaResponse::totp(token, "123456"))
            .await,
        Err(AuthError::ProviderUnavailable)
    ));

    create_login_states(&site).await?;
    let (first, second) = tokio::join!(
        login.complete(&site, MfaResponse::totp(token, "123456")),
        login.complete(&site, MfaResponse::totp(token, "123456")),
    );
    assert!(matches!(
        (first, second),
        (Ok(_), Err(AuthError::InvalidLoginState)) | (Err(AuthError::InvalidLoginState), Ok(_))
    ));
    assert_eq!(login_state_count(&site).await?, 1);
    assert_eq!(login_state_count(&other).await?, 0);
    Ok(())
}

pub(super) struct DatabaseLoginStates;

impl LoginStateStore for DatabaseLoginStates {
    async fn consume(
        &self,
        site: &Site,
        state_id: &str,
        expires_at: i64,
    ) -> Result<bool, AuthError> {
        sqlx::query(
            "INSERT INTO test_login_states (id, expires_at) VALUES (?, ?) ON CONFLICT (id) DO NOTHING",
        )
        .bind(state_id)
        .bind(expires_at)
        .execute(site.db().as_sqlx())
        .await
        .map(|written| written.rows_affected() == 1)
        .map_err(|_| AuthError::ProviderUnavailable)
    }
}

pub(super) async fn create_login_states(site: &Site) -> Result<(), AuthError> {
    sqlx::query(
        "CREATE TABLE test_login_states (id TEXT PRIMARY KEY, expires_at INTEGER NOT NULL)",
    )
    .execute(site.db().as_sqlx())
    .await
    .map_err(auth_error)?;
    Ok(())
}

pub(super) async fn login_state_count(site: &Site) -> Result<i64, AuthError> {
    sqlx::query_scalar("SELECT COUNT(*) FROM test_login_states")
        .fetch_one(site.db().as_sqlx())
        .await
        .map_err(auth_error)
}
