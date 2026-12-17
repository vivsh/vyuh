# Authentication

Vyuh authentication is built around complete credential providers. A provider owns how an
access credential is authenticated, whether refresh is supported, how both
credentials are encoded and delivered, and which application checks run after
cryptographic verification. Handlers see the same `AuthUser` regardless of the
provider or token format.

Identity proof is a separate, composable layer. Named login methods support
password and HTTP Basic token exchange, password plus MFA, and federated
Authorization Code login. Applications still own user rows, password and
factor storage, account linking, and every authentication route.

The optional built-in console uses ordinary configured access credentials. Issue
the public `console::CONSOLE_AUDIENCE` alongside the application audience, then
use `ConsoleConf::access(...)` to decide which authenticated users may enter.
Console never adds private providers, credentials, or login routes. See
[Console](console.md).

## Audiences and identity

An `Audience` names an API surface. Declare it once and use the same descriptor
when issuing credentials and composing protected bundles:

```rust
use vyuh::auth::{Audience, AuthUser};
use vyuh::prelude::*;

const API: Audience = Audience::new("api");
const REPORTS: Audience = Audience::new("reports");

async fn me(user: AuthUser) -> Json<String> {
    Json(user.subject().to_owned())
}

let api = bundles::bundle! { me }
    .with_conf(bundles::conf().audience(API));
```

Audience names are validated during site construction and credential issuance.
Duplicate audiences in presented tokens are rejected. An audience controls where a
credential is accepted; scopes control what the identity may do within that
surface.

Vyuh safely maps omitted audiences to `DEFAULT_AUDIENCE` (`"default"`). This
keeps existing Django applications concise without making an audience-less
token unrestricted:

```rust
// Both use the configured default audience.
site.auth()
    .using(DEFAULT_AUTH_PROVIDER)
    .issue(user, &[])
    .await?;
let routes = bundles::bundle! { me };

// Applications can choose a more meaningful default.
let auth = AuthConf::default().default_audience(API);
```

A legacy authenticated token with no `aud` claim owns only that default. An
explicit `aud: []` is invalid, and the default is never added to explicitly
listed audiences. Applications that require every route and call site to name
an audience use `AuthConf::require_explicit_audiences()`; site construction then
rejects authenticated routes without `BundleConf::audience(...)`, and empty login or
issuance audience slices fail.

Construct identities with exact application scopes:

```rust
use vyuh::auth::Scope;

const USERS_READ: Scope = Scope::of("users:read");
const USERS_WRITE: Scope = Scope::of("users:write");

let user = AuthUser::new("user-123")
    .with_scope(USERS_READ);

let editor = AuthUser::new("user-456")
    .with_scopes([USERS_READ, USERS_WRITE]);

let restored = AuthUser::new("user-789")
    .with_scopes(database_scopes);
```

`AuthUser` exposes its stable `subject`, normalized scopes, and optional accepting
provider. A newly constructed identity has no provider; successful authentication
records the provider that accepted it. A token
or key verifier can attach request-only data with `with_extra`; handlers recover
it with `extra::<T>()`. Extras are not serialized into tokens and are redacted
from diagnostics. `without_extra()` removes only this runtime data; provider and
assurance metadata remain intact.

Use `Scope::of(...)` for allocation-free static declarations and `Scope::new(...)`
for dynamically owned `Arc<str>` values. Identity scopes are sorted and
deduplicated, so exact membership uses allocation-free binary search. Scope
construction and identity builders are infallible; login, decoding, and verifier
terminals reject malformed trusted collections. Vyuh fixes the defensive limit at
128 distinct scopes and 8 KiB of canonical scope data.

### Scope authorization

Declare static rules and extract `Permit<R>` directly in handlers:

```rust
use vyuh::auth::{Permit, Scope, ScopeExpr, ScopeRule};

const USERS_READ: Scope = Scope::of("users:read");
const USERS_WRITE: Scope = Scope::of("users:write");
const MANAGE_USERS: &[Scope] = &[USERS_READ, USERS_WRITE];

struct ManageUsers;

impl ScopeRule for ManageUsers {
    const EXPR: ScopeExpr = ScopeExpr::all(MANAGE_USERS);
}

async fn update_user(permit: Permit<ManageUsers>) -> Json<String> {
    Json(permit.user().subject().to_owned())
}
```

`ScopeExpr::all` requires every scope; `ScopeExpr::any` requires one. Scope
checks are exact and case-sensitive. Rules are flat, static, validated at site
construction, and recorded in operation metadata. An operation declares at most
one flat permit rule. There is no global scope
registry, wildcard matching, or route-configuration authorization language.

`Option<Permit<R>>` returns `None` only when no credential is present. A valid
identity missing the required scopes remains a `403`; malformed or expired
credentials remain authentication failures.

### Authentication assurance

`AuthenticationContext` describes how and when the current identity was
proven. It is not a separate route extractor. A protected handler obtains it
from its extracted `AuthUser`:

```rust
async fn assurance(user: AuthUser) -> Json<bool> {
    let authentication = user.authentication();
    Json(authentication.has_method("totp"))
}
```

The context exposes:

- `auth_time() -> Option<DateTime<Utc>>`, the time identity proof completed;
- `methods()`, authenticated method-reference names such as `password`, `oidc`,
  or `totp`;
- `has_method(name)`, a convenient method-reference check;
- `acr()`, an optional authentication-context class asserted by the login
  method or external identity provider.

`auth_time` is optional because opaque keys and externally decoded credentials
may not provide a trustworthy proof time. Credentials created through Vyuh
login methods carry their authenticated assurance through access-token issuance
and refresh. Assurance describes identity proof; audiences and scopes remain the
authorization controls.

## Account resolution

All account-resolution callbacks receive `&Site` immediately after `&self`:
`TokenVerifier::verify`, `KeyVerifier::verify`, `OAuthIdentityMapper::map`,
`IdTokenMapper::map`, `FederatedUserMapper::map`, `PasswordVerifier::verify`,
`MfaVerifier::methods` and `verify`, `EmailLoginResolver::resolve`, and
`OtpLoginResolver::resolve`. They may await account lookups through `site.db()`.
The site is borrowed from the invoking operation and is never retained by auth
configuration or callback runtimes. Token and federated mappers run after
provider proof validation; passwordless completion re-resolves the account after
proof consumption. `TokenClaims` and codecs remain context-free format adapters.

## Login methods

`AuthProvider` answers *which credential system issues the result*.
`LoginMethod` answers *how identity is proven*. Select them consistently:

```rust
const PASSWORD: LoginMethod<PasswordCredentials> =
    LoginMethod::new("password");

let auth = AuthConf::development().method(
    PASSWORD,
    PasswordLogin::new(AccountPasswords),
);

site.auth()
    .using(DEFAULT_AUTH_PROVIDER)
    .via(PASSWORD)
    .login(&site, credentials, &[API])
    .await?;
```

For a non-default token provider, compose both selectors:

```rust
site.auth()
    .using(APP_AUTH)
    .via(PASSWORD)
    .login(&site, credentials, &[API])
    .await?;
```

`using` and `via` are infallible selectors. They retain typed descriptors;
provider names, registrations, method types, and capabilities are checked by
the terminal `login`, `begin`, `complete`, `refresh`, or `logout` operation.
Configuration itself is validated by `Site::build`.

One-step methods expose `login`. Inherently multi-step methods expose only
`begin` and `complete`; the type system prevents completing password or Basic
login and prevents using one-step `login` on federated login or MFA. Login methods are
registered centrally through `AuthConf::method`; route bundles do not repeat
that registration as runtime or documentation metadata.

### Password and Basic exchange

Applications implement `PasswordVerifier`, returning an `AuthUser` only after
safe account lookup and password verification. Both body credentials and Basic
exchange can share that verifier:

```rust
let auth = AuthConf::development()
    .method(PASSWORD, PasswordLogin::new(AccountPasswords))
    .method(BASIC, BasicLogin::new(AccountPasswords));
```

`BasicCredentials` extracts `Authorization: Basic`, but only on the login route
that requests it. Basic is exchanged for the normal access/refresh pair and is
never accepted by protected `AuthUser` handlers.

### Password plus MFA

Compose the primary verifier with application-owned factor verification:

```rust
const PASSWORD_MFA: LoginMethod<PasswordCredentials, MfaResponse> =
    LoginMethod::new("password-mfa");

let method = PasswordLogin::new(AccountPasswords).then(
    MfaLogin::new(AccountFactors).totp().recovery_codes(),
);

let auth = AuthConf::development()
    .method(PASSWORD_MFA, method)
    .login_state_store(LoginStates);
```

The first route calls `begin(credentials, &[API])` and returns
`LoginChallenge`. The completion route calls
`complete(&site, MfaResponse::totp(challenge, code))`. No credential is issued before
the factor succeeds. `AuthConf::login_state_store` is required and atomically
consumes continuation IDs before successful completion.

### Federated login

Enable the `federated` feature and register one generic OIDC or provider-preset
method:

```rust
let google = FederatedLogin::google()
    .client_id("client-id")
    .client_secret(KeySource::env("GOOGLE_CLIENT_SECRET"))
    .redirect_uri("https://example.com/auth/google/callback")
    .mapper(GoogleAccountMapper);
```

`FederatedLogin::oidc(issuer)`, `google()`, `github()`, and `facebook()` share
the same `begin` and `complete` handler API. The start route calls
`using(APP_AUTH).via(GOOGLE).begin(&site, FederatedStart::new(), &[API])`; the callback
calls `using(APP_AUTH).via(GOOGLE).complete(&site, callback)`. OIDC and Google validate discovery,
Authorization Code, PKCE-S256, state, nonce, ID-token signature, issuer,
audience, expiry, and access-token hash. GitHub and Facebook use their
provider-specific code exchange and bounded authenticated profile APIs. A
mapper is always required and provider access tokens are never exposed.

Account mappers borrow the invoking `Site`, so they can query `site.db()` without
keeping a pool in their own fields:

```rust,ignore
impl FederatedUserMapper for GoogleAccountMapper {
    async fn map(
        &self,
        site: &Site,
        identity: &FederatedIdentity,
    ) -> Result<AuthUser, AuthError> {
        resolve_google_account(site.db(), identity.subject()).await
    }
}
```

Login terminals borrow the invoking site: `login(&site, credentials, audiences)`,
`begin(&site, input, audiences)`, and `complete(&site, input)`. Refresh and
logout similarly use `refresh(&site, parts)` and `logout(&site, parts)`.
Pass the same site used to select the provider. `issue(user, audiences)` does
not need a site argument.

MFA and federated continuation state is AES-256-GCM sealed with a domain-separated
site-secret key. New state uses the active secret and in-flight state accepts
configured fallback secrets during rotation. The state binds login method,
credential provider, audiences, and expiry.

`LoginStateStore::consume(&self, site: &Site, state_id: &str, expires_at: i64)`
can use `site.db()` to atomically record the first use. Completion checks the
proof and runs the mapper or factor verifier before consuming the state. A
replay or store error prevents credential issuance; the store does not make
those earlier callbacks execute only once.

### Passwordless email and phone login

Passwordless methods use the same typed `begin` and `complete` operations as
MFA and federated login. They authenticate existing accounts only: application
resolvers return `Option<AuthUser>`, so account creation and account linking
remain application-owned.

```rust
const OTP: LoginMethod<PasswordlessAddress, Otp> =
    LoginMethod::new("otp");

let auth = AuthConf::development()
    .passwordless_store(LoginChallenges)
    .method(
        OTP,
        OtpLogin::new(AccountResolver)
            .policy(OtpPolicy::numeric(8)),
    );
```

The same OTP method accepts `PasswordlessAddress::email(...)` and
`PasswordlessAddress::phone(...)`. Email input requires the `email` feature;
phone input must already be canonical E.164. Vyuh never delivers an OTP.
Instead, the initiating handler deliberately takes its redacted delivery value,
adds any application context, and sends it through the application's own mail,
SMS, or other channel:

```rust
let mut challenge = site.auth()
    .using(DEFAULT_AUTH_PROVIDER)
    .via(OTP)
    .begin(&site, PasswordlessAddress::email(input.email), &[API])
    .await?;

if let Some(otp) = challenge.take_otp_delivery() {
    send_login_email(input.email, otp.code(), otp.expires_in()).await?;
}

Ok(challenge)
```

`OtpPolicy::numeric(6)` is the default. Vyuh also supports bounded numeric and
Crockford Base32 policies, while retaining cryptographically secure code
generation. OTP values are never included in challenge JSON, logs, errors,
Console, OpenAPI, or metrics.

Magic links require an explicit absolute HTTPS callback URL and expose the
generated URL only to the handler that began the flow:

```rust
const EMAIL_LINK: LoginMethod<EmailAddress, MagicLinkCallback> =
    LoginMethod::new("email-link");

let link = MagicLinkLogin::new(AccountEmails)
    .callback_url("https://app.example.com/auth/email/callback");
```

Applications own routes and delivery. Magic links are stateful and one-time by
default. A magic-link start exposes
`challenge.magic_link_url()` only to the initiating handler, which may render
any branded email with arbitrary application context. Reusable links require the
deliberate `.stateless(UnsafeReusableMagicLinks::allow())` acknowledgement.
OTP delivery values are redacted and never
returned in HTTP challenge JSON. Unknown and known identifiers receive the
same acknowledgement.

`PasswordlessStore` is mandatory for OTP and stateful magic-link flows. It
atomically creates/suppresses challenges, limits proof attempts, and consumes a
successful proof exactly once. Vyuh passes only opaque IDs, keyed proof digests,
sealed state, and issue limits to that store; it never persists raw OTPs, links,
or identity details. The fixed defaults are a 15-minute magic link, a 10-minute
OTP, five verification attempts, 60-second resend delay, and five proof issues
per principal per hour.

Unknown and known addresses receive the same challenge response. An OTP
delivery value is available only for a resolved account; handlers must preserve
the generic response rather than turning that difference into account
enumeration. Vyuh intentionally includes no provider-specific email/SMS
integration, background delivery retries, passwordless signup, or passwordless
MFA composition.

## Deliberate development JWT provider

`AuthConf::default()` registers no providers. For local development and examples,
`AuthConf::development()` deliberately installs the framework JWT provider using
HS256 and `SiteConf.secret_key`. It issues a one-hour access token and a seven-day
refresh token:

```rust
use vyuh::auth::{AuthConf, AuthUser, LoginResponse};
use vyuh::prelude::*;

async fn login(site: Site) -> Result<LoginResponse, Error> {
    let user = AuthUser::new("user-123");
    Ok(site.auth()
        .using(DEFAULT_AUTH_PROVIDER)
        .issue(user, &[API])
        .await?)
}

let conf = SiteConf::default()
    .secret_key("replace-with-at-least-32-random-characters")
    .auth(AuthConf::development());
```

`issue` trusts an already established `AuthUser`; it performs no identity proof.
`login` is reserved for a configured proof method selected through `.via(...)`.
Vyuh adds neither operation as an implicit route.

For multiple API surfaces, pass one slice:

```rust
site.auth()
    .using(DEFAULT_AUTH_PROVIDER)
    .issue(user, &[API, REPORTS])
    .await?;
```

There is no `issue_many` operation and no separate refresh provider.
`TokenKind::Access` and `TokenKind::Refresh` distinguish the two credentials
inside one provider.

## Refresh

Vyuh supplies refresh behavior, while the application chooses and registers the
route:

```rust
use axum::extract::Request;

async fn refresh(site: Site, request: Request) -> Result<LoginResponse, Error> {
    let (parts, _) = request.into_parts();
    Ok(site.auth()
        .using(DEFAULT_AUTH_PROVIDER)
        .refresh(&site, &parts)
        .await?)
}
```

Every credential operation selects a provider explicitly:

```rust
site.auth()
    .using(APP_AUTH)
    .refresh(&site, &parts)
    .await?;
```

Refresh extracts only the selected provider's refresh credential, verifies its format and
`TokenKind`, validates time, provider, audience, and lifecycle state, then runs
the provider's `TokenVerifier`. Refresh accepts no audience argument and
preserves the refresh token's complete audience set. The result contains a new
access token and a rotated refresh token with the same family identifier.

Stateless rotation is the default: an old refresh token remains valid until it
expires. Add a `TokenLifecycle` to atomically consume token IDs, detect replay,
and revoke a refresh family when the application needs stateful rotation.

## `LoginResponse`

`LoginResponse` implements `IntoResponse` and keeps body data separate from
credential delivery:

```rust
let login = site.auth()
    .using(DEFAULT_AUTH_PROVIDER)
    .issue(user, &[API])
    .await?;

let access = login.credentials().access();
let refresh = login.credentials().refresh();

let login = login.data(serde_json::json!({ "user": "user-123" }));
assert_eq!(login.data_ref()["user"], "user-123");
login.write(&mut response);
```

For body-delivered tokens, the default JSON contains `access_token`, optional
`refresh_token`, scheme-derived `token_type`, and `expires_in`. `token_type` is
omitted for cookie, query, and scheme-less locations. Cookie-delivered values
are omitted. When every credential is delivered by cookie, the body is
`{ "ok": true }`. Replacing the body with `.data(value)` does not discard
cookies or response headers.

`Credentials` deliberately exposes values only through `access()` and
`refresh()`. It does not implement `Debug`, `Display`, or `Serialize`.

## Complete token providers

An `AuthProvider` name beginning with `vyuh-` is reserved for framework-owned providers and is
rejected when the site is built. Application providers should use an
application-specific name such as `app-auth` or `partner-token`.

Use `AuthConf::default()` when no implicit provider is wanted. An `AuthProvider`
is a stable name for one complete configured authentication system:

```rust
use chrono::Duration;
use vyuh::auth::{
    AuthConf, AuthProvider, CookieConf, Jwt, TokenConf, TokenProvider,
};

const APP_AUTH: AuthProvider = AuthProvider::new("app-auth");

let auth = AuthConf::default().provider(
    APP_AUTH,
    TokenProvider::new(Jwt::hs256_site_secret())
        .access(TokenConf::bearer().ttl(Duration::minutes(15)))
        .refresh(
            TokenConf::cookie(CookieConf::new("refresh_token"))
                .ttl(Duration::days(30)),
        ),
);
```

Select it for login or refresh without changing the operation shape:

```rust
site.auth()
    .using(APP_AUTH)
    .issue(user, &[API])
    .await?;

site.auth()
    .using(APP_AUTH)
    .refresh(&site, &parts)
    .await?;
```

Credential issuance, method login, refresh, and logout have no unselected
provider convenience. Every terminal chain begins with `using(PROVIDER)`, so
provider choice remains visible at the call site.

### Audience-scoped providers

Access credential selectors are unique per local Vyuh audience, not globally.
OAuth resource servers and identity-token providers already declare their local
audiences through `resource(...)`. Token and opaque-key providers may restrict
their route coverage explicitly:

```rust
let auth = AuthConf::default()
    .provider(
        REPORTS_AUTH,
        TokenProvider::new(Jwt::hs256_site_secret())
            .audiences([REPORTS]),
    )
    .provider(
        ADMIN_AUTH,
        TokenProvider::new(Jwt::hs256_site_secret())
            .audiences([ADMIN]),
    );
```

Both providers may use `Authorization: Bearer` because their audience sets do
not overlap. Vyuh resolves the route audience first and dispatches directly to
the one matching provider; it never decodes a token merely to discover its
issuer. The same selector on overlapping audiences fails `Site::build`.

Omitting `.audiences(...)` keeps a token or key provider unrestricted. An
unrestricted provider therefore conflicts with every same-selector provider,
which preserves conservative behavior for existing configurations. Explicit
login and refresh operations also reject audiences outside the selected
provider's declared coverage.

Refresh selectors may be reused across providers because refresh and logout are
always default-provider or `.using(PROVIDER)` operations. They are never used
for automatic provider discovery.

Call `.without_refresh()` for access-only providers. Access and refresh may use
different formats while remaining one provider:

```rust
use vyuh::auth::DjangoSigning;

let provider = TokenProvider::new(Jwt::hs256_site_secret())
    .access(TokenConf::bearer().ttl(Duration::minutes(15)))
    .refresh(
        TokenConf::cookie("refresh_token")
            .ttl(Duration::days(30))
            .codec(DjangoSigning::site_secret()),
    );
```

`TokenConf` owns location, delivery, lifetime, optional codec override, CSRF
policy, and a bounded pre-decode credential-size limit.

Construct only valid source/delivery combinations directly:

```rust
TokenConf::bearer();
TokenConf::header("x-auth-token");
TokenConf::header_with_scheme("authorization", "Token");
TokenConf::cookie(CookieConf::new("auth_token"));
TokenConf::query("token", UnsafeQueryCredentials::allow());

// Extraction and response delivery are independent when requested explicitly.
TokenConf::header("x-auth-token")
    .response_header("x-new-auth-token");
```

Bearer, custom-header, and query sources return new credentials in the response
body by default. Cookie sources write the same cookie. Query credentials are
never emitted into URLs. Duplicate matching headers, cookies, or query values
are rejected instead of choosing one.

## Token formats

Every parseable format authenticates the same private `AuthToken` envelope:
provider, `TokenKind`, subject, scopes, audiences, timestamps, token and family
IDs, optional issuer, and optional authenticated payload data. Version-two
credentials containing the removed legacy `binding` claim are rejected rather
than silently treated as ordinary bearer credentials.
Normal handlers never extract `AuthToken`; they extract `AuthUser`.

The version-two envelope serializes application grants as the standard
space-delimited `scope` string. Missing or empty `scope` means no grants.
Version-one numeric-role tokens are intentionally rejected and must be reissued.

Built-in codecs are:

- `Jwt`: HS256 from the site secret or explicit asymmetric RS256 keys, exact
  algorithm pinning, duplicate-claim rejection, and key-ID rotation.
- `DjangoSigning`: Django 5.2 `TimestampSigner` and
  `django.core.signing.dumps/loads` compatible salted HMAC, timestamps,
  compressed payloads, and fallback secrets. This does not mean SimpleJWT or
  Django session-storage compatibility.
- `Paseto`: PASETO v4.public and v4.local behind the `paseto` feature.
- `Branca`: authenticated encrypted BRANCA tokens behind the `branca` feature.

For example:

```rust
use vyuh::auth::{DjangoSigning, KeySource, Jwt, TokenProvider};

let django = TokenProvider::new(DjangoSigning::site_secret());

let asymmetric = TokenProvider::new(
    Jwt::rs256(
        KeySource::file("keys/jwt-private.pem"),
        KeySource::file("keys/jwt-public.pem"),
    )
    .key_id("2026-07")
    .verification_key(
        "2026-04",
        KeySource::file("keys/jwt-public-2026-04.pem"),
    ),
);
```

`KeySource` is opaque and is constructed only through `site_secret`, `file`,
`env`, or `inline`. Key material and source values remain redacted from
diagnostics and are resolved during site construction.

Issuer, temporal, audience, and lifecycle policy belongs to
`TokenProvider` and runs exactly once after format authentication. For example,
`.issuer("https://api.example.com")` and `.leeway(Duration::seconds(30))` apply
equally to JWT, PASETO, BRANCA, Django signing, and custom codecs.

`TokenProvider::custom(codec, format)` accepts an application codec that
implements both `TokenEncoder` and `TokenDecoder`. `verify_only(decoder,
format)` integrates externally issued self-contained tokens; login and refresh
then fail with `UnsupportedProviderCapability`. Framework validation always
runs after decoding and cannot be bypassed by a `TokenVerifier`.

### External OAuth access tokens

The optional `oauth-resource` feature makes Vyuh a resource server for
externally issued OAuth Bearer access tokens. Replace the former Cargo feature
`oauth` with `oauth-resource`; existing JWT builders are unchanged.
This feature does not add login, consent, client registration, issuance, or refresh.
For issuing OAuth credentials to clients of your own MCP tools, see
[`oauth-issue`](mcp.md#issue-oauth-credentials-with-your-existing-login).
Use `OAuthResourceServer::discovery(...)` with one or more resource policies:

```rust,ignore
OAuthResourceServer::discovery("https://auth.example.com")
    .resource(
        API,
        OAuthResource::new("https://api.example.com")
            .require_scopes(["api.read"]),
    )
    .mapper(AppIdentityMapper)
```

The outer `Audience` selects a Vyuh route surface. `OAuthResource::new(...)`
names the external token audience; neither value is inferred from the other. Each
policy may also advertise and require upstream OAuth scopes. Vyuh builds the
provider during `Site::build`. In JWT mode, RFC 8414 discovery and the initial
JWKS load must succeed before the site starts. A missing RFC 8414
endpoint (`404` or `410`) falls back to OIDC discovery; transport failures,
server failures, malformed metadata, and issuer mismatches do not.

JWT parsing, asymmetric signature verification, claim validation, key
selection, bounded JWKS retention, rotation, single-flight refresh, and
unknown-key refresh throttling are handled by a private Huskarl runtime. Its
state belongs to the built site and is not coupled to `site.cache()`.

The default identity mapping in both modes is `sub` to `AuthUser::subject()` with no application
scopes. Upstream OAuth scopes are credential policy; an explicit identity
mapper decides which Vyuh application scopes to grant:

```rust,ignore
struct AppIdentityMapper;

impl OAuthIdentityMapper for AppIdentityMapper {
    async fn map(&self, site: &Site, claims: &OAuthClaims) -> Result<AuthUser, AuthError> {
        Ok(AuthUser::new(&claims.subject).with_scope(API_READ))
    }
}
```

#### Opaque tokens and introspection

Opt into remote validation explicitly on the same provider:

```rust,ignore
OAuthResourceServer::discovery("https://auth.partner.example")
    .introspection("vyuh-api", KeySource::env("PARTNER_INTROSPECTION_SECRET"))
    .resource(
        API,
        OAuthResource::new("https://api.example.com")
            .require_scopes(["api.read"]),
    )
    .mapper(AppIdentityMapper)
```

Register dedicated client credentials for `client_secret_basic` with the
authorization server. Vyuh resolves the secret during `Site::build`, requires
the issuer's discovered HTTPS introspection endpoint, and does not fetch JWKS
or send a probe token. Remote credential rejection is therefore detected on use,
not at startup. `.algorithms(...)` cannot be combined with introspection.

An introspection request must return an active access token with a subject and
the exact configured external audience. An upstream server that omits the audience
or cannot distinguish usable access tokens from refresh tokens is not supported.
There is no `/userinfo` fallback and no format sniffing. JWT validation stays
local; introspection makes one uncached upstream call per validated request.
Invalid credentials return 401, missing required scopes return 403, and
upstream failures return 503. The provider still does not support DPoP, mTLS,
or multi-issuer dispatch.

### External identity tokens

Enable `id-token` for independently presented identity JWTs such as Google
Workspace `systemIdToken`:

```rust,ignore
IdToken::google()
    .resource(
        GMAIL,
        IdTokenResource::new(
            "https://example.com/integrations/gmail/member-context",
        )
        .authorized_party("workspace-client-id"),
    )
    .mapper(GmailSystemIdentity)
```

`resource(local_audience, resource)` keeps Vyuh route capability separate from
the external token audience. The expected authorized party defaults to the
external audience and can be overridden with `.authorized_party(...)`. A
multi-audience token must contain a matching non-empty `azp`; a present `azp`
must always match. `IdToken` is verify-only and supports the
same bearer, header, cookie, and explicit unsafe-query extraction vocabulary as
other providers. The mapper receives bounded verified claims and performs
application checks such as service-account email or hosted domain. It never
receives the raw credential.

```rust,ignore
impl IdTokenMapper for GmailSystemIdentity {
    async fn map(
        &self,
        site: &Site,
        claims: &IdTokenClaims,
    ) -> Result<AuthUser, AuthError> {
        resolve_service_account(site.db(), claims.subject()).await
    }
}
```

The mapper receives the invoking site only after the identity-token proof passes
validation. Both mapping traits may await database lookups using that borrowed site.

### External JSON claims

When an external issuer uses JWT, Django signing, PASETO, or BRANCA but its
JSON claims are not Vyuh's envelope, use one typed adapter on the provider.
The built-in codec still authenticates the transport and its key material; the
adapter only maps authenticated claims into the canonical token. Such a
provider is verify-only, so it cannot issue or refresh credentials.

```rust
use chrono::{DateTime, Utc};
use serde::Deserialize;
use vyuh::auth::{
    AuthError, AuthToken, AuthTokenBuilder, Jwt, Scope, TokenClaims,
    TokenConf, TokenKind, TokenProvider,
};

#[derive(Deserialize)]
struct DjangoClaims {
    token_type: String,
    user_id: i64,
    legacy_kind: u64,
    iat: i64,
    exp: i64,
    jti: Option<String>,
}

impl TokenClaims for DjangoClaims {
    fn auth_token(self, builder: AuthTokenBuilder) -> Result<AuthToken, AuthError> {
        let issued_at = DateTime::from_timestamp(self.iat, 0)
            .ok_or(AuthError::InvalidCredential)?;
        let expires_at = DateTime::from_timestamp(self.exp, 0)
            .ok_or(AuthError::InvalidCredential)?;
        let kind = match self.token_type.as_str() {
            "access" => TokenKind::Access,
            "refresh" => TokenKind::Refresh,
            _ => return Err(AuthError::InvalidCredential),
        };
        // This legacy numeric interpretation belongs to the application.
        let scopes = legacy_scopes(self.legacy_kind);
        builder
            .kind(kind)
            .subject(self.user_id.to_string())
            .issued_at(issued_at)
            .expires_at(expires_at)
            .scopes(scopes)
            .token_id(self.jti)
            .build()
    }
}

let provider = TokenProvider::new(Jwt::hs256_site_secret())
    .custom_claims::<DjangoClaims>()
    .access(TokenConf::header_with_scheme("authorization", "JWT"));
```

The framework fixes the builder's provider identity; a claims adapter cannot
forge it. The adapter must supply token kind, subject, issuance time, and
expiry. It may supply audiences, but omitted audiences use the site's configured
default-audience compatibility policy. `AuthKey` remains the correct choice for
opaque credentials that require a lookup rather than JSON claims.

An external decoder constructs the normalized value without invented claims:

```rust
let token = AuthToken::builder(PARTNER_AUTH)
    .kind(TokenKind::Access)
    .subject(claims.subject)
    .issued_at(claims.issued_at)
    .expires_at(claims.expires_at)
    .scopes(claims.application_scopes)
    .audiences(claims.audiences)
    .issuer(claims.issuer)
    .token_id(claims.token_id)
    .authentication(claims.auth_time, claims.amr, claims.acr)
    .payload(claims.application_data)
    .build()?;
```

Provider, kind, subject, issuance, and expiry are mandatory. Audience omission
is preserved for default-audience compatibility, while an explicitly empty
audience is rejected. Runtime extras belong on `AuthUser`, never `AuthToken`.

## Secret rotation and Django compatibility

The simple path remains one Django-style site secret:

```rust
let conf = SiteConf::default().secret_key(current_secret);
```

During rotation, keep previous values as verify-only fallbacks:

```rust
let conf = SiteConf::default()
    .secret_key(current_secret)
    .secret_key_fallbacks([previous_secret, older_secret]);
```

The active secret creates new credentials. Up to seven fallback values are
tried only during verification. JWT HMAC and Django signing use the ring
directly; PASETO local and BRANCA derive fixed-size, domain-separated keys with
HKDF-SHA256. Production validation rejects the framework development secret,
weak secrets, duplicate fallbacks, and oversized key rings.

`SECRET_KEY_FALLBACKS` accepts either a JSON string array or a comma-separated
environment value, matching the simple deployment style of `SECRET_KEY`.

Formats with native key IDs use one active signing key and named retired
verification keys. Unknown or duplicate IDs fail; rotation never enables a
second algorithm.

## Application verification and lifecycle

A `TokenVerifier` runs only after extraction, size limits, cryptographic
authentication, provider and kind checks, temporal validation, token
audiences, and CSRF. It may reject a user, replace stale scopes, or add
runtime extras:

```rust
use vyuh::{Site, auth::{AuthError, AuthToken, AuthUser, Scope, TokenVerifier}};

struct ActiveAccount;

impl TokenVerifier for ActiveAccount {
    async fn verify(&self, site: &Site, token: &AuthToken) -> Result<AuthUser, AuthError> {
        let account = load_account(site.db(), token.subject()).await?;
        if !account.active {
            return Err(AuthError::InvalidCredential);
        }
        Ok(AuthUser::new(account.id.to_string())
            .with_scopes(account.scopes)
            .with_extra(account))
    }
}
```

Use `TokenLifecycle` for refresh replay protection, token-ID revocation,
security-version invalidation, or family logout. Lifecycle rotation completes
before a refreshed `LoginResponse` is returned. `revoke(&self, site: &Site,
token: &AuthToken)` can use `site.db()` without retaining a separate pool.
The hook runs after credential and CSRF validation and must succeed before
logout returns any cookie-clearing attachments. `validate` and `rotate`
retain their existing signatures.

## Opaque API keys

`AuthKey` is separate from parseable `AuthToken` formats. Its verifier owns the
lookup, expiry, revocation, tenant checks, and application-scope resolution:

```rust
use vyuh::{Site, auth::{
    AuthError, AuthKey, AuthProvider, AuthUser, KeyRequest, KeyVerifier,
}};

const API_KEY: AuthProvider = AuthProvider::new("api-key");

struct ApiKeyVerifier;

impl KeyVerifier for ApiKeyVerifier {
    async fn verify(
        &self,
        site: &Site,
        credential: &vyuh::auth::PresentedCredential<'_>,
        request: KeyRequest<'_>,
    ) -> Result<AuthUser, AuthError> {
        let record = load_api_key(site.db(), credential.expose(), request.audience()).await?;
        Ok(AuthUser::new(record.subject)
            .with_scopes(record.scopes)
            .with_extra(record))
    }
}

let auth = AuthConf::default().provider(
    API_KEY,
    AuthKey::header("x-api-key", ApiKeyVerifier),
);
```

Headers and cookies are supported. Query extraction requires an explicit
`UnsafeQueryCredentials::allow()` acknowledgement because URLs leak into logs,
history, referrers, and monitoring systems.

## Cookies, CSRF, and logout

Token cookies are opt-in and are not server-side sessions. `CookieConf`
defaults to `Secure`, `HttpOnly`, `SameSite=Lax`, and path `/`. A cookie
credential automatically gets a readable double-submit CSRF cookie; unsafe
requests must copy its value into `X-CSRF-Token`. The policy can be renamed with
`CsrfConf`. Explicitly disabling it is rejected in production.

Logout is another authenticator helper owned by an application route:

```rust
use axum::{extract::Request, response::Response};

async fn logout(site: Site, request: Request) -> Result<Response, Error> {
    let (parts, _) = request.into_parts();
    let mut response = Json(serde_json::json!({ "ok": true })).into_response();
    let logout = site.auth()
        .using(DEFAULT_AUTH_PROVIDER)
        .logout(&site, &parts)
        .await?;
    logout.write(&mut response);
    Ok(response)
}
```

For the default `{ "ok": true }` body, return `LogoutResponse` directly:

```rust
async fn logout(site: Site, request: Request) -> Result<LogoutResponse, Error> {
    let (parts, _) = request.into_parts();
    Ok(site.auth()
        .using(DEFAULT_AUTH_PROVIDER)
        .logout(&site, &parts)
        .await?)
}
```

Cookie providers clear access, refresh, and CSRF cookies. Stateless bearer
providers need no server mutation. A token or key lifecycle can revoke the
presented credential or refresh family. Logout is therefore provider-managed
sign-out: without a lifecycle it clears applicable client state but does not
claim server-side revocation.

## Security and operations

Vyuh bounds credential input before decoding, pins algorithms, binds locally
issued tokens to their provider, validates expiry and `not_before`, rejects
audience escalation, short-circuits malformed credentials, and renders generic
`401`, `403`, `500`, and provider-unavailable `503` bodies. Scheme-based
credential locations add their precomputed `WWW-Authenticate` challenge to
`401` responses. Raw keys, tokens, and key material are redacted from formatting
and serialization.

Prometheus output includes `vyuh_auth_attempts_total` with configured provider
names, one fixed `<unknown>` selector bucket, and safe outcome classes, plus
`vyuh_login_attempts_total` with the same bounded method-label policy. OpenAPI
emits only the providers eligible for each operation's effective audience,
along with `x-vyuh-audience`, token `bearerFormat`, API-key locations, and
CSRF-header metadata for unsafe cookie-authenticated operations.

Rate limiting remains middleware policy. Treat password login, refresh, and
expensive API-key verification endpoints as explicit rate-limit boundaries.

## Future session providers

Traditional server-side sessions are not implemented. The internal provider
runtime already has asynchronous authenticate, login, refresh, logout, response
attachment, and capability boundaries, so a future stateful provider can fit
the same handler and `Authenticator` APIs without introducing session-specific
routes or extractors.

Vyuh's Django-compatible asynchronous `make_password` and `check_password`
helpers run PBKDF2 on Tokio's blocking pool. Their work-factor variants are also
asynchronous and return `PasswordError`; `unusable_password` remains synchronous.

## Migration from the halted auth redesign

The earlier uncommitted API has no compatibility aliases. Update applications
as follows:

- register identity proof with `AuthConf::method`, reserving `login` for the
  runtime operation;
- configure the default credential provider through
  `AuthConf::default().provider(DEFAULT_AUTH_PROVIDER, provider)` instead of
  default-provider convenience fields;
- construct sources with `TokenConf::{bearer,header,cookie,query}` or the
  parallel `AuthKey` constructors instead of `CredentialLocation`;
- compose password or Basic proof with MFA through `.then(...)`;
- construct externally decoded values through the fluent
  `AuthToken::builder(PROVIDER).kind(...).subject(...).issued_at(...).expires_at(...)`;
- call infallible `LoginResponse::write`; obtain assurance through
  `AuthUser::authentication()` and handle its `auth_time()` as optional;
- remove `?` after `using(...)` and `via(...)`; selection errors are returned
  by the following terminal operation;
- replace direct `AuthUser::key` access with `subject()` or `parse_subject()`;
- select every credential operation with `using(PROVIDER)`, use `issue` for an
  already verified identity, and reserve `via(METHOD).login` for identity proof;
- add `site: &Site` after `&self` in `TokenLifecycle::revoke` and
  `LoginStateStore::consume` implementations; use `_: &Site` if not needed;
- replace `logout(parts, response).await?` with an explicitly selected
  `let logout = site.auth().using(PROVIDER).logout(&site, parts).await?;` followed by
  `logout.write(response)`.

Access and refresh remain `TokenKind` values inside one provider, and all
login and issuance operations take `&[Audience]`; refresh preserves the
credential's full audience set and takes no audience argument.
