# Routes

Routes are Vyuh's HTTP boundary. A route connects an async handler to a path,
one or more HTTP methods, a stable operation name, and Bundle metadata used by
reverse routing and OpenAPI.

Route macros are convenience syntax over direct registration APIs. The macro
path and the direct API path create the same kind of `BundlePart`.

Use routes for HTTP APIs, pages, webhooks, and browser-facing endpoints. Do not
use routes for maintenance scripts, durable background work, or site-lifetime
workers; use commands, tasks, or services for those.

## Overview

The route pipeline has three parts:

- A handler function defines runtime behavior and typed input/output metadata.
- `RouteConf` defines the route name, canonical path, accepted methods, and
  optional strict trimming behavior.
- A `Bundle` collects routes and composes them with prefixes, middleware, tags,
  and other subsystem registrations.

The `vyuh::routes` module provides Vyuh-owned request wrappers such as
`Json<T>`, `Query<T>`, `Path<T>`, `Form<T>`, `ClientIp`, and `MultipartForm<T>`. These wrappers are the
recommended route API; Axum remains an internal implementation detail unless an
application explicitly imports Axum types as an escape hatch. See
[Request](request.md) for wrapper behavior and [Validation](validation.md)
for `Valid<E>`.

`ClientIp` resolves one `X-Forwarded-For` address when present, otherwise the
TCP peer address supplied by the server. Requests with a malformed or multi-hop
forwarded header are rejected rather than guessed.

## Macro Sugar And Direct API

The ergonomic path is the route macro:

```rust
#[bundles::route(path = "/notes")]
async fn list_notes() -> Json<Vec<Note>> {
    Json(Vec::new())
}
```

The equivalent direct API is `bundles::route(handler, RouteConf)` inside
`bundles::bundle(...)`:

```rust
let bundle = bundles::bundle([bundles::route(
    list_notes,
    RouteConf {
        name: Cow::Borrowed("list_notes"),
        path: Cow::Borrowed("/notes"),
        methods: Methods::GET,
        trim: true,
    },
)]);
```

Use the macro for ordinary static routes. Use the direct API when routes are
generated, feature-gated, or assembled conditionally.

## Route Registration

`RouteConf` has four fields:

- `name`: logical route name used by `reverse_url()`, operation metadata, and diagnostic
  metadata. Macro routes default to the function name.
- `path`: Axum-style absolute path, such as `/notes` or `/notes/{id}`.
- `methods`: a `Methods` filter. Macro routes default to `GET`.
- `trim`: whether a slashless declaration accepts one alternate terminal slash;
  defaults to `true`.

Paths must start with `/`, must not be empty, and must not contain `//`. Bundle
prefixes follow the same rule and also must not end in `/`.

Multiple HTTP methods can be registered on one handler by repeating
`method = "..."`.

The declared path controls canonical trailing-slash behavior:

```rust
#[bundles::route(path = "/docs/")]
async fn docs() -> Html<String> {
    Html("docs".to_owned())
}
```

Here `/docs/` dispatches and `/docs` redirects with `308`. A slashless `/items`
serves both `/items` and `/items/` without redirecting. Use `trim = false` only
when the alternate trailing slash must be rejected, such as a file resource.
See [Middlewares](middlewares.md#canonical-trailing-slashes) for the runtime
model and raw Axum limitation.

`Methods` supports `GET`, `POST`, `PUT`, `PATCH`, `DELETE`, `HEAD`, `OPTIONS`,
`TRACE`, and `CONNECT`. `CONNECT` routes can be served, but OpenAPI 3 does not
represent them as operations. It implements `FromStr`, so configuration code
can parse a case-insensitive method with `"patch".parse::<Methods>()`.

## Handlers

Route handlers are normal async Axum handlers with additional Vyuh metadata
derived from the signature.

Common inputs:

- `Site` is runtime state and is not emitted as an OpenAPI parameter.
- `Path<T>` parses path parameters and contributes path parameter metadata.
- `Query<T>` parses query parameters and contributes query parameter metadata.
- `Json<T>` parses a JSON request body and contributes JSON request-body
  metadata.
- `Form<T>` parses a form request body and contributes form request-body
  metadata.
- `MultipartForm<T>` parses file uploads and contributes `multipart/form-data`
  metadata. See [Uploads](uploads.md).
- `Valid<E>` wraps a request extractor and runs `Validate` after parsing.
- `AuthUser` and `Permit<ScopeRule>` contribute security metadata. They
  must be registered in a bundle with
  `with_conf(bundles::conf().audience(YOUR_AUDIENCE))`.

Common outputs:

- `Json<T>` becomes an `application/json` response.
- `Json<Vec<T>>` is the direct shape for bounded lists.
- `Json<Page<T>>` is the Mool-backed paginated list shape when a database
  backend feature is enabled; pair it with `PageParams` (`page`, `per_page`).
- `Html<String>` becomes a `text/html` response.
- `StatusCode` and `()` become empty responses.
- Raw `Response` is allowed but has unknown response metadata unless patched.

For the full response API, see [Response](response.md).

Doc comments become operation text. The first paragraph is the summary;
remaining paragraphs become the description.

## Parsing And Validation

Request wrappers parse only by default:

```rust
use schemars::JsonSchema;
use vyuh::prelude::*;

async fn create(Json(input): Json<CreateUser>) {
    // JSON was parsed, but Validate was not run.
}
```

Validation is an explicit route-boundary choice:

```rust
use schemars::JsonSchema;
use vyuh::prelude::*;

#[derive(Deserialize, JsonSchema, Validate)]
struct CreateUser {
    #[validate(email)]
    email: String,

    #[validate(min_length = 3)]
    name: String,
}

async fn create(Valid(Json(input)): Valid<Json<CreateUser>>) {
    // JSON was parsed, then CreateUser::validate() was run.
}
```

Parse failures return `400` through `ErrorReport`. Validation failures return
`422` through `ErrorReport` with field-oriented `code`, `message`, and `params`
entries. Framework route misses and unsupported methods return `404` and `405`
through the same JSON envelope when JSON rendering is selected.

Axum automatically supplies the HTTP `Allow` header for a structured `405`,
including its implicit `HEAD` support for `GET`. Vyuh does not compute or
override this header.

For the full request API, see [Request](request.md). For
validation rules, nested validation, runtime-only rules, and OpenAPI behavior,
see [Validation](validation.md). For application errors and HTTP rendering, see
[Errors](errors.md).

## Bundles

Routes are registered as `BundlePart` values. Macro routes and direct
`bundles::route(handler, RouteConf)` registration produce the same kind of
bundle part.

Route names must be unique across a composed bundle. A bundle also rejects two
routes with the same path and overlapping HTTP methods.

Reverse routing resolves a registered route name to its final path. Path
parameters are percent-encoded. Missing path arguments return `None`; extra
arguments are ignored.

Both directions live on `site.routes()`:

```rust
let url = site.routes().reverse_url("note", &[("id", "42")]);
if let Some(path) = url {
    let external = site.routes().absolute_uri(&path)?;
}
let operation_id = site.routes().resolve_url(HttpMethod::GET, "/notes/42");
```

`resolve_url` is method-aware, ignores query strings and fragments, and returns
the canonical `OperationId`. Both path shapes resolve for ordinary and
slashful declarations; the alternate form does not resolve when `trim = false`.
It is intended for application/runtime lookup and diagnostics;
Vyuh route handlers already receive their own canonical ID directly.

Every Vyuh route may extract its own ID directly or through Axum's extension:

```rust
async fn note(operation_id: OperationId) -> Json<String> {
    Json(operation_id.to_string())
}
```

See [Bundles](bundles.md) for `BundlePart`, `bundle!`, cross-module bundle
organization, validation, composition behavior, and the general patch API.

## Middleware Metadata

Middleware can add runtime behavior and OpenAPI metadata when it implements
`routes::Middleware` and returns a `LayerSpec`. Plain Tower layers can be
wrapped with `routes::layer_from(layer)` when they should not affect OpenAPI
metadata.

Site-wide transport middleware such as request IDs, panic catching, tracing,
compression, CORS, timeouts, body limits, and security headers is
configured through `SiteConf::http(...)`; see [Middlewares](middlewares.md).

## Sharing a read route

Declare a required `SignedUri` argument on an explicit GET handler. It is a
bearer grant, not an identity: add `AuthUser` or `Permit` when both are required.
For example, the application can share report metadata without serving any file:

```rust
#[bundles::route(path = "/reports/{id}")]
async fn shared_report(_: SignedUri, Path(id): Path<i64>, reports: Reports)
    -> Result<Json<ReportSummary>, Error> {
    Ok(Json(reports.get_shareable_summary(id).await?))
}
let bundle = bundles::bundle! { shared_report }.with_prefix("/shared");
```

Equivalent direct registration, using the same function without the attribute:

```rust
let bundle = bundles::bundle([bundles::route(shared_report, RouteConf {
    name: "shared_report".into(), path: "/reports/{id}".into(),
    ..RouteConf::default()
})]).with_prefix("/shared");
```

After authorizing the caller to share this report, issue a link:

```rust
let id = report.id.to_string();
let link = site.routes().signed_uri(
    "shared_report", &[("id", id.as_str())], Duration::from_secs(300),
)?;
```

Use a private random site secret (including all rotation fallbacks) and set
`SiteConf.public_origin` to the externally visible HTTPS origin. HTTP works
only for loopback development. The request's Host and forwarding headers are
not used. The TTL must be whole seconds from 1 through 604800. Only GET with
implicit HEAD is supported. Supply each named path parameter exactly once as
raw text; Vyuh encodes it. Templates support unreserved ASCII literals and
whole-segment named captures, not catch-alls. Values cannot contain separators,
percent escapes, query/fragment delimiters, controls, or be empty, `.` or `..`.

Use the issued path and query verbatim, including the declared trailing slash.
The sole query field is `vyuh_sig`; do not append analytics or query options.
On a guarded route an invalid, missing or expired link returns 403 without
running the handler. The check runs again on HEAD and every range resume, but
does not interrupt an accepted transfer. Signed responses are private/no-store.
Reserve the shared read path in your router and proxy. Issuance consults
Vyuh's named GET/HEAD routes; it cannot discover proxy rewrites or routes
inside a raw Axum router. An unrelated endpoint does not start requiring a
signature just because a request carries `vyuh_sig`.

Anyone holding the link can reuse or forward it until expiry. It identifies a
resource, not a snapshot. The application still decides whether it is shareable
at redemption. There is no single-use token or per-link revocation. Route names,
public origin and keys must agree across serving nodes; synchronize their clocks.
Removing a key invalidates all links signed with it, while retaining it as a
fallback keeps existing links valid until expiry.

Treat the complete URI as a credential. Vyuh's built-in HTTP span records the
path, not the query. Configure proxies, access logs, application middleware,
analytics and error renderers separately: omit query strings (in Nginx log
`$uri`, not `$request` or `$request_uri`), avoid logging Referer headers, and
do not rewrite or decode the signed path in transit.

## Examples

Route registration is demonstrated by the snippets in this chapter and by the
current runnable examples:

```sh
cargo run -p vyuh --example chatroom
cargo run -p vyuh --example console
```

- `chatroom`: HTML route plus channel transport routes.
- `console`: routes, tasks, signals, emitters, commands, OpenAPI, and console
  inspection in one application.

## Failure Modes

Route failures are reported during site build:

- Invalid route paths or prefixes.
- Empty route names.
- Duplicate route names.
- Duplicate path plus overlapping methods.

The macro catches invalid static path and method values at compile time. The
direct API uses the same runtime bundle validation path.

## Best Practices

- Give public routes stable names when callers use `reverse_url()`.
- Keep route doc comments user-facing because OpenAPI uses them.
- Use direct registration for generated routes, conditional routes, or
  feature-gated route lists.
- Apply `with_prefix` at bundle composition boundaries.

## Current Limitations

- Route registration is explicit; Vyuh does not auto-discover handlers.
- Raw Axum router access is reserved for tests and interop.
- OpenAPI metadata is inferred from handler types unless patched.
