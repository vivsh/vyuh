# Services

## Construction diagnostics

A failed factory, facade exposure, or worker registration is reported with the
concrete service type and the original cause. For example, a factory returning
an error with the safe message `vault is locked` identifies that cause beneath
`Service initialization failed.`, followed by a remedy.

`ServiceError::Initialization { service, source }` owns this context only on
failure. Inspect `source` for the original typed error, or use
`SiteError::diagnostics()` for sanitized presentation. This applies equally to
`#[bundles::service]` and `bundles::service(factory)`.
Construction still preserves exclusive ownership and drops assembly-owned
resources on failure without starting registered workers.

Vyuh services are site-lifetime application components. Use them for shared
clients, coordinators, in-process state, and background loops. Service instances
are constructed during site assembly; registered loops start only when serving.

Services are not durable work queues. Use [Tasks](tasks.md) for work that must
survive process restarts, retries, sleeps, or external resume.
Use [Cache](cache.md) for ordinary named cache providers instead of creating a
service solely for caching.

Use services for site-lifetime dependencies and workers that should be built
once with the site. Do not use `Data<T>` for services; handlers should extract
`ServiceRef<T>` or use `site.service::<T>()`.

## Overview

The main public pieces are:

- `#[services::service]` for declaring a service type, optionally exposing facades.
- `#[bundles::service]` for registering a service constructor.
- `bundles::service(handler)` for direct registration.
- `Service` for optional facade exposure and worker registration.
- `ServiceRef<T>` and `Site::service<T>()` for using services.
- `ServiceRunner` for service-owned background workers.

Services are constructed during site assembly. A service is stored as an
`Arc<T>` and can be extracted by routes and commands before the serving runtime
starts; its registered workers start only when Vyuh serves the site.

## Registration

Service constructors return an owned service `T` or `Result<T, ServiceError>`.
The type declaration and constructor registration are separate:

```rust
use vyuh::prelude::*;
#[derive(Default)]
#[services::service]
struct Counter {
    value: std::sync::atomic::AtomicUsize,
}

#[bundles::service]
async fn counter() -> Counter {
    Counter::default()
}

let bundle = bundles::bundle! {
    counter,
};
```

The attributes are optional. The declaration generates an empty `Service`
implementation, and the factory attribute registers the same constructor
as the direct API:

```rust
use vyuh::prelude::*;
use vyuh::services::Service;

#[derive(Default)]
struct Counter {
    value: std::sync::atomic::AtomicUsize,
}

impl Service for Counter {}

async fn counter() -> Counter {
    Counter::default()
}

let bundle = bundles::bundle([bundles::service(counter)]);
```

Only one service can be registered for a concrete service type. Duplicate
registrations fail site build.

Inline closures can return the service directly:

```rust
let bundle = bundles::bundle([bundles::service(|| async {
    Counter::default()
})]);
```

Return the owned value, not an `Arc<T>` or `ServiceRef<T>`; Vyuh takes
exclusive ownership during initialization.

When upgrading, replace the old `ServiceInstance<T>` return type with `T`
and remove the corresponding `.into()` or wrapper construction. A service
type now has callable return metadata supplied by the framework
(`ReturnPart::Empty`). If a service also implemented custom `IntoReturnPart`,
move that response metadata to a separate response type.

## Construction

Constructors run while the site is being built. They can extract
`ServiceBuildContext` or `DbPool`:

```rust
use vyuh::prelude::*;
use vyuh::db::DbPool;
#[services::service]
struct SearchIndex {
    db: DbPool,
}

async fn search_index(db: DbPool) -> SearchIndex {
    SearchIndex { db }
}
```

The full `Site` is intentionally unavailable during service construction,
because services are part of building the site.

### Fallible Construction

Return `Result` when initialization can fail. Both the macro and direct API
accept the same factory:

```rust
use vyuh::{bundles, callables::CallError, services};
use vyuh::services::ServiceError;

#[services::service]
struct LocalApp {
    config: String,
}

impl LocalApp {
    async fn build() -> std::io::Result<Self> {
        let config = tokio::fs::read_to_string("app.toml").await?;
        Ok(Self { config })
    }
}

#[bundles::service]
async fn local_service() -> Result<LocalApp, ServiceError> {
    let app = LocalApp::build()
        .await
        .map_err(|error| CallError::Other(Box::new(error)))?;
    Ok(app)
}

let bundle = bundles::bundle! { local_service };
// Alternatively, register the same factory directly:
let bundle = bundles::bundle([bundles::service(local_service)]);
```

This example reads configuration; application-specific validation, vault
unlocking, and lock acquisition belong in the application's constructor.
`?` converts `CallError` to `ServiceError`; other application errors need an
explicit conversion, as shown, which preserves the concrete source error.

A constructor error propagates as `SiteError::ServiceError` from site assembly,
including `Site::run` when it builds the site. No requests are served and no
registered workers start. Previously constructed services and worker captures
owned by the failed assembly are dropped. Successful construction retains the
same exclusive initialization, facade exposure, and worker registration as an
infallible factory.

Keep resource guards owned by the service or constructor locals so dropping
them releases resources on failure. This is ordinary Rust drop cleanup, not
asynchronous rollback of external side effects. Constructors must not spawn
detached background tasks; use `ServiceRunner` for runtime work.

## Using Services

Routes can extract `ServiceRef<T>`:

```rust
use vyuh::prelude::*;
use vyuh::services::ServiceRef;

#[bundles::route(path = "/count")]
async fn count(counter: ServiceRef<Counter>) -> Html<String> {
    let next = counter.value.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
    Html(next.to_string())
}
```

Code that already has a `Site` can use `Site::service<T>()`:

```rust
let counter = site.service::<Counter>()?;
```

Missing services return `ServiceError::NotFound`.

## Facades

A service can expose a trait object facade. This lets routes depend on a narrow
interface instead of the concrete service type:

```rust
use vyuh::services;

trait Mailer: Send + Sync {
    fn send(&self, to: &str);
}

#[services::service(expose(Mailer))]
struct SmtpMailer;

impl Mailer for SmtpMailer {
    fn send(&self, to: &str) {
        println!("send mail to {to}");
    }
}
```

List multiple facade trait paths as `expose(Mailer, HealthCheck)`. Each
declared interface must support the same `Arc` coercion as the direct API.
The declaration above is equivalent to this manual implementation:

```rust
use std::sync::Arc;
use vyuh::services::{Service, ServiceError, ServiceExposer};

trait Mailer: Send + Sync {
    fn send(&self, to: &str);
}

struct SmtpMailer;

impl Mailer for SmtpMailer {
    fn send(&self, to: &str) {
        println!("send mail to {to}");
    }
}

impl Service for SmtpMailer {
    fn expose(exposer: &mut ServiceExposer<Self>) -> Result<(), ServiceError> {
        exposer.expose(|service| service as Arc<dyn Mailer>)
    }
}
```

Consumers can then request `ServiceRef<dyn Mailer>` or
`site.service::<dyn Mailer>()`. Duplicate exposed facade types fail site build.
Each facade shares the same concrete service allocation. Use a manual
`impl Service` instead of the declaration attribute when custom exposure or
worker registration is needed.

## Workers

Services may register background workers from `Service::run`:

```rust
use vyuh::prelude::*;
use vyuh::services::{Service, ServiceError, ServiceRunner};
// Declare SearchIndex without the service attribute when implementing Service manually.
# struct SearchIndex;
impl Service for SearchIndex {
    fn run(&mut self, runner: &mut ServiceRunner) -> Result<(), ServiceError> {
        runner.run("search-index-refresh", |site: Site| async move {
            let shutdown = site.shutdown_notifier();
            loop {
                tokio::select! {
                    _ = shutdown.notified() => break,
                    _ = tokio::time::sleep(std::time::Duration::from_secs(60)) => {
                        // refresh in-process state
                    }
                }
            }
            Ok(())
        })
    }
}
```

`Service::run` is invoked during site assembly and must only register workers
through `ServiceRunner`; it must not perform runtime work directly. Registered
workers are simple Tokio tasks spawned once when `serve` starts. If a worker
returns `Err`, Vyuh logs the error and the worker stops. Vyuh does not restart
service workers automatically; long-running workers should own their loop and
listen for shutdown.

The console continues to report the concrete service type, exposed facades,
worker names and current lifecycle statuses for both declaration styles.

## Examples

The snippets in this chapter cover concrete service registration, direct
registration through `bundles::service`, trait-object facades, and
service-owned workers with shutdown handling.

## Failure Modes

- Duplicate concrete service registrations fail site build.
- Duplicate exposed facade types fail site build.
- Missing service lookups return `ServiceError::NotFound`.
- Service constructor extraction errors fail site build.
- Fallible constructor errors fail site build and release assembly-owned resources.
- Worker errors are logged and stop that worker.

## Current Limitations

- Services are in-process and per-site-instance only.
- Services are not durable and are not retried after process restart.
- Service workers are not automatically restarted.
- Vyuh does not provide distributed singleton coordination for services.
