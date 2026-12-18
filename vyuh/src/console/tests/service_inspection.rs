use std::{any::type_name, sync::Arc};

use super::*;
use crate::{
    OperationKind,
    callables::{ArgPart, ReturnPart},
    db::DbPool,
    services::{self, ServiceError, ServiceExposer, ServiceRunner},
};

trait Mailer: Send + Sync {}
trait HealthCheck: Send + Sync {}

#[services::service(expose(Mailer, HealthCheck))]
struct Declared;

impl Mailer for Declared {}
impl HealthCheck for Declared {}

struct Manual;

impl Mailer for Manual {}
impl HealthCheck for Manual {}

impl Service for Manual {
    fn expose(exposer: &mut ServiceExposer<Self>) -> Result<(), ServiceError> {
        exposer.expose(|s| s as Arc<dyn Mailer>)?;
        exposer.expose(|s| s as Arc<dyn HealthCheck>)
    }
}

struct Worker;

impl Service for Worker {
    fn run(&mut self, runner: &mut ServiceRunner) -> Result<(), ServiceError> {
        runner.run("inspection-worker", || async { Ok(()) })
    }
}

#[bundles::service]
async fn declared(_db: DbPool) -> Result<Declared, ServiceError> {
    Ok(Declared)
}

async fn manual(_db: DbPool) -> Manual {
    Manual
}

/// Both declarations preserve concrete types, facade order and callable metadata.
#[tokio::test]
async fn declaration_metadata() -> Result<(), String> {
    verify_declaration::<Declared>(bundles::bundle! { declared }, "declared").await?;
    verify_declaration::<Declared>(bundles::bundle([bundles::service(declared)]), "declared")
        .await?;
    verify_declaration::<Manual>(bundles::bundle([bundles::service(manual)]), "manual").await
}

async fn verify_declaration<T: Service>(
    bundle: bundles::Bundle,
    factory: &str,
) -> Result<(), String> {
    let site = build_console(bundle).await?;
    let operation = site
        .operations()
        .list()
        .find(|op| op.kind == OperationKind::Service && op.name.ends_with(factory))
        .ok_or_else(|| format!("missing factory operation {factory}"))?;
    assert!(matches!(operation.args.as_slice(), [arg] if matches!(arg.part, ArgPart::Ignore)));
    assert!(matches!(operation.returns.as_slice(), [ret] if matches!(ret.part, ReturnPart::Empty)));
    let client = TestSite::new(site);
    let response = client.get("/console/api/services").send().await;
    assert_eq!(response.status(), StatusCode::OK);
    let body: serde_json::Value =
        serde_json::from_str(&response.text().await).map_err(|e| e.to_string())?;
    assert_eq!(
        body.get("items"),
        Some(&serde_json::json!([{
            "type_name": type_name::<T>(), "status": "ready", "workers": [],
            "facades": [type_name::<T>(), type_name::<dyn Mailer>(), type_name::<dyn HealthCheck>()],
        }]))
    );
    let html = client
        .get(&format!("/console/services?selected={}", type_name::<T>()))
        .send()
        .await;
    assert_eq!(html.status(), StatusCode::OK);
    let html = html.text().await;
    assert!(html.contains("Service Details"));
    assert!(html.contains(type_name::<dyn Mailer>()));
    assert!(html.contains(type_name::<dyn HealthCheck>()));
    assert!(html.contains("This service has no background workers."));
    Ok(())
}

/// Manual services continue exposing live worker status through the same console API.
#[tokio::test]
async fn worker_metadata() -> Result<(), String> {
    let site = build_console(bundles::bundle([bundles::service(|| async { Worker })])).await?;
    let client = TestSite::new(site);
    check_worker(&client, "ready").await?;
    client.start_runtime().await.map_err(|e| e.to_string())?;
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if client
                .site()
                .console_service_infos()
                .iter()
                .any(|info| info.status == services::ServiceStatus::Completed)
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .map_err(|e| e.to_string())?;
    check_worker(&client, "completed").await?;
    client.shutdown_and_wait().await;
    Ok(())
}

async fn check_worker(client: &TestSite, status: &str) -> Result<(), String> {
    let response = client.get("/console/api/services").send().await;
    assert_eq!(response.status(), StatusCode::OK);
    let body: serde_json::Value =
        serde_json::from_str(&response.text().await).map_err(|e| e.to_string())?;
    assert_eq!(
        body.get("items"),
        Some(&serde_json::json!([{
            "type_name": type_name::<Worker>(), "status": status, "facades": [type_name::<Worker>()],
            "workers": [{"name": "inspection-worker", "status": status}],
        }]))
    );
    Ok(())
}

async fn build_console(bundle: bundles::Bundle) -> Result<Site, String> {
    let conf = test_conf()
        .log_init(false)
        .console(ConsoleConf::default().enabled(true).access(AllowAnonymous));
    Site::build(conf, bundle).await.map_err(|e| e.to_string())
}
