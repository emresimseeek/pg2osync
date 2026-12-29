//! The reconcile loop.
//!
//! One `Pg2osync` becomes one ConfigMap, one headless Service, one Deployment
//! of a single replica and — where prometheus-operator is installed — one
//! ServiceMonitor. Everything is applied server-side under one field manager,
//! so a reconcile that changes nothing writes nothing.

use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use k8s_openapi::api::apps::v1::Deployment;
use k8s_openapi::api::core::v1::{ConfigMap, Service};
use kube::api::{
    Api, DeleteParams, DynamicObject, GroupVersionKind, ListParams, Patch, PatchParams,
};
use kube::runtime::controller::{Action, Controller};
use kube::runtime::reflector::ObjectRef;
use kube::runtime::watcher;
use kube::{Client, Resource, ResourceExt};
use tracing::{debug, error, info, warn};

use crate::crd::{Invalid, Pg2osync, Pg2osyncStatus, ReloadMode};
use crate::render::render_files;
use crate::resources::{self, Images, MANAGER};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("the API server refused a write: {0}")]
    Api(#[from] kube::Error),
    #[error("the resource has no namespace")]
    NoNamespace,
}

pub struct Context {
    pub client: Client,
    pub images: Images,
    /// Whether `ServiceMonitor` resolved at startup. A cluster that installs
    /// prometheus-operator afterwards needs the operator restarted, which is
    /// cheaper than a discovery round trip per reconcile.
    pub service_monitor_available: bool,
}

/// Read the SHA-256 checksum of a CA ConfigMap key.
///
/// Only ConfigMaps are read: the operator holds no permission on Secrets, so a
/// `targetCa.secretName` is mounted directly by the kubelet without checksum
/// tracking.
async fn resolve_target_ca_configmap_checksum(
    client: &Client,
    namespace: &str,
    cm_name: &str,
    key: &str,
) -> Result<Result<String, String>, Error> {
    let config_maps: Api<ConfigMap> = Api::namespaced(client.clone(), namespace);
    let cm = match config_maps.get_opt(cm_name).await? {
        Some(cm) => cm,
        None => {
            return Ok(Err(format!(
                "targetCa ConfigMap {cm_name:?} does not exist in namespace {namespace}"
            )));
        }
    };
    let bytes = cm
        .data
        .as_ref()
        .and_then(|d| d.get(key))
        .map(String::as_bytes)
        .or_else(|| {
            cm.binary_data
                .as_ref()
                .and_then(|d| d.get(key))
                .map(|b| b.0.as_slice())
        });
    let Some(bytes) = bytes else {
        return Ok(Err(format!(
            "targetCa ConfigMap {cm_name:?} has no key {key:?}"
        )));
    };
    if bytes.is_empty() {
        return Ok(Err(format!(
            "targetCa ConfigMap {cm_name:?} key {key:?} is empty"
        )));
    }
    Ok(Ok(resources::bytes_checksum(bytes)))
}

fn crs_referencing_config_map(
    store: &kube::runtime::reflector::Store<Pg2osync>,
    namespace: &str,
    cm_name: &str,
) -> Vec<ObjectRef<Pg2osync>> {
    store
        .state()
        .into_iter()
        .filter(|cr| {
            cr.namespace().as_deref() == Some(namespace)
                && cr.spec.reload_on_change == ReloadMode::Restart
                && cr
                    .spec
                    .target_ca
                    .as_ref()
                    .and_then(|ca| ca.config_map_name.as_deref())
                    == Some(cm_name)
        })
        .map(|cr| ObjectRef::from_obj(cr.as_ref()))
        .collect()
}

async fn reconcile(cr: Arc<Pg2osync>, ctx: Arc<Context>) -> Result<Action, Error> {
    let namespace = cr.namespace().ok_or(Error::NoNamespace)?;
    let name = cr.name_any();
    let crs: Api<Pg2osync> = Api::namespaced(ctx.client.clone(), &namespace);

    let files = match render_files(&cr.spec) {
        Ok(files) => files,
        Err(Invalid(why)) => {
            warn!(%namespace, %name, "refusing the spec: {why}");
            // Nothing to retry: only an edit can make this spec renderable.
            set_status(&crs, &cr, false, 0, Some(why)).await?;
            return Ok(Action::await_change());
        }
    };
    let sources = files.len() as i32;
    let checksum = resources::checksum(&files);

    // Only compute a CA checksum when it will actually be placed in
    // `checksum/target-ca`: restart mode with a ConfigMap source.
    let ca_checksum = match (cr.spec.reload_on_change, &cr.spec.target_ca) {
        (ReloadMode::Restart, Some(target_ca)) => match target_ca.config_map_name.as_deref() {
            Some(cm_name) => {
                match resolve_target_ca_configmap_checksum(
                    &ctx.client,
                    &namespace,
                    cm_name,
                    &target_ca.key,
                )
                .await?
                {
                    Ok(sum) => Some(sum),
                    Err(why) => {
                        warn!(%namespace, %name, "{why}");
                        set_status(&crs, &cr, false, sources, Some(why)).await?;
                        return Ok(Action::requeue(Duration::from_secs(30)));
                    }
                }
            }
            None => None,
        },
        _ => None,
    };

    let config_maps: Api<ConfigMap> = Api::namespaced(ctx.client.clone(), &namespace);
    let services: Api<Service> = Api::namespaced(ctx.client.clone(), &namespace);
    let deployments: Api<Deployment> = Api::namespaced(ctx.client.clone(), &namespace);
    let params = PatchParams::apply(MANAGER).force();

    let config_map = resources::config_map(&cr, files);
    config_maps
        .patch(&name, &params, &Patch::Apply(&config_map))
        .await?;
    services
        .patch(&name, &params, &Patch::Apply(&resources::service(&cr)))
        .await?;
    let deployment = resources::deployment(&cr, &ctx.images, &checksum, ca_checksum.as_deref());
    let deployment = deployments
        .patch(&name, &params, &Patch::Apply(&deployment))
        .await?;

    reconcile_service_monitor(&cr, &ctx, &namespace, &name, &params).await?;

    let ready = deployment
        .status
        .as_ref()
        .and_then(|s| s.ready_replicas)
        .unwrap_or(0)
        > 0;
    let message = (!ready).then(|| "the Deployment has no ready replica".to_string());
    set_status(&crs, &cr, ready, sources, message).await?;

    // Readiness is the Deployment's, and a pod becoming ready is not an event
    // on the Deployment the controller watches, so the status is refreshed on
    // a timer rather than left stale.
    Ok(Action::requeue(Duration::from_secs(60)))
}

async fn reconcile_service_monitor(
    cr: &Pg2osync,
    ctx: &Context,
    namespace: &str,
    name: &str,
    params: &PatchParams,
) -> Result<(), Error> {
    if !ctx.service_monitor_available {
        if cr.spec.service_monitor {
            // Fail-open: a missing prometheus-operator makes the pipeline
            // unscraped, not undeployed.
            warn!(%namespace, %name, "serviceMonitor is set but the cluster has no ServiceMonitor kind; skipping it");
        }
        return Ok(());
    }
    let resource = kube::api::ApiResource::from_gvk(&resources::service_monitor_gvk());
    let monitors: Api<DynamicObject> =
        Api::namespaced_with(ctx.client.clone(), namespace, &resource);
    if cr.spec.service_monitor {
        monitors
            .patch(name, params, &Patch::Apply(&resources::service_monitor(cr)))
            .await?;
    } else if let Err(e) = monitors.delete(name, &DeleteParams::default()).await
        && !matches!(&e, kube::Error::Api(err) if err.code == 404)
    {
        return Err(e.into());
    }
    Ok(())
}

async fn set_status(
    crs: &Api<Pg2osync>,
    cr: &Pg2osync,
    ready: bool,
    sources: i32,
    message: Option<String>,
) -> Result<(), Error> {
    let status = Pg2osyncStatus {
        observed_generation: cr.meta().generation,
        ready,
        sources,
        message,
    };
    crs.patch_status(
        &cr.name_any(),
        &PatchParams::default(),
        &Patch::Merge(serde_json::json!({ "status": status })),
    )
    .await?;
    Ok(())
}

fn error_policy(cr: Arc<Pg2osync>, error: &Error, _ctx: Arc<Context>) -> Action {
    error!(name = %cr.name_any(), "reconcile failed: {error}");
    Action::requeue(Duration::from_secs(30))
}

/// Server-side watch timeout in seconds. kube-rs defaults to 290 s (plus a 5 s
/// client idle margin), so a watch that opens while a new CRD settles and
/// misses an event stalls for nearly five minutes before the next watch picks
/// it up. Resuming a timed-out watch does not re-list, so 30 s keeps load at
/// two watch requests per minute per kind regardless of resource count.
const WATCH_TIMEOUT_SECS: u32 = 30;
const CRD_WAIT_INITIAL: Duration = Duration::from_millis(250);
const CRD_WAIT_MAX: Duration = Duration::from_secs(5);
/// Repeats the reason about once a minute at the longest delay: a missing
/// permission looks the same as a definition that is not there yet, and it
/// never goes away by itself.
const CRD_WAIT_WARN_EVERY: u32 = 12;

fn watch_config() -> watcher::Config {
    watcher::Config::default().timeout(WATCH_TIMEOUT_SECS)
}

async fn wait_for_probe<E, F, Fut, S, SFut>(
    mut probe: F,
    mut sleep: S,
    initial_delay: Duration,
    max_delay: Duration,
) where
    E: std::fmt::Display,
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<(), E>>,
    S: FnMut(Duration) -> SFut,
    SFut: std::future::Future<Output = ()>,
{
    let mut delay = initial_delay;
    let mut failures: u32 = 0;
    loop {
        match probe().await {
            Ok(()) => {
                if failures > 0 {
                    info!("Pg2osync CRD is served; starting controller");
                }
                return;
            }
            Err(e) => {
                if failures == 0 {
                    info!("waiting for Pg2osync CRD to be served: {e}");
                } else if failures.is_multiple_of(CRD_WAIT_WARN_EVERY) {
                    warn!("still waiting for Pg2osync CRD to be served: {e}");
                } else {
                    debug!("Pg2osync CRD still not served: {e}");
                }
                failures = failures.saturating_add(1);
                sleep(delay).await;
                delay = delay.saturating_mul(2).min(max_delay);
            }
        }
    }
}

/// Wait until `Pg2osync` appears in discovery and answers a `LIST`, without
/// reading cluster-scoped `CustomResourceDefinition` objects (the operator
/// intentionally runs with a namespaced `Role`, not a `ClusterRole`).
async fn wait_for_crd(client: &Client, crs: &Api<Pg2osync>) {
    let gvk = GroupVersionKind::gvk(
        &Pg2osync::group(&()),
        &Pg2osync::version(&()),
        &Pg2osync::kind(&()),
    );
    let lp = ListParams::default().limit(1);
    wait_for_probe(
        || async {
            kube::discovery::pinned_kind(client, &gvk).await?;
            crs.list(&lp).await?;
            Ok::<(), kube::Error>(())
        },
        tokio::time::sleep,
        CRD_WAIT_INITIAL,
        CRD_WAIT_MAX,
    )
    .await;
}

/// Watch the namespace the operator runs in until the process is stopped.
pub async fn run(client: Client, images: Images) -> Result<(), Error> {
    let service_monitor_available =
        match kube::discovery::pinned_kind(&client, &resources::service_monitor_gvk()).await {
            Ok(_) => true,
            Err(e) => {
                info!(
                    "no ServiceMonitor kind in this cluster ({e}); serviceMonitor will be skipped"
                );
                false
            }
        };

    let crs: Api<Pg2osync> = Api::default_namespaced(client.clone());
    wait_for_crd(&client, &crs).await;
    let context = Arc::new(Context {
        client: client.clone(),
        images,
        service_monitor_available,
    });

    let controller = Controller::new(crs, watch_config());
    let store = controller.store();
    controller
        .owns(
            Api::<Deployment>::default_namespaced(client.clone()),
            watch_config(),
        )
        .owns(
            Api::<ConfigMap>::default_namespaced(client.clone()),
            watch_config(),
        )
        .watches(
            Api::<ConfigMap>::default_namespaced(client),
            watch_config(),
            move |cm| {
                let Some(namespace) = cm.namespace() else {
                    return Vec::new();
                };
                crs_referencing_config_map(&store, &namespace, &cm.name_any())
            },
        )
        .run(reconcile, error_policy, context)
        .for_each(|result| async move {
            match result {
                Ok((object, _)) => info!(name = %object.name, "reconciled"),
                Err(e) => warn!("reconcile did not run: {e}"),
            }
        })
        .await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    #[test]
    fn watch_timeout_is_bounded_below_the_default_290_seconds() {
        let cfg = watch_config();
        assert!(
            matches!(cfg.timeout, Some(secs) if secs > 0 && secs < 290),
            "expected watch timeout below 290s default, got {:?}",
            cfg.timeout
        );
    }

    #[tokio::test]
    async fn wait_for_probe_retries_with_capped_backoff_until_ready() {
        let attempts = AtomicUsize::new(0);
        let delays = Mutex::new(Vec::new());
        wait_for_probe(
            || async {
                if attempts.fetch_add(1, Ordering::Relaxed) < 3 {
                    Err("404 not found")
                } else {
                    Ok(())
                }
            },
            |d| {
                delays.lock().expect("unpoisoned").push(d);
                std::future::ready(())
            },
            Duration::from_millis(250),
            Duration::from_millis(600),
        )
        .await;
        assert_eq!(attempts.load(Ordering::Relaxed), 4);
        assert_eq!(
            *delays.lock().expect("unpoisoned"),
            vec![
                Duration::from_millis(250),
                Duration::from_millis(500),
                Duration::from_millis(600),
            ]
        );
    }
}
