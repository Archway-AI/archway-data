//! The daemon's connector threads run blocking jobs. Tokio keeps their leases alive.
use std::collections::HashMap;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::Arc;
use std::time::Duration;

use archway_data_ledger::{LeaseStore, open_lease_store};
use archway_data_manifest::StoreManifest;
use tokio::runtime::{Handle, Runtime};
use tokio::sync::oneshot;
use tokio::time::{Instant, MissedTickBehavior, interval_at};

use crate::{cli_error, util::CliError};

pub struct DaemonLeases {
    handle: Handle,
    store: Arc<dyn LeaseStore>,
    owner: String,
    ttl: Duration,
}

fn default_owner(env: &HashMap<String, String>) -> Result<String, CliError> {
    let nonempty = |s: &String| !s.trim().is_empty();
    let read_host = |path: &str| std::fs::read_to_string(path).ok().filter(nonempty);
    let run_hostname = |path: &str| {
        let output = std::process::Command::new(path).output().ok()?;
        if !output.status.success() {
            return None;
        }
        String::from_utf8(output.stdout).ok().filter(nonempty)
    };
    let host = read_host("/proc/sys/kernel/hostname")
        .or_else(|| env.get("HOSTNAME").cloned().filter(nonempty))
        .or_else(|| read_host("/etc/hostname"))
        .or_else(|| run_hostname("/bin/hostname"))
        .or_else(|| run_hostname("hostname"))
        .ok_or_else(|| CliError::failure("cannot determine hostname, set --lease-owner"))?;
    Ok(format!("{}-{}", host.trim(), std::process::id()))
}

/// Stop starting new phases if the renewal task has lost ownership.
#[derive(Default)]
pub struct LeaseWatch(Option<oneshot::Sender<()>>);

impl LeaseWatch {
    pub fn check(&self) -> Result<(), CliError> {
        if self.0.as_ref().is_some_and(oneshot::Sender::is_closed) {
            return Err(CliError::failure("connector lease lost"));
        }
        Ok(())
    }
}

impl DaemonLeases {
    pub fn open(
        rt: &Runtime,
        manifest: &StoreManifest,
        env: &HashMap<String, String>,
        owner: Option<String>,
        ttl: Duration,
    ) -> Result<Option<Self>, CliError> {
        if manifest.ledger_dsn_env.is_none() && owner.is_none() {
            return Ok(None);
        }
        let owner = match owner {
            Some(id) => id,
            None => default_owner(env)?,
        };
        let scoped = manifest
            .ledger_dsn_env
            .iter()
            .filter_map(|name| env.get(name).map(|v| (name.clone(), v.clone())))
            .collect();
        let store = rt
            .block_on(open_lease_store(manifest, &scoped))
            .map_err(cli_error)?;
        Ok(Some(Self {
            handle: rt.handle().clone(),
            store: store.into(),
            owner,
            ttl,
        }))
    }

    /// None indicates contention. Stop and join the renewer before releasing the fenced lease.
    pub fn run<T>(
        &self,
        merchant: &str,
        name: &str,
        job: impl FnOnce(&LeaseWatch) -> Result<T, CliError>,
    ) -> Result<Option<T>, CliError> {
        let ttl = self.ttl;
        let Some(lease) = self
            .handle
            .block_on(self.store.acquire_lease(merchant, name, &self.owner, ttl))
            .map_err(cli_error)?
        else {
            return Ok(None);
        };
        let (stop, mut stopped) = oneshot::channel();
        let store = Arc::clone(&self.store);
        let mut current = lease.clone();
        let period = ttl / 3;
        let first = Instant::now() + period;
        let renewer = self.handle.spawn(async move {
            let mut timer = interval_at(first, period);
            timer.set_missed_tick_behavior(MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    biased;
                    _ = &mut stopped => return Ok::<(), CliError>(()),
                    _ = timer.tick() => {}
                }
                current = store
                    .renew_lease(&current, ttl)
                    .await
                    .map_err(cli_error)?
                    .ok_or_else(|| CliError::failure("connector lease lost"))?;
            }
        });
        // Drop the sender on return or unwind, then finish cleanup before propagating a panic.
        let result = catch_unwind(AssertUnwindSafe(|| job(&LeaseWatch(Some(stop)))));
        let renewed = self.handle.block_on(renewer);
        let released = self.handle.block_on(self.store.release_lease(&lease));
        let result = result.unwrap_or_else(|payload| resume_unwind(payload));
        renewed.map_err(|_| CliError::failure("lease renewal task stopped"))??;
        if !released.map_err(cli_error)? {
            return Err(CliError::failure("connector lease lost before release"));
        }
        result.map(Some)
    }
}

#[cfg(unix)]
#[test]
fn default_owner_without_hostname_env() {
    let owner = default_owner(&HashMap::new()).unwrap();
    let host = owner
        .strip_suffix(&format!("-{}", std::process::id()))
        .unwrap();
    assert!(!host.is_empty());
    assert_eq!(host, host.trim());
}

#[test]
fn panicking_job_releases_lease_before_resuming_unwind() {
    use archway_data_ledger::{SqliteLeaseStore, SyncLedger};

    let dir = tempfile::tempdir().unwrap();
    let ledger = SyncLedger::open(dir.path().canonicalize().unwrap()).unwrap();
    let rt = crate::runtime().unwrap();
    let leases = DaemonLeases {
        handle: rt.handle().clone(),
        store: Arc::new(SqliteLeaseStore::new(&ledger)),
        owner: "first".into(),
        ttl: Duration::from_secs(300),
    };
    let panic = catch_unwind(AssertUnwindSafe(|| {
        leases.run::<()>("store", "orders", |_| panic!("job failed"))
    }))
    .unwrap_err();
    assert_eq!(panic.downcast_ref::<&str>(), Some(&"job failed"));

    let peer = SqliteLeaseStore::new(&ledger);
    let next = rt
        .block_on(peer.acquire_lease("store", "orders", "second", leases.ttl))
        .unwrap()
        .expect("another owner should acquire immediately");
    assert_eq!(next.fencing_token, 2);
}
