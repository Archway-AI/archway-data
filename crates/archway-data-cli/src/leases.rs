//! The daemon's connector threads run blocking jobs. Tokio keeps their leases alive.
use std::collections::HashMap;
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
    let host = std::fs::read_to_string("/proc/sys/kernel/hostname")
        .ok()
        .or_else(|| env.get("HOSTNAME").cloned())
        .or_else(|| std::fs::read_to_string("/etc/hostname").ok())
        .filter(|s| !s.trim().is_empty())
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
        // Dropping the sender stops the renewer even when the job returns an error.
        let result = job(&LeaseWatch(Some(stop)));
        let renewed = self.handle.block_on(renewer);
        let released = self.handle.block_on(self.store.release_lease(&lease));
        renewed.map_err(|_| CliError::failure("lease renewal task stopped"))??;
        if !released.map_err(cli_error)? {
            return Err(CliError::failure("connector lease lost before release"));
        }
        result.map(Some)
    }
}
