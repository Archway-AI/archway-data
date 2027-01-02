//! Bind each target to its publication plan and receipt capabilities.
//! The destinations crate defines atomicity, visible steps and recovery for each spec.
use std::collections::{BTreeMap, HashMap};

use archway_data_destinations::{
    CompatViewsPlan, DestinationCapabilities, DestinationError, DestinationPublishReceipt,
    DestinationPublishRequest, DestinationRouter, PostPublishVerification,
    auto_publish::TargetPublisher, bigquery::target_dataset, capabilities_for_spec, postgres,
    snowflake,
};
use archway_data_manifest::{ConnectorKind, ConnectorSpec, DestinationSpec, StoreManifest};
use archway_data_ops::NativeSpec;
use archway_data_rest::{CompatViewOptions, SqlDialect};

use super::adapters::{publish_live, publish_routed, remote_iceberg_secrets};
use super::{Seams, ViewSpec};
use crate::util::CliError;

pub(super) fn build_compat_views_plan(
    connector: &ConnectorSpec,
    destination: &DestinationSpec,
    views: ViewSpec<'_>,
) -> Result<Option<CompatViewsPlan>, CliError> {
    if connector.kind != ConnectorKind::RestSource || connector.transform.is_some() {
        return Ok(None);
    }
    let (dialect, source_schema, catalog) = match destination {
        DestinationSpec::Postgres { schema_prefix, .. } => (
            SqlDialect::Postgres,
            postgres::target_schema(schema_prefix, &connector.name)
                .map_err(|e| CliError::failure(e.to_string()))?,
            None,
        ),
        DestinationSpec::BigQuery { project, .. } => (
            SqlDialect::BigQuery,
            target_dataset(&connector.name).map_err(|e| CliError::failure(e.to_string()))?,
            Some(project.clone()),
        ),
        DestinationSpec::Snowflake(config) => {
            let (database, schema) = snowflake::target_schema(config);
            (SqlDialect::Snowflake, schema, Some(database))
        }
        _ => return Ok(None),
    };
    let invalid = || CliError::failure("invalid REST source for compatibility views");
    let loaded;
    let source = match views {
        ViewSpec::Load => {
            loaded = NativeSpec::load(connector).map_err(|_| invalid())?;
            loaded.as_ref()
        }
        ViewSpec::Snapshot(snapshot) => Some(snapshot.ok_or_else(invalid)?),
    };
    let Some(NativeSpec::Rest(spec)) = source else {
        return Ok(None);
    };
    let Some(views) = spec.compat_views.as_ref().filter(|v| v.enabled) else {
        return Ok(None);
    };
    let options = CompatViewOptions {
        dialect,
        source_schema,
        catalog,
        view_schema: views
            .view_schema
            .clone()
            .unwrap_or_else(|| format!("{}_fivetran", connector.provider)),
    };
    // Warehouse views are published only for ERD pack providers. PostgreSQL drops
    // the old views before the table swap and creates the new ones after it.
    if !archway_data_rest::list_erd_packs().contains(&connector.provider.as_str()) {
        return Ok(None);
    }
    let rendered = archway_data_rest::render_source_compat_view_statements(spec, &options)
        .map_err(|_| CliError::failure("cannot compile warehouse compatibility views"))?;
    let (drop_statements, create_statements) = rendered
        .view_statements
        .into_iter()
        .partition(|statement| statement.starts_with("DROP VIEW "));
    Ok(Some(CompatViewsPlan {
        view_schema: rendered.view_schema,
        schema_statement: rendered.schema_ddl,
        drop_statements,
        create_statements,
        view_count: rendered.view_count,
    }))
}

/// Each target has its own environment and router. A live transport must never
/// reach a preflight-only target, even when both use the same backend.
pub(super) struct ScopedDestination<'a> {
    spec: &'a DestinationSpec,
    env: BTreeMap<String, String>,
    live: bool,
    apply_compat_views: bool,
    views: ViewSpec<'a>,
}

impl<'a> ScopedDestination<'a> {
    pub(super) fn new(
        spec: &'a DestinationSpec,
        env: &HashMap<String, String>,
        live: bool,
        apply_compat_views: bool,
        views: ViewSpec<'a>,
    ) -> Self {
        let env = spec
            .env_names()
            .into_iter()
            .filter_map(|name| env.get(name).map(|v| (name.to_owned(), v.clone())))
            .collect();
        Self {
            spec,
            env,
            live,
            apply_compat_views,
            views,
        }
    }

    pub(super) fn secrets(&self) -> Vec<String> {
        let mut secrets = DestinationRouter::new(self.env.clone()).secrets_for(self.spec);
        secrets.extend(remote_iceberg_secrets(self.spec, &self.env));
        secrets
    }

    pub(super) fn publish(
        &self,
        manifest: &StoreManifest,
        connector: &ConnectorSpec,
        request: DestinationPublishRequest,
        seams: Seams<'_>,
    ) -> Result<DestinationPublishReceipt, DestinationError> {
        self.publish_with_evidence(manifest, connector, request, seams, &mut None)
    }

    /// [`Self::publish`] that also hands back what the routed backend verifiably left
    /// visible in `evidence`, so a failure keeps its attempt-specific evidence.
    pub(super) fn publish_with_evidence(
        &self,
        manifest: &StoreManifest,
        connector: &ConnectorSpec,
        mut request: DestinationPublishRequest,
        seams: Seams<'_>,
        evidence: &mut Option<PostPublishVerification>,
    ) -> Result<DestinationPublishReceipt, DestinationError> {
        *evidence = None;
        if self.apply_compat_views {
            let plan = build_compat_views_plan(connector, self.spec, self.views)
                .map_err(|e| DestinationError::InvalidConfig(e.message))?;
            request = request.with_compat_views(plan);
        }
        let router = DestinationRouter::new(self.env.clone());
        let receipt = if self.live {
            publish_live(
                manifest, self.spec, &self.env, router, &request, seams, evidence,
            )
        } else {
            publish_routed(router, self.spec, &request, evidence)
        }?;
        // `publish` and every automatic target pass through here. A receipt replayed
        // from a journal written before capabilities were recorded carries none.
        Ok(receipt.with_capabilities_for_spec(self.spec))
    }
}

pub(super) struct AutoPublisher<'a> {
    pub(super) manifest: &'a StoreManifest,
    pub(super) connector: &'a ConnectorSpec,
    #[cfg(test)]
    pub(super) seams: Seams<'a>,
    /// What the last target's routed backend verifiably left visible.
    pub(super) last_verification: Option<PostPublishVerification>,
}

impl<'a> TargetPublisher for AutoPublisher<'a> {
    type Spec = ScopedDestination<'a>;

    fn secrets(&self, spec: &Self::Spec) -> Vec<String> {
        spec.secrets()
    }

    fn capabilities(&self, spec: &Self::Spec) -> DestinationCapabilities {
        capabilities_for_spec(spec.spec)
    }

    fn publish_target(
        &mut self,
        spec: &Self::Spec,
        mut request: DestinationPublishRequest,
    ) -> Result<DestinationPublishReceipt, DestinationError> {
        if self.connector.transform.is_none() {
            request
                .source_schema
                .clone_from(&self.connector.dataset_name);
        }
        #[cfg(test)]
        let seams = self.seams;
        #[cfg(not(test))]
        let seams = ();
        spec.publish_with_evidence(
            self.manifest,
            self.connector,
            request,
            seams,
            &mut self.last_verification,
        )
    }

    fn last_verification(&self) -> Option<PostPublishVerification> {
        self.last_verification.clone()
    }
}
