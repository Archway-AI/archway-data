use super::*;

impl SqlDialect {
    fn quote(self, name: &str) -> String {
        if self == Self::BigQuery {
            // BigQuery names are validated before interpolation.
            format!("`{name}`")
        } else {
            format!("\"{}\"", name.replace('"', "\"\""))
        }
    }

    fn cast(self, quoted: &str, ty: ColumnType) -> String {
        use ColumnType::*;
        let target = match (self, ty) {
            (Self::BigQuery | Self::Snowflake, Json) => return format!("PARSE_JSON({quoted})"),
            (Self::BigQuery, Varchar) => "STRING",
            (Self::BigQuery, Bigint) => "INT64",
            (Self::BigQuery, Boolean) => "BOOL",
            (Self::BigQuery, Double) => "FLOAT64",
            (Self::BigQuery, Decimal) => "NUMERIC",
            (Self::BigQuery, Timestamptz) => "TIMESTAMP",
            (Self::Postgres, Double) => "DOUBLE PRECISION",
            (Self::Snowflake, Timestamptz) => "TIMESTAMP_TZ",
            _ => ty.duckdb_ddl(),
        };
        format!("CAST({quoted} AS {target})")
    }
}

impl CompatViewOptions {
    fn validate(&self) -> Result<()> {
        identifier(&self.source_schema)?;
        identifier(&self.view_schema)?;
        if let Some(catalog) = &self.catalog
            && (catalog.is_empty()
                || catalog.chars().any(char::is_control)
                || (self.dialect == SqlDialect::BigQuery
                    && !catalog
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))))
        {
            return Err(Invalid("invalid compatibility catalog"));
        }
        Ok(())
    }

    fn qualified(&self, schema: &str, table: Option<&str>) -> String {
        let parts = self
            .catalog
            .as_deref()
            .into_iter()
            .chain([schema])
            .chain(table);
        if self.dialect == SqlDialect::BigQuery {
            self.dialect.quote(&parts.collect::<Vec<_>>().join("."))
        } else {
            parts
                .map(|p| self.dialect.quote(p))
                .collect::<Vec<_>>()
                .join(".")
        }
    }
}

struct ViewTable<'a> {
    name: &'a str,
    view: Option<&'a str>,
    aliases: &'a BTreeMap<String, String>,
    columns: &'a BTreeMap<String, String>,
    types: &'a BTreeMap<String, ColumnType>,
    injected: Option<&'a str>,
    child: bool,
    projected: bool,
}

impl ViewTable<'_> {
    fn select(
        &self,
        dialect: SqlDialect,
        aliases: &BTreeMap<String, String>,
        disposition: WriteDisposition,
    ) -> Result<String> {
        let mut fields = BTreeMap::new();
        for name in self
            .columns
            .values()
            .map(String::as_str)
            .chain(self.injected)
        {
            identifier(name)?;
            fields.insert(name.to_ascii_lowercase(), (name, None));
        }
        for (name, ty) in self.types {
            identifier(name)?;
            fields
                .entry(name.to_ascii_lowercase())
                .or_insert((name, None))
                .1 = Some(*ty);
        }
        let mut names = BTreeSet::from(["_fivetran_synced".to_owned()]);
        let mut select = vec![format!(
            "{} AS {}",
            dialect.quote("_archway_extracted_at"),
            dialect.quote("_fivetran_synced")
        )];
        let expression = |column: &str, ty: Option<ColumnType>| {
            let quoted = dialect.quote(column);
            match ty {
                Some(ty) => dialect.cast(&quoted, ty),
                None => quoted,
            }
        };
        if disposition == WriteDisposition::Scd2 {
            let timestamp = Some(ColumnType::Timestamptz);
            for (column, alias, ty) in [
                ("_archway_valid_from", "_fivetran_start", timestamp),
                ("_archway_valid_to", "_fivetran_end", timestamp),
                ("_archway_is_current", "_fivetran_active", None),
            ] {
                names.insert(alias.to_owned());
                select.push(format!(
                    "{} AS {}",
                    expression(column, ty),
                    dialect.quote(alias)
                ));
            }
        }
        for (key, &(field, ty)) in &fields {
            if !names.insert(key.clone()) {
                return Err(Invalid("duplicate compatibility column"));
            }
            let mut expr = expression(field, ty);
            if ty.is_some() {
                expr.push_str(&format!(" AS {}", dialect.quote(field)));
            }
            select.push(expr);
        }
        for (column, alias) in aliases {
            identifier(alias)?;
            let system = crate::spec::compat_metadata(column, self.child);
            if !system {
                identifier(column)?;
            }
            let source = fields.get(&column.to_ascii_lowercase());
            if (self.projected && !system && source.is_none())
                || !names.insert(alias.to_ascii_lowercase())
            {
                return Err(Invalid("invalid compatibility alias"));
            }
            let (field, ty) = source.copied().unwrap_or((column, None));
            select.push(format!(
                "{} AS {}",
                expression(field, ty),
                dialect.quote(alias)
            ));
        }
        Ok(select.join(", "))
    }
}

/// Render the audit's migration views against the requested source schema.
pub fn render_compat_views_sql(
    spec: &RestSourceSpec,
    audit: &ErdPackAudit,
    options: &CompatViewOptions,
) -> Result<String> {
    if spec.name != audit.provider {
        return Err(Invalid("ERD source differs from audit"));
    }
    Ok(render(spec, Some(audit), options)?.sql())
}

impl CompatViewStatements {
    fn sql(&self) -> String {
        let mut sql = String::from(
            "-- Archway Data is independent. Fivetran is a trademark of Fivetran Inc.\n",
        );
        for statement in std::iter::once(&self.schema_ddl).chain(&self.view_statements) {
            sql.push_str(statement);
            sql.push_str(";\n");
        }
        sql
    }
}

/// Render the source's compatibility views as a SQL script and a view count.
pub fn render_source_compat_views(
    spec: &RestSourceSpec,
    options: &CompatViewOptions,
) -> Result<(String, usize)> {
    let statements = render_source_compat_view_statements(spec, options)?;
    Ok((statements.sql(), statements.view_count))
}

/// Compile the source's compatibility views for clients that execute one statement at a time.
pub fn render_source_compat_view_statements(
    spec: &RestSourceSpec,
    options: &CompatViewOptions,
) -> Result<CompatViewStatements> {
    render(spec, None, options)
}

fn render(
    spec: &RestSourceSpec,
    audit: Option<&ErdPackAudit>,
    options: &CompatViewOptions,
) -> Result<CompatViewStatements> {
    options.validate()?;
    let dialect = options.dialect;
    // PostgreSQL creates schemas in the connected database.
    let schema = if dialect == SqlDialect::Postgres {
        dialect.quote(&options.view_schema)
    } else {
        options.qualified(&options.view_schema, None)
    };
    let mut view_statements = Vec::new();
    // Connector names and tenant variables can change during scaffolding or offline replay.
    // Recognize the Shopify order projection shared by the incremental and bulk packs.
    let shopify_orders = spec.streams.iter().find(|stream| {
        stream.name == "orders"
            && stream.compat_view.as_deref() == Some("order")
            && stream
                .column_map
                .get("legacyResourceId")
                .is_some_and(|v| v == "id")
            && stream
                .column_map
                .contains_key("currentSubtotalPriceSet.shopMoney.amount")
    });
    let shopify = shopify_orders.is_some();
    let incremental_shopify = shopify_orders.is_some_and(|stream| stream.async_job.is_none());
    let mut names = BTreeSet::new();
    let mut entities = audit.map(|a| a.entities.iter());
    for stream in &spec.streams {
        let parent = ViewTable {
            name: &stream.name,
            view: stream.compat_view.as_deref(),
            aliases: &stream.compat_column_aliases,
            columns: &stream.column_map,
            types: &stream.column_types,
            injected: stream
                .parent_stream
                .as_ref()
                .and_then(|p| p.inject_field.as_deref()),
            child: false,
            projected: stream.projection.is_some(),
        };
        let children = stream.child_tables.iter().map(|child| ViewTable {
            name: &child.name,
            view: child.compat_view.as_deref(),
            aliases: &child.compat_column_aliases,
            columns: &child.column_map,
            types: &child.column_types,
            injected: Some(&child.parent_fk_column),
            child: true,
            projected: stream.projection.is_some(),
        });
        for table in std::iter::once(parent).chain(children) {
            let (view, aliases) = if let Some(entities) = &mut entities {
                let entity = entities
                    .next()
                    .filter(|e| e.table_name == table.name)
                    .ok_or(Invalid("ERD table differs from audit"))?;
                (entity.compat_view.as_str(), &entity.column_aliases)
            } else if let Some(view) = table.view {
                (view, table.aliases)
            } else {
                continue;
            };
            identifier(table.name)?;
            identifier(view)?;
            if !names.insert(view.to_ascii_lowercase()) {
                return Err(Invalid("duplicate compatibility view"));
            }
            let mut source = options.qualified(&options.source_schema, Some(table.name));
            if dialect == SqlDialect::DuckDb
                && options
                    .catalog
                    .as_ref()
                    .is_some_and(|c| c.eq_ignore_ascii_case(&options.source_schema))
            {
                // DuckDB strips the view's own catalog from base table references.
                // Keep all three names when the schema would then be ambiguous.
                source = format!("query_table('{}')", source.replace('\'', "''"));
            }
            let dest = options.qualified(&options.view_schema, Some(view));
            let mut select = table.select(dialect, aliases, stream.write_disposition)?;
            if shopify && view == "order_line" && !table.child {
                // Paginated lines lack the bulk export's array index. Rank numeric GIDs per order.
                let id = dialect.quote("id");
                select.push_str(&format!(
                    ", row_number() OVER (PARTITION BY {} ORDER BY length({id}), {id}) - 1 AS {}",
                    dialect.quote("order_id"),
                    dialect.quote("index")
                ));
            }
            let create = if dialect == SqlDialect::Postgres {
                view_statements.push(format!("DROP VIEW IF EXISTS {dest}"));
                "CREATE VIEW"
            } else {
                "CREATE OR REPLACE VIEW"
            };
            let mut query = format!("SELECT {select}\n  FROM {source}");
            if shopify && dialect == SqlDialect::DuckDb {
                query = shopify::dbt_query(view, query, &schema);
            }
            view_statements.push(format!("{create} {dest} AS\n  {query}"));
            if incremental_shopify && dialect == SqlDialect::DuckDb {
                for (name, query) in shopify::dbt_arrays(view, &dest, stream.write_disposition) {
                    if !names.insert(name.to_owned()) {
                        return Err(Invalid("duplicate compatibility view"));
                    }
                    let dest = options.qualified(&options.view_schema, Some(name));
                    view_statements.push(format!("CREATE OR REPLACE VIEW {dest} AS\n  {query}"));
                }
            }
        }
    }
    if entities.is_some_and(|mut e| e.next().is_some()) {
        return Err(Invalid("unexpected ERD entity"));
    }
    Ok(CompatViewStatements {
        view_schema: options.view_schema.clone(),
        schema_ddl: format!("CREATE SCHEMA IF NOT EXISTS {schema}"),
        view_statements,
        view_count: names.len(),
    })
}
