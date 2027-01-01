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
        self.fits(&self.source_schema)?;
        self.fits(&self.view_schema)?;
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

    /// PostgreSQL silently truncates names past `NAMEDATALEN - 1` bytes, so a longer
    /// name would address another schema or view.
    fn fits(&self, name: &str) -> Result<()> {
        if self.dialect == SqlDialect::Postgres && name.len() > 63 {
            return Err(Invalid("PostgreSQL identifier exceeds 63 bytes"));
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
        shopify_view: Option<&str>,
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
            if let Some(view) = shopify_view {
                expr = match (view, field) {
                    ("order_line", "id") | ("order_line_refund", "order_line_id") => {
                        format!("regexp_replace({expr}, '^gid://shopify/LineItem/', '')")
                    }
                    ("order_line_refund", "restock_type")
                    | ("transaction", "kind" | "status")
                    | ("fulfillment" | "product", "status")
                    | ("order", "financial_status" | "fulfillment_status") => {
                        format!("lower({expr})")
                    }
                    _ => expr,
                };
            } else if self.view == Some("event")
                && field == "timestamp"
                && ty == Some(ColumnType::Bigint)
                && self.columns.contains_key("attributes.timestamp")
                && self.columns.contains_key("attributes.event_properties")
            {
                let function = match dialect {
                    SqlDialect::DuckDb | SqlDialect::Postgres => "to_timestamp",
                    SqlDialect::BigQuery => "TIMESTAMP_SECONDS",
                    SqlDialect::Snowflake => "TO_TIMESTAMP_NTZ",
                };
                expr = format!("{function}({expr})");
            }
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
    let mut views = Vec::new();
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
            // Bulk sync installs its original order and line projections. The exported
            // audit script also projects every financial child from the raw tables.
            if shopify
                && !incremental_shopify
                && audit.is_none()
                && !matches!(view, "order" | "order_line")
            {
                continue;
            }
            identifier(table.name)?;
            identifier(view)?;
            options.fits(table.name)?;
            options.fits(view)?;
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
            let mut select = table.select(
                dialect,
                aliases,
                stream.write_disposition,
                shopify.then_some(view),
            )?;
            if shopify && view == "order_line" && !table.child {
                // Paginated lines lack the bulk export's array index. Rank numeric GIDs per order.
                let id = dialect.quote("id");
                select.push_str(&format!(
                    ", row_number() OVER (PARTITION BY {} ORDER BY length({id}), {id}) - 1 AS {}",
                    dialect.quote("order_id"),
                    dialect.quote("index")
                ));
            }
            if shopify && view == "order" {
                let object = match dialect {
                    SqlDialect::DuckDb | SqlDialect::BigQuery => "json_object",
                    SqlDialect::Postgres => "json_build_object",
                    SqlDialect::Snowflake => "OBJECT_CONSTRUCT_KEEP_NULL",
                };
                select.push_str(&format!(
                    ", {object}('shop_money', {object}('amount', {}, 'currency_code', {})) AS {}",
                    dialect.cast(&dialect.quote("total_shipping_price"), ColumnType::Decimal),
                    dialect.quote("currency"),
                    dialect.quote("total_shipping_price_set"),
                ));
            }
            let mut query = format!("SELECT {select}\n  FROM {source}");
            if shopify && view == "order_adjustment" {
                let reason = dialect.quote("reason");
                let kind = dialect.quote("kind");
                let order = dialect.quote("order_id");
                let refund = options.qualified(&options.view_schema, Some("refund"));
                // The Admin API exposes a nullable discrepancy reason. Keep the raw
                // reason and map only known codes to the legacy adjustment kinds.
                let codes = [
                    ("REFUND_DISCREPANCY", "refund_discrepancy"),
                    ("PENDING_REFUND_DISCREPANCY", "refund_discrepancy"),
                    ("FULL_RETURN_BALANCING_ADJUSTMENT", "refund_discrepancy"),
                    ("SHIPPING_REFUND", "shipping_refund"),
                    ("RESTOCK", "restocking_fee"),
                    ("RESTOCKING_FEE", "restocking_fee"),
                    ("RETURN_FEE", "return_fee"),
                    ("TAX_REFUND", "tax_refund"),
                ];
                let kinds = codes
                    .map(|(code, label)| {
                        format!("SELECT '{code}' AS {reason}, '{label}' AS {kind}")
                    })
                    .join(" UNION ALL ");
                let parent = if table.child {
                    String::new()
                } else {
                    format!(", r.{order}")
                };
                query = format!(
                    "SELECT a.*{parent}, k.{kind} FROM ({query}) a JOIN {refund} r ON r.{} = a.{} \
                     LEFT JOIN ({kinds}) k ON k.{reason} = upper(replace(a.{reason}, ' ', '_'))",
                    dialect.quote("id"),
                    dialect.quote("refund_id"),
                );
            }
            views.push((dest.clone(), query));
            if incremental_shopify {
                for (name, query) in shopify_arrays(dialect, view, &dest, stream.write_disposition)
                {
                    if !names.insert(name.to_owned()) {
                        return Err(Invalid("duplicate compatibility view"));
                    }
                    views.push((options.qualified(&options.view_schema, Some(name)), query));
                }
            }
        }
    }
    if entities.is_some_and(|mut e| e.next().is_some()) {
        return Err(Invalid("unexpected ERD entity"));
    }
    // PostgreSQL must drop dependent arrays and adjustments before their parent views.
    let postgres = dialect == SqlDialect::Postgres;
    let mut view_statements = Vec::new();
    let drop_view = |dest: &str| format!("DROP VIEW IF EXISTS {dest}");
    if postgres && incremental_shopify {
        view_statements.extend(views.iter().rev().map(|(dest, _)| drop_view(dest)));
    }
    let create = if postgres {
        "CREATE VIEW"
    } else {
        "CREATE OR REPLACE VIEW"
    };
    for (dest, query) in views {
        if postgres && !incremental_shopify {
            view_statements.push(drop_view(&dest));
        }
        view_statements.push(format!("{create} {dest} AS\n  {query}"));
    }
    Ok(CompatViewStatements {
        view_schema: options.view_schema.clone(),
        schema_ddl: format!("CREATE SCHEMA IF NOT EXISTS {schema}"),
        view_statements,
        view_count: names.len(),
    })
}

// dbt_shopify reads these JSON arrays as relations with zero-based positions.
fn shopify_arrays(
    dialect: SqlDialect,
    view: &str,
    parent: &str,
    disposition: WriteDisposition,
) -> Vec<(&'static str, String)> {
    use ColumnType::*;
    use SqlDialect::*;
    let q = |name: &str| dialect.quote(name);
    let mut metadata = vec!["_fivetran_synced"];
    if disposition == WriteDisposition::Scd2 {
        metadata.extend(["_fivetran_start", "_fivetran_end", "_fivetran_active"]);
    }
    let expand = |column: &str, fk: &str, fields: &[(&str, &str, ColumnType)]| {
        let array = format!("p.{}", q(column));
        let (items, index) = match dialect {
            DuckDb => (
                format!("LATERAL json_each({array}) j"),
                "CAST(j.key AS BIGINT)",
            ),
            Postgres => (
                format!("LATERAL json_array_elements({array}) WITH ORDINALITY AS j(value, pos)"),
                "j.pos - 1",
            ),
            BigQuery => (
                format!("UNNEST(JSON_QUERY_ARRAY({array})) AS j WITH OFFSET AS pos"),
                "pos",
            ),
            Snowflake => (format!("LATERAL FLATTEN(INPUT => {array}) j"), "j.index"),
        };
        let mut select: Vec<_> = metadata
            .iter()
            .map(|name| format!("p.{}", q(name)))
            .collect();
        select.push(format!("{index} AS {}", q("index")));
        select.push(format!("p.{} AS {}", q("id"), q(fk)));
        if column == "quantities" {
            select.push(format!("p.{}", q("inventory_item_id")));
        }
        for &(path, name, ty) in fields {
            let json_path = if path.is_empty() {
                "$".into()
            } else {
                format!("$.{path}")
            };
            let scalar = match dialect {
                DuckDb => format!("j.value->>'{json_path}'"),
                Postgres => format!("j.value #>> '{{{}}}'", path.replace('.', ",")),
                BigQuery => format!("JSON_VALUE(j, '{json_path}')"),
                Snowflake if path.is_empty() => "j.value".into(),
                Snowflake => format!("GET_PATH(j.value, '{path}')"),
            };
            select.push(format!("{} AS {}", dialect.cast(&scalar, ty), q(name)));
        }
        format!("SELECT {} FROM {parent} p, {items}", select.join(", "))
    };
    let taxes = |fk| {
        expand(
            "tax_lines",
            fk,
            &[
                ("title", "title", Varchar),
                ("rate", "rate", Double),
                ("priceSet.shopMoney.amount", "price", Decimal),
            ],
        )
    };
    match view {
        "order_line" => vec![
            (
                "discount_allocation",
                expand(
                    "discount_allocations",
                    "order_line_id",
                    &[
                        (
                            "discountApplication.index",
                            "discount_application_index",
                            Bigint,
                        ),
                        ("allocatedAmountSet.shopMoney.amount", "amount", Decimal),
                        (
                            "allocatedAmountSet.shopMoney.currencyCode",
                            "amount_set_shop_money_currency_code",
                            Varchar,
                        ),
                    ],
                ),
            ),
            ("tax_line", taxes("order_line_id")),
        ],
        "order_shipping_line" => vec![("order_shipping_tax_line", taxes("order_shipping_line_id"))],
        "inventory_level" => vec![(
            "inventory_quantity",
            expand(
                "quantities",
                "inventory_level_id",
                &[
                    ("id", "id", Varchar),
                    ("name", "name", Varchar),
                    ("quantity", "quantity", Bigint),
                    ("updatedAt", "updated_at", Timestamptz),
                ],
            ),
        )],
        "customer" | "order" | "product" => {
            let tag = match view {
                "customer" => "customer_tag",
                "order" => "order_tag",
                _ => "product_tag",
            };
            vec![(
                tag,
                expand("tags", &format!("{view}_id"), &[("", "value", Varchar)]),
            )]
        }
        _ => vec![],
    }
}
