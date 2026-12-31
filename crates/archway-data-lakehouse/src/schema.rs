//! DuckDB → Iceberg v2 type mapping and schema evolution against a catalog table.
//!
//! Field ids are matched by column name: identical types and legal Iceberg v2 promotions
//! (`int → long`, `float → double`, `decimal(P,S) → decimal(P',S)` with `P' ≥ P`) keep the
//! existing id; reordering is free; new columns get fresh ids and are optional on existing
//! tables; anything else fails closed with [`LakehouseError::SchemaIncompatible`] before any
//! data is exported or uploaded.
//!
//! Field `doc` strings and the schema's `identifier-field-ids` are carried over by field id.
//! A change that drops an identifier field or makes one optional is refused.
//!
//! Catalog-supplied type names are never echoed verbatim into errors: they are reduced to a
//! fixed vocabulary ([`safe_type_name`]) so hostile catalog JSON cannot smuggle data into
//! diagnostics.

use std::collections::BTreeMap;

use archway_data_destinations::{SourceColumn, SourceTable};
use serde_json::{Value, json};

use crate::error::{LakehouseError, Result};
use crate::iceberg_rest::LoadedTable;

/// One column mapped to Iceberg.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IcebergColumn {
    /// Column name.
    pub name: String,
    /// Iceberg primitive type.
    pub iceberg_type: String,
    /// DuckDB cast applied at export when the physical type must change.
    pub cast: Option<&'static str>,
    /// Source column is `NOT NULL`.
    pub required: bool,
}

/// A resolved Iceberg schema field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedField {
    /// Field id.
    pub id: i64,
    /// Name.
    pub name: String,
    /// Iceberg type.
    pub field_type: String,
    /// Required flag.
    pub required: bool,
    /// Export cast.
    pub cast: Option<&'static str>,
    /// Field documentation carried over from the catalog schema (by field id).
    pub doc: Option<String>,
}

/// The schema a publish writes.
#[derive(Debug, Clone, PartialEq)]
pub struct ResolvedSchema {
    /// Schema id (existing or newly assigned).
    pub schema_id: i64,
    /// Iceberg schema JSON.
    pub json: Value,
    /// Fields in source column order.
    pub fields: Vec<ResolvedField>,
    /// `last-column-id` after this schema.
    pub last_column_id: i64,
    /// Whether an `add-schema` update is required.
    pub changed: bool,
}

fn parse_decimal(t: &str) -> Option<(u8, u8)> {
    let inner = t.strip_prefix("decimal(")?.strip_suffix(')')?;
    let (p, s) = inner.split_once(',')?;
    Some((p.trim().parse().ok()?, s.trim().parse().ok()?))
}

fn normalize_type(t: &str) -> String {
    match parse_decimal(&t.to_ascii_lowercase()) {
        Some((p, s)) => format!("decimal({p}, {s})"),
        None => t.to_ascii_lowercase(),
    }
}

/// Iceberg primitive type names this crate recognises verbatim.
const KNOWN_TYPES: &[&str] = &[
    "boolean",
    "int",
    "long",
    "float",
    "double",
    "string",
    "date",
    "time",
    "timestamp",
    "timestamptz",
    "timestamp_ns",
    "timestamptz_ns",
    "binary",
    "uuid",
];

/// Fixed-vocabulary diagnostic spelling of an Iceberg type: a known primitive, a
/// re-rendered `decimal(P, S)`, `nested` or `unrecognized`. Never echoes arbitrary input.
pub fn safe_type_name(t: &str) -> String {
    let n = normalize_type(t);
    if let Some((p, s)) = parse_decimal(&n) {
        return format!("decimal({p}, {s})");
    }
    match KNOWN_TYPES.iter().find(|k| **k == n) {
        Some(k) => (*k).to_string(),
        None if n == NESTED => NESTED.to_string(),
        None => "unrecognized".to_string(),
    }
}

/// Sentinel recorded for nested (struct / list / map) catalog fields.
const NESTED: &str = "nested";

/// Whether `from → to` is a legal Iceberg v2 type promotion (or identity).
pub fn legal_promotion(from: &str, to: &str) -> bool {
    let (from, to) = (normalize_type(from), normalize_type(to));
    if from == to {
        return true;
    }
    match (from.as_str(), to.as_str()) {
        ("int", "long") | ("float", "double") => true,
        (f, t) => match (parse_decimal(f), parse_decimal(t)) {
            (Some((p1, s1)), Some((p2, s2))) => s1 == s2 && p2 >= p1,
            _ => false,
        },
    }
}

/// Map one DuckDB column.
pub fn map_column(col: &SourceColumn) -> Result<IcebergColumn> {
    let t = col.duckdb_type.to_ascii_uppercase();
    let (iceberg_type, cast): (String, Option<&'static str>) = match t.as_str() {
        "BOOLEAN" => ("boolean".into(), None),
        "TINYINT" | "SMALLINT" | "UTINYINT" | "USMALLINT" => ("int".into(), Some("INTEGER")),
        "INTEGER" => ("int".into(), None),
        "UINTEGER" => ("long".into(), Some("BIGINT")),
        "BIGINT" => ("long".into(), None),
        "FLOAT" | "REAL" => ("float".into(), None),
        "DOUBLE" => ("double".into(), None),
        "VARCHAR" => ("string".into(), None),
        "JSON" => ("string".into(), Some("VARCHAR")),
        "DATE" => ("date".into(), None),
        "TIME" => ("time".into(), None),
        "TIMESTAMP" => ("timestamp".into(), None),
        "TIMESTAMP_S" | "TIMESTAMP_MS" | "TIMESTAMP_NS" => ("timestamp".into(), Some("TIMESTAMP")),
        "TIMESTAMP WITH TIME ZONE" => ("timestamptz".into(), None),
        "BLOB" => ("binary".into(), None),
        "UUID" => ("uuid".into(), None),
        other if other.starts_with("DECIMAL(") => {
            match parse_decimal(&other.to_ascii_lowercase()) {
                Some((p, s)) if (1..=38).contains(&p) && s <= p => {
                    (format!("decimal({p}, {s})"), None)
                }
                _ => return Err(unsupported(col)),
            }
        }
        _ => return Err(unsupported(col)),
    };
    Ok(IcebergColumn {
        name: col.name.clone(),
        iceberg_type,
        cast,
        required: !col.nullable,
    })
}

/// Fixed-vocabulary category for an unsupported DuckDB type declaration.
///
/// Never copies any part of the declaration: `ENUM('label', ...)` labels, `STRUCT(...)`
/// field names, `DECIMAL(p, s)` arguments and user-defined type names can all carry
/// source-derived values, so only a closed set of category tokens is ever returned.
pub fn unsupported_type_category(duckdb_type: &str) -> &'static str {
    let t = duckdb_type.trim().to_ascii_uppercase();
    if t.ends_with("[]") {
        return "LIST";
    }
    if t.ends_with(']') {
        return "ARRAY";
    }
    const PREFIXES: &[(&str, &str)] = &[
        ("ENUM", "ENUM"),
        ("STRUCT", "STRUCT"),
        ("MAP", "MAP"),
        ("UNION", "UNION"),
        ("LIST", "LIST"),
        ("BITSTRING", "BIT"),
        ("BIT", "BIT"),
        ("INTERVAL", "INTERVAL"),
        ("DECIMAL", "DECIMAL"),
        ("NUMERIC", "DECIMAL"),
    ];
    for (prefix, token) in PREFIXES {
        if let Some(rest) = t.strip_prefix(prefix)
            && (rest.is_empty() || rest.starts_with('(') || rest.starts_with(' '))
        {
            return token;
        }
    }
    const FIXED: &[&str] = &[
        "HUGEINT",
        "UHUGEINT",
        "UBIGINT",
        "VARINT",
        "TIMETZ",
        "TIME WITH TIME ZONE",
        "NULL",
    ];
    FIXED
        .iter()
        .find(|k| **k == t)
        .copied()
        .unwrap_or("UNSUPPORTED")
}

fn unsupported(col: &SourceColumn) -> LakehouseError {
    let category = unsupported_type_category(&col.duckdb_type);
    LakehouseError::Unsupported(
        if archway_data_destinations::is_safe_identifier(&col.name) {
            format!(
                "column {} has an unsupported DuckDB {category} type with no Iceberg v2 mapping",
                col.name
            )
        } else {
            format!("a column has an unsupported DuckDB {category} type with no Iceberg v2 mapping")
        },
    )
}

/// Map every column of `table`.
pub fn map_table(table: &SourceTable) -> Result<Vec<IcebergColumn>> {
    table.columns.iter().map(map_column).collect()
}

fn field_json(f: &ResolvedField) -> Value {
    let mut v = json!({"id": f.id, "name": f.name, "required": f.required, "type": f.field_type});
    if let Some(doc) = &f.doc {
        v["doc"] = Value::String(doc.clone());
    }
    v
}

struct PriorField {
    id: i64,
    field_type: String,
    required: bool,
    doc: Option<String>,
}

struct PriorSchema {
    json: Value,
    fields: BTreeMap<String, PriorField>,
    identifier_ids: Vec<i64>,
}

fn prior_fields(prior: &LoadedTable) -> Result<PriorSchema> {
    let bad = |reason: &'static str| LakehouseError::InvalidResponse {
        operation: "catalog_load_table",
        reason,
    };
    let schema = prior
        .current_schema()
        .cloned()
        .ok_or_else(|| bad("metadata lacks its current schema"))?;
    let mut out = BTreeMap::new();
    for f in schema["fields"]
        .as_array()
        .ok_or_else(|| bad("schema lacks fields"))?
    {
        let name = f["name"]
            .as_str()
            .ok_or_else(|| bad("schema field lacks name"))?;
        let id = f["id"]
            .as_i64()
            .ok_or_else(|| bad("schema field lacks id"))?;
        let required = f["required"].as_bool().unwrap_or(false);
        // Nested (struct / list / map) fields have object types: they can never match a
        // flat DuckDB column, so record them with a sentinel that refuses any promotion.
        let field_type = f["type"]
            .as_str()
            .map_or_else(|| NESTED.to_string(), normalize_type);
        let doc = f.get("doc").and_then(Value::as_str).map(str::to_string);
        out.insert(
            name.to_string(),
            PriorField {
                id,
                field_type,
                required,
                doc,
            },
        );
    }
    let identifier_ids = match schema.get("identifier-field-ids") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(ids)) => ids
            .iter()
            .map(|v| {
                v.as_i64()
                    .ok_or_else(|| bad("identifier-field-ids must be integers"))
            })
            .collect::<Result<_>>()?,
        Some(_) => return Err(bad("identifier-field-ids must be an array")),
    };
    Ok(PriorSchema {
        json: schema,
        fields: out,
        identifier_ids,
    })
}

/// Resolve `columns` against `prior` (the catalog's current table, when it exists).
pub fn resolve(
    table_name: &str,
    prior: Option<&LoadedTable>,
    columns: &[IcebergColumn],
) -> Result<ResolvedSchema> {
    let (prior_schema, prior_map, identifier_ids, mut last_id) = match prior {
        Some(p) => {
            let ps = prior_fields(p)?;
            (
                Some(ps.json),
                ps.fields,
                ps.identifier_ids,
                p.last_column_id,
            )
        }
        None => (None, BTreeMap::new(), Vec::new(), 0),
    };
    let mut seen = std::collections::BTreeSet::new();
    let mut fields = Vec::with_capacity(columns.len());
    for c in columns {
        if !seen.insert(c.name.clone()) {
            return Err(LakehouseError::Unsupported(format!(
                "table {table_name} has duplicate column {}",
                c.name
            )));
        }
        let field = match prior_map.get(&c.name) {
            Some(p) => {
                if !legal_promotion(&p.field_type, &c.iceberg_type) {
                    return Err(LakehouseError::SchemaIncompatible {
                        table: table_name.to_string(),
                        column: c.name.clone(),
                        from: safe_type_name(&p.field_type),
                        to: safe_type_name(&c.iceberg_type),
                    });
                }
                ResolvedField {
                    id: p.id,
                    name: c.name.clone(),
                    field_type: c.iceberg_type.clone(),
                    // optional → required is illegal; required → optional is allowed.
                    required: p.required && c.required,
                    cast: c.cast,
                    doc: p.doc.clone(),
                }
            }
            None => {
                last_id += 1;
                ResolvedField {
                    id: last_id,
                    name: c.name.clone(),
                    field_type: c.iceberg_type.clone(),
                    required: prior.is_none() && c.required,
                    cast: c.cast,
                    doc: None,
                }
            }
        };
        fields.push(field);
    }
    for id in &identifier_ids {
        match fields.iter().find(|f| f.id == *id) {
            None => {
                return Err(LakehouseError::SchemaIncompatible {
                    table: table_name.to_string(),
                    column: format!("field-id {id}"),
                    from: "identifier".into(),
                    to: "dropped".into(),
                });
            }
            Some(f) if !f.required => {
                return Err(LakehouseError::SchemaIncompatible {
                    table: table_name.to_string(),
                    column: f.name.clone(),
                    from: "required identifier".into(),
                    to: "optional".into(),
                });
            }
            Some(_) => {}
        }
    }
    let fields_json: Vec<Value> = fields.iter().map(field_json).collect();
    if let (Some(p), Some(s)) = (prior, &prior_schema) {
        let same = s["fields"].as_array().is_some_and(|existing| {
            existing.len() == fields.len()
                && existing.iter().zip(&fields).all(|(e, f)| {
                    e["id"].as_i64() == Some(f.id)
                        && e["name"].as_str() == Some(f.name.as_str())
                        && e["type"].as_str().map(normalize_type).as_deref()
                            == Some(f.field_type.as_str())
                        && e["required"].as_bool().unwrap_or(false) == f.required
                })
        });
        if same {
            return Ok(ResolvedSchema {
                schema_id: p.current_schema_id,
                json: s.clone(),
                fields,
                last_column_id: p.last_column_id,
                changed: false,
            });
        }
    }
    let schema_id = prior.map_or(0, |p| p.max_schema_id() + 1);
    let mut json = json!({"type": "struct", "schema-id": schema_id, "fields": fields_json});
    if !identifier_ids.is_empty() {
        json["identifier-field-ids"] = json!(identifier_ids);
    }
    Ok(ResolvedSchema {
        schema_id,
        json,
        fields,
        last_column_id: last_id,
        changed: true,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn col(name: &str, t: &str, nullable: bool) -> IcebergColumn {
        map_column(&SourceColumn {
            name: name.into(),
            duckdb_type: t.into(),
            nullable,
        })
        .unwrap()
    }

    #[test]
    fn unsupported_types_never_echo_declarations() {
        for (decl, token) in [
            ("ENUM('synthetic_marker', 'other')", "ENUM"),
            ("STRUCT(synthetic_marker INTEGER)", "STRUCT"),
            ("STRUCT(synthetic_marker INTEGER)[]", "LIST"),
            ("INTEGER[3]", "ARRAY"),
            ("MAP(VARCHAR, INTEGER)", "MAP"),
            ("UNION(synthetic_marker INTEGER)", "UNION"),
            ("BIT", "BIT"),
            ("INTERVAL", "INTERVAL"),
            ("DECIMAL(99,1)", "DECIMAL"),
            ("HUGEINT", "HUGEINT"),
            ("synthetic_marker", "UNSUPPORTED"),
        ] {
            assert_eq!(unsupported_type_category(decl), token, "{decl}");
            let err = map_column(&SourceColumn {
                name: "id".into(),
                duckdb_type: decl.into(),
                nullable: true,
            })
            .unwrap_err();
            for rendered in [
                format!("{err}"),
                format!("{err:?}"),
                err.clone().into_destination_error("p").to_string(),
                format!("{:?}", err.clone().into_destination_error("p")),
            ] {
                assert!(!rendered.contains("synthetic_marker"), "{rendered}");
                assert!(
                    !rendered.contains("99,1") && !rendered.contains("'"),
                    "{rendered}"
                );
            }
        }
        let err = map_column(&SourceColumn {
            name: "synthetic marker; DROP".into(),
            duckdb_type: "ENUM('a')".into(),
            nullable: true,
        })
        .unwrap_err();
        assert!(!format!("{err:?}").contains("synthetic"));
    }

    #[test]
    fn promotions() {
        assert!(legal_promotion("int", "long"));
        assert!(legal_promotion("float", "double"));
        assert!(legal_promotion("decimal(10,2)", "decimal(12, 2)"));
        assert!(!legal_promotion("decimal(10,2)", "decimal(12, 3)"));
        assert!(!legal_promotion("long", "int"));
        assert!(!legal_promotion("int", "string"));
        assert!(
            map_column(&SourceColumn {
                name: "h".into(),
                duckdb_type: "HUGEINT".into(),
                nullable: true
            })
            .is_err()
        );
    }

    #[test]
    fn fresh_schema() {
        let r = resolve(
            "t",
            None,
            &[col("id", "INTEGER", false), col("v", "DECIMAL(12,2)", true)],
        )
        .unwrap();
        assert!(r.changed);
        assert_eq!(r.schema_id, 0);
        assert_eq!(r.last_column_id, 2);
        assert_eq!(r.fields[0].id, 1);
        assert!(r.fields[0].required);
        assert_eq!(r.fields[1].field_type, "decimal(12, 2)");
    }

    #[test]
    fn safe_type_names_never_echo_catalog_input() {
        assert_eq!(safe_type_name("LONG"), "long");
        assert_eq!(safe_type_name("decimal(9,2)"), "decimal(9, 2)");
        assert_eq!(safe_type_name("nested"), "nested");
        assert_eq!(safe_type_name("secret=hunter2"), "unrecognized");
        assert_eq!(safe_type_name("fixed[16]"), "unrecognized");
    }
}
