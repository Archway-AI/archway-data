use super::*;

type Pairs<'a> = &'a [(&'a str, &'a str)];

fn pairs(items: Pairs<'_>) -> BTreeMap<String, String> {
    items.iter().map(|&(k, v)| (k.into(), v.into())).collect()
}

pub(super) fn blueprint(
    provider: &str,
    base: &str,
    baseline: &str,
    auth: AuthSpec,
    streams: Vec<StreamBlueprint>,
    improvements: Vec<ErdImprovement>,
) -> ErdBlueprint {
    ErdBlueprint {
        provider: provider.into(),
        base_url: base.into(),
        auth,
        probe: None,
        probe_fixture: None,
        streams,
        improvements,
        fivetran_erd_baseline: baseline.into(),
        default_headers: BTreeMap::new(),
        vars: BTreeMap::new(),
    }
}

impl ErdBlueprint {
    pub(super) fn probe(
        mut self,
        path: &str,
        query: Pairs<'_>,
        records_path: &str,
        fixture: Value,
    ) -> Self {
        self.probe = Some(crate::ProbeSpec {
            path: path.into(),
            method: HttpMethod::Get,
            query_params: pairs(query),
            records_path: records_path.into(),
            body: None,
        });
        self.probe_fixture = Some(fixture);
        self
    }

    pub fn var(mut self, name: &str, spec: SourceVarSpec) -> Self {
        self.vars.insert(name.into(), spec);
        self
    }

    pub(super) fn headers(mut self, headers: Pairs<'_>) -> Self {
        self.default_headers = pairs(headers);
        self
    }
}

pub(super) fn improvement(pattern: &str, behavior: &str, fix: &str) -> ErdImprovement {
    ErdImprovement {
        anti_pattern: pattern.into(),
        fivetran_behavior: behavior.into(),
        archway_improvement: fix.into(),
        compat_view_provided: true,
    }
}

pub(super) fn bearer(env: &str) -> AuthSpec {
    AuthSpec::Bearer { env: env.into() }
}

pub(super) fn parent_id(stream: &str, field: &str) -> ParentStreamSpec {
    ParentStreamSpec {
        stream: stream.into(),
        parent_key: "id".into(),
        placeholder: field.into(),
        inject_field: Some(field.into()),
        max_parents: Some(10_000),
    }
}

pub(super) fn cursor(path: &str, param: &str) -> PaginationSpec {
    PaginationSpec::Cursor {
        next_path: path.into(),
        param: param.into(),
        location: CursorLocation::QueryParam,
        omit_incremental_on_next_page: false,
    }
}

pub(super) fn body_cursor(path: &str, param: &str) -> PaginationSpec {
    PaginationSpec::Cursor {
        next_path: path.into(),
        param: param.into(),
        location: CursorLocation::JsonBodyPlaceholder,
        omit_incremental_on_next_page: false,
    }
}

pub struct EntityBlueprint {
    contract: ErdEntityContract,
    columns: BTreeMap<String, String>,
    column_types: BTreeMap<String, ColumnType>,
}

pub fn entity(view: &str, grain: &str, pk: &[&str], columns: Pairs<'_>) -> EntityBlueprint {
    EntityBlueprint {
        contract: ErdEntityContract {
            table_name: String::new(),
            grain: grain.into(),
            primary_key: pk.iter().map(|&s| s.into()).collect(),
            foreign_keys: BTreeMap::new(),
            cursor_field: None,
            pii_columns: vec![],
            child_tables: vec![],
            delete_semantics: "Merge retains rows absent from later responses.".into(),
            compat_view: view.into(),
            column_aliases: BTreeMap::new(),
        },
        columns: pairs(columns),
        column_types: BTreeMap::new(),
    }
}

impl EntityBlueprint {
    pub fn types(mut self, types: &[(&str, ColumnType)]) -> Self {
        self.column_types
            .extend(types.iter().map(|&(name, ty)| (name.into(), ty)));
        self
    }

    pub(super) fn table(mut self, name: &str) -> Self {
        self.contract.table_name = name.into();
        self
    }
    pub(super) fn pii(mut self, fields: &[&str]) -> Self {
        self.contract.pii_columns = fields.iter().map(|&s| s.into()).collect();
        self
    }
    pub(super) fn fk(mut self, key: &str, reference: &str) -> Self {
        self.contract
            .foreign_keys
            .insert(key.into(), reference.into());
        self
    }
    pub(super) fn cursor(mut self, name: &str) -> Self {
        self.contract.cursor_field = Some(name.into());
        self
    }
    pub(super) fn alias(mut self, field: &str, name: &str) -> Self {
        self.contract
            .column_aliases
            .insert(field.into(), name.into());
        self
    }
    pub(super) fn deletes(mut self, semantics: &str) -> Self {
        self.contract.delete_semantics = semantics.into();
        self
    }
}

pub fn stream(
    name: &str,
    path: &str,
    records: &str,
    entity: EntityBlueprint,
    fixture: Value,
) -> StreamBlueprint {
    let entity = entity.table(name);
    StreamBlueprint {
        spec: RestStreamSpec {
            name: name.into(),
            path: path.into(),
            records_path: records.into(),
            primary_key: entity.contract.primary_key.clone(),
            column_map: entity.columns,
            column_types: entity.column_types,
            ..Default::default()
        },
        entities: vec![entity.contract],
        pages: vec![fixture],
    }
}

impl StreamBlueprint {
    pub(super) fn pagination(mut self, pagination: PaginationSpec) -> Self {
        self.spec.pagination = pagination;
        self
    }
    pub(super) fn query(mut self, query: Pairs<'_>) -> Self {
        self.spec.query_params = pairs(query);
        self
    }
    pub(super) fn post(mut self, body: Value) -> Self {
        self.spec.method = HttpMethod::Post;
        self.spec.body = Some(body);
        self
    }
    pub(super) fn parent(mut self, parent: ParentStreamSpec) -> Self {
        self.spec.parent_stream = Some(parent);
        self
    }
    pub(super) fn job(mut self, job: AsyncJobSpec, submitted: Value, completed: Value) -> Self {
        self.spec.async_job = Some(job);
        self.pages.splice(..0, [submitted, completed]);
        self
    }
    pub(super) fn incremental(mut self, spec: IncrementalSpec) -> Self {
        self.spec.incremental = Some(spec);
        self
    }
    pub(super) fn child(mut self, path: &str, fk: &str, mut child: EntityBlueprint) -> Self {
        let parent = &mut self.entities[0];
        parent.child_tables.push(child.contract.table_name.clone());
        child
            .contract
            .foreign_keys
            .entry(fk.into())
            .or_insert_with(|| {
                format!(
                    "{}.{}",
                    parent.table_name,
                    parent.primary_key[self.spec.child_fk_index()]
                )
            });
        self.spec.child_tables.push(ChildTableSpec {
            name: child.contract.table_name.clone(),
            array_path: path.into(),
            parent_fk_column: fk.into(),
            primary_key: child.contract.primary_key.clone(),
            column_map: child.columns,
            ndjson_id_prefix: None,
            ndjson_type_field: None,
            ndjson_type_value: None,
            column_types: child.column_types,
            compat_view: None,
            compat_column_aliases: BTreeMap::new(),
        });
        self.entities.push(child.contract);
        self
    }
}
