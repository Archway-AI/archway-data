use super::*;

fn next_link(path: &str) -> PaginationSpec {
    PaginationSpec::NextLink {
        link_path: path.into(),
    }
}

pub(super) fn salesforce() -> ErdBlueprint {
    let object = |name: &str,
                  api: &str,
                  extra: &[(&str, &str)],
                  pii: &[&str],
                  fks: &[(&str, &str)],
                  mut row: Value| {
        let mut fields = vec![
            ("Id", "id"),
            ("Name", "name"),
            ("IsDeleted", "is_deleted"),
            ("CreatedDate", "created_at"),
            ("LastModifiedDate", "updated_at"),
            ("SystemModstamp", "system_modstamp_at"),
        ];
        fields.extend_from_slice(extra);
        let select = fields
            .iter()
            .map(|(source, _)| *source)
            .collect::<Vec<_>>()
            .join(",");
        let query = format!("SELECT {select} FROM {api}");
        let mut contract = entity(
            &api.to_ascii_lowercase(),
            &format!("One Salesforce {api} per Id"),
            &["id"],
            &fields,
        )
        .alias("is_deleted", "_fivetran_deleted")
        .alias("created_at", "created_date")
        .alias("updated_at", "last_modified_date")
        .alias("system_modstamp_at", "system_modstamp")
        .cursor("system_modstamp_at")
        .pii(pii)
        .deletes("Keep queryAll IsDeleted flags. Purges are invisible.");
        for (column, target) in fks {
            contract = contract.fk(column, target);
        }
        row["attributes"] = json!({"type": api});
        row["CreatedDate"] = json!("2025-01-01T00:00:00.000+0000");
        row["LastModifiedDate"] = json!("2025-01-02T00:00:00.000+0000");
        row["SystemModstamp"] = json!("2025-01-03T00:00:00.000+0000");
        row["IsDeleted"] = json!(false);
        stream(
            name,
            "/services/data/v63.0/queryAll",
            "records",
            contract,
            json!({"totalSize":1,"done":true,"records":[row]}),
        )
        .query(&[("q", &query)])
        .pagination(next_link("nextRecordsUrl"))
    };
    blueprint(
        "salesforce",
        "https://tenant.my.salesforce.com.invalid",
        "https://fivetran.com/docs/connectors/applications/salesforce/connector-schema",
        bearer("SALESFORCE_ACCESS_TOKEN"),
        vec![
            object(
                "accounts",
                "Account",
                &[("Industry", "industry"), ("Type", "type")],
                &["name"],
                &[],
                json!({"Id":"001000000000001AAA","Name":"Example","Industry":"Technology","Type":"Prospect"}),
            ),
            object(
                "contacts",
                "Contact",
                &[
                    ("AccountId", "account_id"),
                    ("Email", "email"),
                    ("FirstName", "first_name"),
                    ("LastName", "last_name"),
                ],
                &["name", "email", "first_name", "last_name"],
                &[("account_id", "accounts.id")],
                json!({
                    "Id": "003000000000001AAA",
                    "AccountId": "001000000000001AAA",
                    "Name": "Sample Contact",
                    "FirstName": "Sample",
                    "LastName": "Contact",
                    "Email": "contact@example.com"
                }),
            ),
            object(
                "opportunities",
                "Opportunity",
                &[
                    ("AccountId", "account_id"),
                    ("Amount", "amount"),
                    ("StageName", "stage_name"),
                    ("CloseDate", "close_date"),
                    ("IsWon", "is_won"),
                    ("IsClosed", "is_closed"),
                ],
                &["name"],
                &[("account_id", "accounts.id")],
                json!({
                    "Id": "006000000000001AAA",
                    "AccountId": "001000000000001AAA",
                    "Name": "Example renewal",
                    "Amount": 42,
                    "StageName": "Prospecting",
                    "CloseDate": "2025-04-01",
                    "IsWon": false,
                    "IsClosed": false
                }),
            ),
            object(
                "leads",
                "Lead",
                &[
                    ("Company", "company"),
                    ("Email", "email"),
                    ("Status", "status"),
                    ("IsConverted", "is_converted"),
                    ("ConvertedAccountId", "converted_account_id"),
                    ("ConvertedContactId", "converted_contact_id"),
                    ("ConvertedOpportunityId", "converted_opportunity_id"),
                ],
                &["name", "company", "email"],
                &[
                    ("converted_account_id", "accounts.id"),
                    ("converted_contact_id", "contacts.id"),
                    ("converted_opportunity_id", "opportunities.id"),
                ],
                json!({
                    "Id": "00Q000000000001EAA",
                    "Name": "Sample Contact",
                    "Company": "Example",
                    "Email": "contact@example.com",
                    "Status": "Closed - Converted",
                    "IsConverted": true,
                    "ConvertedAccountId": "001000000000001AAA",
                    "ConvertedContactId": "003000000000001AAA",
                    "ConvertedOpportunityId": "006000000000001AAA"
                }),
            ),
        ],
        vec![
            improvement(
                "Wide account projections",
                "ACCOUNT splits compound addresses into many billing and shipping columns.",
                "Use a bounded SOQL projection for account identity and segmentation. Omit street and location fields at the source.",
            ),
            improvement(
                "Ambiguous change clocks",
                "The ERD includes both last_modified_date and system_modstamp without distinguishing their role in replay.",
                "Keep both clocks in UTC and identify SystemModstamp as the replication watermark for each object.",
            ),
        ],
    )
}

pub(super) fn zendesk() -> ErdBlueprint {
    let list = |name: &str, contract, rows: Value| {
        stream(
            name,
            &format!("/api/v2/{name}.json"),
            name,
            contract,
            json!({(name):rows,"links":{"next":null},"meta":{"has_more":false}}),
        )
        .query(&[("page[size]", "100")])
        .pagination(next_link("links.next"))
    };
    blueprint(
        "zendesk",
        "https://tenant.zendesk.com.invalid",
        "https://fivetran.com/docs/connectors/applications/zendesk/connector-schema",
        bearer("ZENDESK_ACCESS_TOKEN"),
        vec![
            list(
                "tickets",
                entity(
                    "ticket",
                    "One support ticket",
                    &["id"],
                    &[
                        ("id", "id"),
                        ("subject", "subject"),
                        ("status", "status"),
                        ("priority", "priority"),
                        ("assignee_id", "assignee_id"),
                        ("requester_id", "requester_id"),
                        ("organization_id", "organization_id"),
                        ("created_at", "created_at"),
                        ("updated_at", "updated_at"),
                    ],
                )
                .fk("requester_id", "users.id")
                .fk("assignee_id", "users.id")
                .fk("organization_id", "organizations.id")
                .cursor("updated_at")
                .pii(&["subject", "requester_id", "assignee_id"])
                .deletes("Keep the last ticket status. Missing tickets do not imply deletion."),
                json!([
                    {
                        "id": 12,
                        "subject": "Example",
                        "status": "open",
                        "priority": "normal",
                        "requester_id": 7,
                        "assignee_id": 8,
                        "organization_id": 3,
                        "tags": [
                            "billing",
                            "review"
                        ],
                        "custom_fields": [
                            {
                                "id": 41,
                                "value": "trial"
                            }
                        ],
                        "created_at": "2025-01-01T00:00:00Z",
                        "updated_at": "2025-01-03T00:00:00Z"
                    }
                ]),
            )
            .child(
                "tags",
                "ticket_id",
                entity(
                    "ticket_tag",
                    "One observed tag per ticket",
                    &["ticket_id", "tag"],
                    &[("value", "tag")],
                )
                .table("ticket_tags")
                .pii(&["tag"])
                .deletes("Replace tags on returned tickets. Drop missing pairs."),
            ),
            list(
                "users",
                entity(
                    "user",
                    "One support user",
                    &["id"],
                    &[
                        ("id", "id"),
                        ("name", "name"),
                        ("email", "email"),
                        ("role", "role"),
                        ("organization_id", "organization_id"),
                        ("active", "active"),
                        ("created_at", "created_at"),
                        ("updated_at", "updated_at"),
                    ],
                )
                .fk("organization_id", "organizations.id")
                .cursor("updated_at")
                .pii(&["name", "email"])
                .deletes("Record active when returned. Keep users absent from the list."),
                json!([
                    {
                        "id": 7,
                        "name": "Example Requester",
                        "email": "requester@example.com",
                        "role": "end-user",
                        "organization_id": 3,
                        "active": true,
                        "created_at": "2025-01-01T00:00:00Z",
                        "updated_at": "2025-01-02T00:00:00Z"
                    },
                    {
                        "id": 8,
                        "name": "Example Agent",
                        "email": "agent@example.com",
                        "role": "agent",
                        "organization_id": 3,
                        "active": true,
                        "created_at": "2025-01-01T00:00:00Z",
                        "updated_at": "2025-01-02T00:00:00Z"
                    }
                ]),
            ),
            list(
                "organizations",
                entity(
                    "organization",
                    "One support organization",
                    &["id"],
                    &[
                        ("id", "id"),
                        ("name", "name"),
                        ("created_at", "created_at"),
                        ("updated_at", "updated_at"),
                    ],
                )
                .cursor("updated_at")
                .pii(&["name"])
                .deletes("Retain absent organizations."),
                json!([
                    {
                        "id": 3,
                        "name": "Example",
                        "created_at": "2025-01-01T00:00:00Z",
                        "updated_at": "2025-01-03T00:00:00Z"
                    }
                ]),
            ),
        ],
        vec![
            improvement(
                "Synthetic ticket history",
                "Fivetran creates a TICKET_FIELD_HISTORY entry when it detects a deletion without a source audit event.",
                "Keep observed ticket status and state the missing-delete limitation. Never invent an audit event or time.",
            ),
            improvement(
                "Personal data in broad projections",
                "The USER schema exposes phone, notes and other profile details as ordinary columns.",
                "Limit promoted identity fields to name and email. Mark them in the audit and restrict access to raw JSON separately.",
            ),
        ],
    )
}

pub(super) fn intercom() -> ErdBlueprint {
    let by_cursor = cursor("pages.next.starting_after", "starting_after");
    let source = blueprint(
        "intercom",
        "https://api.intercom.io",
        "https://fivetran.com/docs/connectors/applications/intercom/connector-schema",
        bearer("INTERCOM_ACCESS_TOKEN"),
        vec![
            stream(
                "contacts",
                "/contacts",
                "data",
                entity(
                    "contact_history",
                    "Latest observed Intercom contact per id",
                    &["id"],
                    &[
                        ("id", "id"),
                        ("external_id", "external_id"),
                        ("name", "name"),
                        ("role", "role"),
                        ("email", "email"),
                        ("created_at", "created_at"),
                        ("updated_at", "updated_at"),
                    ],
                )
                .pii(&["name", "email", "external_id"])
                .cursor("updated_at")
                .deletes("The list omits hard deletes. Retain absent contacts."),
                json!({
                    "type": "list",
                    "data": [
                        {
                            "type": "contact",
                            "id": "c1",
                            "external_id": "external-1",
                            "name": "Example",
                            "role": "user",
                            "email": "user@example.com",
                            "created_at": 1735689600,
                            "updated_at": 1735776000,
                            "custom_attributes": {
                                "trial": true
                            }
                        }
                    ],
                    "pages": {
                        "page": 1,
                        "total_pages": 1
                    }
                }),
            )
            .query(&[("per_page", "100")])
            .pagination(by_cursor.clone()),
            stream(
                "conversation_index",
                "/conversations",
                "conversations",
                entity(
                    "conversation_index",
                    "One visible conversation id for detail retrieval",
                    &["id"],
                    &[("id", "id"), ("updated_at", "updated_at")],
                )
                .cursor("updated_at")
                .deletes("Only visible ids trigger requests. Retain absent ids."),
                json!({
                    "type": "conversation.list",
                    "total_count": 1,
                    "conversations": [
                        {
                            "id": "101",
                            "type": "conversation",
                            "updated_at": 1735776000
                        }
                    ],
                    "pages": {
                        "page": 1,
                        "total_pages": 1
                    }
                }),
            )
            .query(&[("per_page", "100")])
            .pagination(by_cursor),
            stream(
                "conversations",
                "/conversations/{conversation_id}",
                "",
                entity(
                    "conversation_history",
                    "Latest retrieved conversation per id",
                    &["id"],
                    &[
                        ("id", "id"),
                        ("title", "title"),
                        ("open", "open"),
                        ("state", "state"),
                        ("priority", "priority"),
                        ("created_at", "created_at"),
                        ("updated_at", "updated_at"),
                    ],
                )
                .fk("id", "conversation_index.id")
                .pii(&["title"])
                .cursor("updated_at")
                .deletes("Keep closed conversations. No delete webhooks."),
                json!({
                    "type": "conversation",
                    "id": "101",
                    "title": "Example subject",
                    "open": true,
                    "state": "open",
                    "priority": "not_priority",
                    "created_at": 1735689600,
                    "updated_at": 1735776000,
                    "conversation_parts": {
                        "type": "conversation_part.list",
                        "total_count": 1,
                        "conversation_parts": [
                            {
                                "type": "conversation_part",
                                "part_type": "comment",
                                "id": "201",
                                "body": "Example reply",
                                "redacted": false,
                                "author": {
                                    "type": "contact",
                                    "id": "c1"
                                },
                                "created_at": 1735776000,
                                "updated_at": 1735776000
                            }
                        ]
                    }
                }),
            )
            .parent(ParentStreamSpec {
                stream: "conversation_index".into(),
                parent_key: "id".into(),
                placeholder: "conversation_id".into(),
                inject_field: None,
                max_parents: Some(10_000),
            })
            .child(
                "conversation_parts.conversation_parts",
                "conversation_id",
                entity(
                    "conversation_part_history",
                    "One part in a conversation's latest 500 returned parts",
                    &["id"],
                    &[
                        ("id", "id"),
                        ("part_type", "part_type"),
                        ("body", "body"),
                        ("redacted", "redacted"),
                        ("author.id", "author_id"),
                        ("author.type", "author_type"),
                        ("created_at", "created_at"),
                        ("updated_at", "updated_at"),
                    ],
                )
                .table("conversation_parts")
                .alias("_archway_cursor", "conversation_updated_at")
                .pii(&["body", "author_id"])
                .deletes("Replace returned parts only for a complete collection. Refuse truncated responses."),
            ),
            stream(
                "companies",
                "/companies",
                "data",
                entity(
                    "company_history",
                    "Latest company with associated users per Intercom id",
                    &["id"],
                    &[
                        ("id", "id"),
                        ("company_id", "company_id"),
                        ("name", "name"),
                        ("industry", "industry"),
                        ("created_at", "created_at"),
                        ("updated_at", "updated_at"),
                    ],
                )
                .pii(&["name"])
                .cursor("updated_at")
                .deletes("Keep absent companies. Userless ones may be hidden."),
                json!({
                    "type": "list",
                    "data": [
                        {
                            "type": "company",
                            "id": "ic1",
                            "company_id": "co1",
                            "name": "Example",
                            "industry": "Research",
                            "created_at": 1735689600,
                            "updated_at": 1735776000
                        }
                    ],
                    "pages": {
                        "page": 1,
                        "total_pages": 1,
                        "next": null
                    }
                }),
            )
            .query(&[("per_page", "50")])
            .pagination(next_link("pages.next")),
        ],
        vec![
            improvement(
                "Unbounded conversation fields",
                "CONVERSATION_HISTORY includes source and statistics column families and supports custom attributes.",
                "Promote only conversation identity, status, title and timestamps. Keep the full detail response as JSON.",
            ),
            improvement(
                "Version-dependent joins",
                "CONVERSATION_PART_HISTORY links parts to a conversation id and update timestamp.",
                "Use one current conversation row per id and refresh its returned parts together. Resolve the parent by conversation_id alone.",
            ),
        ],
    );
    source.headers(&[("Intercom-Version", "2.19")])
}

pub(super) fn jira() -> ErdBlueprint {
    let offset = PaginationSpec::Offset {
        offset_param: "startAt".into(),
        limit_param: "maxResults".into(),
        page_size: 50,
        start_offset: 0,
    };
    blueprint(
        "jira",
        "https://tenant.atlassian.net.invalid",
        "https://fivetran.com/docs/connectors/applications/jira/connector-schema",
        AuthSpec::Basic {
            username_env: "JIRA_EMAIL".into(),
            password_env: "JIRA_API_TOKEN".into(),
        },
        vec![
            stream(
                "projects",
                "/rest/api/3/project/search",
                "values",
                entity(
                    "project",
                    "One project per numeric Jira id",
                    &["id"],
                    &[
                        ("id", "id"),
                        ("key", "key"),
                        ("name", "name"),
                        ("projectTypeKey", "project_type_key"),
                        ("lead.accountId", "lead_id"),
                    ],
                )
                .fk("lead_id", "users.id")
                .pii(&["name", "lead_id"])
                .deletes("Missing and inaccessible projects retain their last visible state."),
                json!({
                    "isLast": true,
                    "total": 1,
                    "values": [
                        {
                            "id": "10000",
                            "key": "EX",
                            "name": "Example",
                            "projectTypeKey": "software",
                            "lead": {
                                "accountId": "a1"
                            }
                        }
                    ]
                }),
            )
            .query(&[("expand", "lead")])
            .pagination(offset.clone()),
            stream(
                "issues",
                "/rest/api/3/search/jql",
                "issues",
                entity(
                    "issue",
                    "One issue per immutable Jira id",
                    &["id"],
                    &[
                        ("id", "id"),
                        ("key", "key"),
                        ("fields.summary", "summary"),
                        ("fields.project.id", "project_id"),
                        ("fields.assignee.accountId", "assignee_id"),
                        ("fields.status.id", "status_id"),
                        ("fields.status.name", "status_name"),
                        ("fields.created", "created_at"),
                        ("fields.updated", "updated_at"),
                    ],
                )
                .fk("project_id", "projects.id")
                .fk("assignee_id", "users.id")
                .alias("status_id", "status")
                .alias("created_at", "created")
                .alias("updated_at", "updated")
                .pii(&["assignee_id", "summary"])
                .cursor("updated_at")
                .deletes(
                    "Search returns visible issues. Preserve rows missing from later searches.",
                ),
                json!({
                    "isLast": true,
                    "issues": [
                        {
                            "id": "10001",
                            "key": "EX-1",
                            "fields": {
                                "project": {
                                    "id": "10000"
                                },
                                "assignee": {
                                    "accountId": "a1"
                                },
                                "summary": "Example issue",
                                "status": {
                                    "id": "3",
                                    "name": "In Progress"
                                },
                                "created": "2025-01-01T00:00:00.000+0000",
                                "updated": "2025-01-02T00:00:00.000+0000",
                                "customfield_10101": {
                                    "value": "test"
                                }
                            },
                            "changelog": {
                                "startAt": 0,
                                "maxResults": 100,
                                "total": 1,
                                "histories": [
                                    {
                                        "id": "10002",
                                        "author": {
                                            "accountId": "a1"
                                        },
                                        "created": "2025-01-02T00:00:00.000+0000",
                                        "items": [
                                            {
                                                "field": "status",
                                                "from": "1",
                                                "to": "3"
                                            }
                                        ]
                                    }
                                ]
                            }
                        }
                    ]
                }),
            )
            .query(&[
                (
                    "jql",
                    "created >= \"1970-01-01\" ORDER BY updated ASC, id ASC",
                ),
                ("fields", "*all"),
                ("maxResults", "25"),
                ("expand", "changelog"),
            ])
            .pagination(cursor("nextPageToken", "nextPageToken"))
            .child(
                "changelog.histories",
                "issue_id",
                entity(
                    "issue_changelog",
                    "One returned change event per issue and history id",
                    &["issue_id", "id"],
                    &[
                        ("id", "id"),
                        ("created", "created_at"),
                        ("author.accountId", "author_id"),
                    ],
                )
                .table("issue_changelogs")
                .alias("created_at", "time")
                .fk("author_id", "users.id")
                .pii(&["author_id"])
                .deletes("Replace histories on complete expansions. Reject a partial changelog."),
            ),
            stream(
                "users",
                "/rest/api/3/users/search",
                "",
                entity(
                    "user",
                    "One Jira identity per accountId",
                    &["id"],
                    &[
                        ("accountId", "id"),
                        ("displayName", "name"),
                        ("emailAddress", "email"),
                        ("active", "is_active"),
                        ("timeZone", "time_zone"),
                    ],
                )
                .pii(&["id", "name", "email", "time_zone"])
                .deletes("Keep absent users. Track active for deactivation."),
                json!([
                    {
                        "accountId": "a1",
                        "displayName": "Example",
                        "emailAddress": "member@example.com",
                        "active": true,
                        "timeZone": "UTC"
                    }
                ]),
            )
            .pagination(offset),
        ],
        vec![
            improvement(
                "Field history loses event grouping",
                "ISSUE_FIELD_HISTORY uses issue, field and time as its key.",
                "Keep the stable history id and original items array together. Expand the changelog in JQL search to avoid polling each issue.",
            ),
            improvement(
                "Variable issue width",
                "ISSUE exposes a system_fields_* family and references status by id.",
                "Project a bounded set of core fields plus status name. Keep all returned custom fields and nested objects in raw JSON.",
            ),
        ],
    )
}

pub(super) fn asana() -> ErdBlueprint {
    let list = |name: &str, path: &str, fields: &str, contract, record| {
        stream(
            name,
            path,
            "data",
            contract,
            json!({"data":[record],"next_page":null}),
        )
        .query(&[("limit", "100"), ("opt_fields", fields)])
        .pagination(cursor("next_page.offset", "offset"))
    };
    blueprint(
        "asana",
        "https://app.asana.com/api/1.0",
        "https://fivetran.com/docs/connectors/applications/asana/connector-schema",
        bearer("ASANA_ACCESS_TOKEN"),
        vec![
            list(
                "projects",
                "/projects",
                "name,owner.gid,archived,created_at,modified_at",
                entity(
                    "project",
                    "One project per gid",
                    &["id"],
                    &[
                        ("gid", "id"),
                        ("name", "name"),
                        ("owner.gid", "owner_id"),
                        ("archived", "archived"),
                        ("created_at", "created_at"),
                        ("modified_at", "modified_at"),
                    ],
                )
                .fk("owner_id", "users.id")
                .pii(&["name", "owner_id"])
                .cursor("modified_at")
                .deletes("Track archived. Keep absent projects."),
                json!({
                    "gid": "1001",
                    "name": "Example project",
                    "owner": {
                        "gid": "3001"
                    },
                    "archived": false,
                    "created_at": "2025-01-01T00:00:00Z",
                    "modified_at": "2025-01-03T00:00:00Z"
                }),
            ),
            list(
                "tasks",
                "/projects/{project_gid}/tasks",
                "name,assignee.gid,completed,created_at,modified_at,due_on,custom_fields",
                entity(
                    "task",
                    "One task membership per project gid and task gid",
                    &["project_id", "id"],
                    &[
                        ("gid", "id"),
                        ("name", "name"),
                        ("assignee.gid", "assignee_id"),
                        ("completed", "completed"),
                        ("due_on", "due_on"),
                        ("created_at", "created_at"),
                        ("modified_at", "modified_at"),
                    ],
                )
                .fk("project_id", "projects.id")
                .fk("assignee_id", "users.id")
                .pii(&["name", "assignee_id"])
                .cursor("modified_at")
                .deletes("Retain absent tasks. Reconcile removals separately."),
                json!({
                    "gid": "2001",
                    "name": "Example task",
                    "assignee": {
                        "gid": "3001"
                    },
                    "completed": false,
                    "due_on": "2025-01-09",
                    "created_at": "2025-01-01T00:00:00Z",
                    "modified_at": "2025-01-02T00:00:00Z",
                    "custom_fields": [
                        {
                            "gid": "4001",
                            "name": "Category",
                            "display_value": "Example"
                        }
                    ]
                }),
            )
            .parent(ParentStreamSpec {
                stream: "projects".into(),
                parent_key: "gid".into(),
                placeholder: "project_gid".into(),
                inject_field: Some("project_id".into()),
                max_parents: Some(10_000),
            }),
            list(
                "users",
                "/users",
                "name,email",
                entity(
                    "user",
                    "One visible user per gid",
                    &["id"],
                    &[("gid", "id"), ("name", "name"), ("email", "email")],
                )
                .pii(&["name", "email"])
                .deletes("Keep absent users despite visibility changes."),
                json!({"gid":"3001","name":"Example member","email":"member@example.com"}),
            ),
        ],
        vec![
            improvement(
                "Custom field column growth",
                "TASK exposes custom_* columns specific to each workspace.",
                "Keep custom_fields as a JSON array in the raw task and project a stable scalar set.",
            ),
            improvement(
                "Deletion inferred from missing users",
                "Fivetran treats users absent from its collection sources after a sync as deleted.",
                "Merge the visible directory by gid and keep unseen identities to preserve project owner and task assignee references.",
            ),
        ],
    )
}

pub(super) fn notion() -> ErdBlueprint {
    let search = |name: &str, object: &str, contract, mut row: Value| {
        row["object"] = json!(object);
        row["created_by"] = json!({"object":"user","id":"user-1"});
        row["last_edited_by"] = json!({"object":"user","id":"user-1"});
        row["created_time"] = json!("2025-01-01T00:00:00.000Z");
        row["last_edited_time"] = json!("2025-01-03T00:00:00.000Z");
        row["in_trash"] = json!(false);
        stream(
            name,
            "/v1/search",
            "results",
            contract,
            json!({"object":"list","results":[row],"has_more":false,"next_cursor":null}),
        )
        .post(json!({
            "filter": {"property": "object", "value": object},
            "page_size": 100,
            "start_cursor": "{{start_cursor}}"
        }))
        .pagination(body_cursor("next_cursor", "start_cursor"))
    };
    let authored = |e: EntityBlueprint| {
        e.alias("created_at", "created_time")
            .alias("updated_at", "last_edited_time")
            .fk("created_by", "users.id")
            .fk("last_edited_by", "users.id")
            .pii(&["created_by", "last_edited_by", "url"])
            .cursor("updated_at")
            .deletes("Track in_trash if available. Retain absent records.")
    };
    let source = blueprint(
        "notion",
        "https://api.notion.com",
        "https://fivetran.com/docs/connectors/applications/notion/connector-schema",
        bearer("NOTION_ACCESS_TOKEN"),
        vec![
            search(
                "databases",
                "data_source",
                authored(
                    entity(
                        "database",
                        "One visible data source within its containing database",
                        &["database_id", "data_source_id"],
                        &[
                            ("parent.database_id", "database_id"),
                            ("id", "data_source_id"),
                            ("created_by.id", "created_by"),
                            ("last_edited_by.id", "last_edited_by"),
                            ("created_time", "created_at"),
                            ("last_edited_time", "updated_at"),
                            ("in_trash", "in_trash"),
                            ("url", "url"),
                        ],
                    )
                    .alias("database_id", "id"),
                ),
                json!({
                    "id": "source-1",
                    "parent": {
                        "type": "database_id",
                        "database_id": "database-1"
                    },
                    "url": "https://example.com/source-1",
                    "title": [
                        {
                            "plain_text": "Example"
                        }
                    ],
                    "properties": {
                        "Name": {
                            "id": "title",
                            "type": "title",
                            "title": {}
                        }
                    }
                }),
            ),
            search(
                "pages",
                "page",
                authored(
                    entity(
                        "page",
                        "One visible page per id",
                        &["id"],
                        &[
                            ("id", "id"),
                            ("parent.type", "parent_type"),
                            ("parent.database_id", "parent_database_id"),
                            ("parent.data_source_id", "parent_data_source_id"),
                            ("parent.page_id", "parent_page_id"),
                            ("created_by.id", "created_by"),
                            ("last_edited_by.id", "last_edited_by"),
                            ("created_time", "created_at"),
                            ("last_edited_time", "updated_at"),
                            ("in_trash", "in_trash"),
                            ("url", "url"),
                        ],
                    )
                    .fk("parent_database_id", "databases.database_id")
                    .fk("parent_data_source_id", "databases.data_source_id")
                    .fk("parent_page_id", "pages.id"),
                ),
                json!({
                    "id": "page-1",
                    "url": "https://example.com/page-1",
                    "parent": {
                        "type": "data_source_id",
                        "database_id": "database-1",
                        "data_source_id": "source-1"
                    },
                    "properties": {
                        "Name": {
                            "id": "title",
                            "type": "title",
                            "title": [
                                {
                                    "plain_text": "Example page"
                                }
                            ]
                        }
                    }
                }),
            ),
            stream(
                "users",
                "/v1/users",
                "results",
                entity(
                    "users",
                    "One workspace user or bot per id",
                    &["id"],
                    &[
                        ("id", "id"),
                        ("type", "type"),
                        ("name", "name"),
                        ("person.email", "email"),
                    ],
                )
                .pii(&["name", "email"])
                .deletes("Keep absent users. The list omits tombstones."),
                json!({
                    "object": "list",
                    "results": [
                        {
                            "object": "user",
                            "type": "person",
                            "id": "user-1",
                            "name": "Example",
                            "person": {
                                "email": "user@example.com"
                            }
                        }
                    ],
                    "next_cursor": null,
                    "has_more": false
                }),
            )
            .query(&[("page_size", "100")])
            .pagination(cursor("next_cursor", "start_cursor")),
        ],
        vec![
            improvement(
                "Property-driven schema growth",
                "PAGE exposes custom_* fields for workspace properties.",
                "Promote only page identity, authorship, relationships, trash state, URL and clocks. Preserve the returned properties object in raw JSON.",
            ),
            improvement(
                "Ambiguous database joins",
                "DATABASE has a composite database and data source key while PAGE lists only parent_database_id for that relationship.",
                "Expose parent_data_source_id alongside the database id so a page can join a single source in a multi-source database.",
            ),
        ],
    );
    source.headers(&[("Notion-Version", "2026-03-11")])
}
