//! Complete Shopify connections before publishing financial rows.
use super::{BTreeMap, HashSet, Page, RestStreamSpec, Result, Session, Value};
use crate::{RestError::Response, erd_generator::agreement_sales_query};
use serde_json::json;

impl Session<'_> {
    /// Keep the agreement and all of its sales in one loader batch. A continuation
    /// failure cannot replace the children of a previously committed agreement.
    pub(super) async fn complete_sales(
        &mut self,
        stream: &RestStreamSpec,
        page: &Page,
        headers: &BTreeMap<String, String>,
        agreements: &mut [Value],
    ) -> Result<()> {
        if stream.name != "order_sales_agreements"
            || stream.records_path != "data.order.agreements.nodes"
        {
            return Ok(());
        }
        for agreement in agreements {
            let id = agreement["id"]
                .as_str()
                .ok_or(Response("missing agreement ID"))?
                .to_owned();
            let sales = &mut agreement["sales"];
            let mut seen = HashSet::new();
            loop {
                match sales["pageInfo"]["hasNextPage"].as_bool() {
                    Some(false) => break,
                    Some(true) => {}
                    None => return Err(Response("missing sales pageInfo.hasNextPage")),
                }
                let cursor = sales["pageInfo"]["endCursor"]
                    .as_str()
                    .filter(|c| !c.is_empty())
                    .ok_or(Response("partial child collection"))?;
                if seen.len() + 1 >= stream.max_pages as usize || !seen.insert(cursor.to_owned()) {
                    return Err(Response("incomplete Shopify agreement sales"));
                }
                let body = json!({
                    "query": agreement_sales_query(),
                    "variables": {"agreement_id":id, "cursor":cursor}
                });
                let (_, mut reply) = self
                    .http
                    .request(
                        &mut self.auth,
                        stream.method,
                        page.url.clone(),
                        headers,
                        Some(&body),
                    )
                    .await?;
                if crate::http::has_errors(&reply) || reply["data"]["node"]["id"] != id {
                    return Err(Response("invalid Shopify agreement sales response"));
                }
                let next = reply
                    .pointer_mut("/data/node/sales")
                    .ok_or(Response("missing agreement sales"))?;
                let nodes = next
                    .get_mut("nodes")
                    .and_then(Value::as_array_mut)
                    .filter(|n| !n.is_empty())
                    .ok_or(Response("empty Shopify agreement sales continuation"))?;
                sales
                    .get_mut("nodes")
                    .and_then(Value::as_array_mut)
                    .ok_or(Response("missing agreement sales"))?
                    .append(nodes);
                sales["pageInfo"] = next["pageInfo"].take();
            }
            if !seen.is_empty() {
                let mut ids = HashSet::new();
                for sale in sales["nodes"]
                    .as_array()
                    .ok_or(Response("missing agreement sales"))?
                {
                    if !sale["id"].as_str().is_some_and(|id| ids.insert(id)) {
                        return Err(Response("missing or duplicate sale ID"));
                    }
                }
            }
        }
        Ok(())
    }
}

/// Record the distinct count only on the terminal page. replace_by_parent stages
/// every page together, and the raw marker survives without changing view columns.
pub(super) fn mark_adjustments(
    stream: &RestStreamSpec,
    rows: &mut [Value],
    ids: &mut HashSet<String>,
    finished: bool,
) -> Result<()> {
    if !stream.replace_by_parent
        || stream.name != "order_adjustments"
        || stream.records_path != "data.refund.orderAdjustments.nodes"
    {
        return Ok(());
    }
    for row in rows.iter_mut() {
        if row.get("_archway_complete_adjustments").is_some() {
            return Err(Response("unexpected adjustment metadata"));
        }
        let id = row["id"]
            .as_str()
            .ok_or(Response("missing adjustment ID"))?;
        ids.insert(id.to_owned());
    }
    if finished && !ids.is_empty() {
        let last = rows
            .last_mut()
            .ok_or(Response("empty adjustment continuation"))?;
        last["_archway_complete_adjustments"] = json!(ids.len());
    }
    Ok(())
}
