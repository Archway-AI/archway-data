use super::{Attempt, Totals};
use crate::fixtures::{err, manifest_document};
use crate::shopify_e2e::request;
use serde_json::{Value, json};
use std::io::{ErrorKind, Write};
use std::net::TcpListener;
use std::path::Path;
use std::sync::{Arc, RwLock, mpsc};
use std::time::Duration;

const ORDERS: &str = "query Orders($first:Int!, $after:String, $filter:String) {
 orders(first:$first, after:$after, query:$filter) {
  pageInfo { hasNextPage endCursor }
  nodes { id updatedAt customerId currency totalPrice subtotalPrice totalTax
          lineItems(first:2) { nodes { id price quantity } } refunds { id currency amount } }
 }
}";
const CUSTOMERS: &str = "query Customers($first:Int!, $after:String, $filter:String) {
 customers(first:$first, after:$after, query:$filter) {
  pageInfo { hasNextPage endCursor } nodes { id updatedAt segment }
 }
}";

fn stream(name: &str, query: &str, page: usize, columns: Value, types: Value) -> Value {
    json!({
        "name":name, "method":"post", "path":"/graphql.json",
        "body":{"query":query,"variables":{"first":page,"after":"{{after}}","filter":"{{filter}}"}},
        "records_path":format!("data.{name}.nodes"), "write_disposition":"merge","primary_key":["id"],
        "incremental":{"cursor_field":"updatedAt","cursor_format":"epoch_seconds",
            "cursor_param":"filter","cursor_location":"json_body_placeholder","cursor_template":"updated_at:>{{cursor}}"},
        "pagination":{"type":"cursor","location":"json_body_placeholder","param":"after",
            "next_path":format!("data.{name}.pageInfo.endCursor")},
        "projection":{}, "column_map":columns, "column_types":types
    })
}

pub(super) fn project(root: &Path, listener: &TcpListener, page: usize) -> Result<(), String> {
    let customers = stream(
        "customers",
        CUSTOMERS,
        page,
        json!({"id":"id","updatedAt":"updated_at","segment":"segment"}),
        json!({"id":"bigint","updated_at":"bigint","segment":"varchar"}),
    );
    let mut orders = stream(
        "orders",
        ORDERS,
        page,
        json!({"id":"id","updatedAt":"updated_at","customerId":"customer_id","currency":"currency",
            "totalPrice":"total_price","subtotalPrice":"subtotal_price","totalTax":"total_tax"}),
        json!({"id":"bigint","updated_at":"bigint","customer_id":"bigint","currency":"varchar",
            "total_price":"decimal","subtotal_price":"decimal","total_tax":"decimal"}),
    );
    orders["child_tables"] = json!([
        {"name":"order_line_items","array_path":"lineItems.nodes","parent_fk_column":"order_id",
            "primary_key":["id"],"column_map":{"id":"id","quantity":"quantity","price":"price"},
            "column_types":{"order_id":"bigint","id":"bigint","quantity":"bigint","price":"decimal"}},
        {"name":"refunds","array_path":"refunds","parent_fk_column":"order_id",
            "primary_key":["id"],"column_map":{"id":"id","currency":"currency","amount":"amount"},
            "column_types":{"order_id":"bigint","id":"bigint","currency":"varchar","amount":"decimal"}}
    ]);
    let url = format!("http://{}", listener.local_addr().map_err(err)?);
    let source = json!({"schema":"archway.rest-source/2","name":"shopify","base_url":url,"streams":[customers,orders]});
    let mut manifest = manifest_document(root, &[], "bootstrap_sql")?;
    manifest["store_views"]["enabled"] = json!(false);
    manifest["connectors"] = json!([{
        "name":"shopify","kind":"rest_source","provider":"shopify","spec_path":"source.json",
        "dataset_name":"src_shopify","database_filename":"shopify.duckdb","schedule":{"interval_seconds":600}
    }]);
    std::fs::write(root.join("source.json"), source.to_string()).map_err(err)?;
    std::fs::write(root.join("manifest.json"), manifest.to_string()).map_err(err)
}

fn amount(cents: i64) -> String {
    format!("{}.{:02}", cents / 100, cents % 100)
}

struct Order {
    id: usize,
    updated: u64,
    customer: usize,
    currency: &'static str,
    subtotal: i64,
    tax: i64,
    refund: i64,
}

impl Order {
    fn edit(&mut self, updated: u64) {
        self.updated = updated;
        self.subtotal += 135;
        self.tax += 11;
    }

    fn node(&self) -> Value {
        let refunds = if self.refund > 0 {
            vec![json!({"id":self.id,"currency":self.currency,"amount":amount(self.refund)})]
        } else {
            vec![]
        };
        json!({"id":self.id,"updatedAt":self.updated,"currency":self.currency,"customerId":self.customer,
            "totalPrice":amount(self.subtotal+self.tax),"subtotalPrice":amount(self.subtotal),"totalTax":amount(self.tax),
            "lineItems":{"nodes":[
                {"id":self.id*2-1,"quantity":1,"price":amount(self.subtotal-400)},
                {"id":self.id*2,"quantity":2,"price":"2.00"}
            ]},"refunds":refunds})
    }
}

#[derive(Default)]
pub(super) struct MockStore {
    orders: Vec<Order>,
    customers: Vec<u64>,
    pub(super) mutations: usize,
}

pub(super) fn timestamp(cycle: usize) -> u64 {
    1_700_000_000 + cycle as u64 * 2
}

impl MockStore {
    pub(super) fn advance(&mut self, cycle: usize, n: usize) {
        let now = timestamp(cycle);
        let start = self.orders.len();
        if cycle > 1 {
            let edit_index = start - 1;
            let refund_index = start - n + 1;
            self.orders[edit_index].edit(now);
            let late = &mut self.orders[refund_index];
            late.refund = 301;
            late.updated = now;
            self.customers[0] = now;
            // Count the customer and each distinct changed order once.
            self.mutations += 2 + usize::from(edit_index != refund_index);
        }
        let first_customer = self.customers.len() + 1;
        self.customers
            .extend(std::iter::repeat_n(now, n.div_ceil(5)));
        for i in 0..n {
            let id = start + i + 1;
            self.orders.push(Order {
                id,
                updated: now,
                customer: first_customer + i / 5,
                currency: if id.is_multiple_of(2) { "CAD" } else { "USD" },
                subtotal: 1000 + (id % 9000) as i64,
                tax: 93,
                refund: if (i * 7) % 20 < 3 { 203 } else { 0 },
            });
        }
        if cycle > 1 {
            self.mutations += n + n.div_ceil(5);
        }
    }

    pub(super) fn counts(&self) -> [(&'static str, usize); 4] {
        [
            ("orders", self.orders.len()),
            ("order_line_items", self.orders.len() * 2),
            (
                "refunds",
                self.orders.iter().filter(|o| o.refund > 0).count(),
            ),
            ("customers", self.customers.len()),
        ]
    }

    pub(super) fn totals(&self) -> Totals {
        let mut totals = Totals::new();
        for order in &self.orders {
            let pair = totals.entry(order.currency.to_owned()).or_default();
            pair.0 += order.subtotal + order.tax;
            pair.1 += order.refund;
        }
        totals
    }

    fn nodes(&self, orders: bool, since: u64) -> Vec<Value> {
        if orders {
            self.orders
                .iter()
                .filter(|o| o.updated > since)
                .map(Order::node)
                .collect()
        } else {
            self.customers
                .iter()
                .enumerate()
                .filter(|(_, t)| **t > since)
                .map(|(i, t)| json!({"id":i+1,"updatedAt":t,"segment":format!("group-{t}")}))
                .collect()
        }
    }
}

#[derive(Default)]
pub(super) struct Traffic {
    pub(super) requests: usize,
    pub(super) throttles: usize,
    pub(super) failures: usize,
    pub(super) rows: usize,
}

pub(super) struct Server {
    pub(super) listener: TcpListener,
    pub(super) store: Arc<RwLock<MockStore>>,
    pub(super) page: usize,
}

impl Server {
    pub(super) fn serve(
        &self,
        attempt: Attempt,
        since: u64,
        blocked: mpsc::Sender<()>,
        stop: mpsc::Receiver<()>,
    ) -> Result<Traffic, String> {
        let mut traffic = Traffic::default();
        let mut orders = false;
        let mut offset = 0;
        let mut nodes = self.store.read().map_err(err)?.nodes(false, since);
        let filter = (since > 0).then(|| format!("updated_at:>{since}"));
        loop {
            let (mut socket, _) = match self.listener.accept() {
                Ok(pair) => pair,
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    if matches!(
                        stop.recv_timeout(Duration::from_millis(1)),
                        Err(mpsc::RecvTimeoutError::Timeout)
                    ) {
                        continue;
                    }
                    if traffic.failures > 0 {
                        return Ok(traffic);
                    }
                    return Err("sync ended before all pages were requested".into());
                }
                Err(e) => return Err(err(e)),
            };
            socket.set_nonblocking(false).map_err(err)?;
            socket
                .set_read_timeout(Some(Duration::from_secs(10)))
                .map_err(err)?;
            socket
                .set_write_timeout(Some(Duration::from_secs(10)))
                .map_err(err)?;
            socket.set_nodelay(true).map_err(err)?;
            while socket.peek(&mut [0]).map_err(err)? != 0 {
                let body = request(&socket)?;
                traffic.requests += 1;
                let query = if orders { ORDERS } else { CUSTOMERS };
                let after = (offset > 0).then(|| offset.to_string());
                if body
                    != json!({"query":query,"variables":{"first":self.page,"after":after,"filter":filter}})
                {
                    return Err(format!(
                        "unexpected GraphQL request at offset {offset}, expected watermark {since}"
                    ));
                }
                if orders && offset == self.page {
                    match attempt {
                        Attempt::Kill => {
                            blocked.send(()).map_err(err)?;
                            stop.recv_timeout(Duration::from_secs(30)).map_err(err)?;
                            return Ok(traffic);
                        }
                        Attempt::Fail => {
                            traffic.failures += 1;
                            reply(&mut socket, "500 Internal Server Error", b"")?;
                            continue;
                        }
                        Attempt::Initial if traffic.throttles == 0 => {
                            traffic.throttles += 1;
                            reply(&mut socket, "429 Too Many Requests\r\nRetry-After: 0", b"")?;
                            continue;
                        }
                        Attempt::Initial => {
                            let mut store = self.store.write().map_err(err)?;
                            store.orders[0].edit(timestamp(1) + 1);
                            store.mutations += 1;
                        }
                        Attempt::EditUnserved => {
                            // Refresh the first unserved node in this snapshot. The edit
                            // lands in the same second, preserving the cycle watermark.
                            let mut store = self.store.write().map_err(err)?;
                            let id = nodes[offset]["id"].as_u64().ok_or("missing order id")?;
                            let order = &mut store.orders[id as usize - 1];
                            order.edit(order.updated);
                            nodes[offset] = order.node();
                            store.mutations += 1;
                        }
                        Attempt::Normal => {}
                    }
                }
                let end = (offset + self.page).min(nodes.len());
                let more = end < nodes.len();
                let name = if orders { "orders" } else { "customers" };
                let data = json!({"data":{(name):{"nodes":&nodes[offset..end],
                    "pageInfo":{"hasNextPage":more,"endCursor":end.to_string()}}}});
                reply(
                    &mut socket,
                    "200 OK",
                    &serde_json::to_vec(&data).map_err(err)?,
                )?;
                traffic.rows += end - offset;
                offset = end;
                if !more {
                    if orders {
                        return Ok(traffic);
                    }
                    orders = true;
                    offset = 0;
                    nodes = self.store.read().map_err(err)?.nodes(true, since);
                }
            }
        }
    }
}

fn reply(socket: &mut impl Write, status: &str, data: &[u8]) -> Result<(), String> {
    write!(socket,"HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n",data.len()).map_err(err)?;
    socket.write_all(data).map_err(err)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn edit_and_late_refund_count_once_when_they_touch_the_same_order() {
        let mut store = MockStore::default();
        store.advance(1, 2);
        store.advance(2, 2);
        let orders = store.nodes(true, timestamp(1));
        assert_eq!(orders[0]["id"], 2);
        assert_eq!(orders[0]["subtotalPrice"], "11.37");
        assert_eq!(orders[0]["refunds"][0]["amount"], "3.01");
        // Three changed orders and two changed customers.
        assert_eq!(store.mutations, 5);
    }
}
