use archway_data_sql_source::pgoutput::{
    Message, PgLsn, PgOutputError, Relation, RelationColumn, TupleValue, decode,
};

fn packet(tag: u8, fields: &[&[u8]]) -> Vec<u8> {
    let mut data = vec![tag];
    for field in fields {
        data.extend_from_slice(field);
    }
    data
}

fn messages() -> Vec<(Vec<u8>, Message)> {
    let id = 7_u32.to_be_bytes();
    let time = (-9_i64).to_be_bytes();
    let lsn = 0x123456789_u64.to_be_bytes();
    let pos = PgLsn(0x123456789);
    let tuple = b"\0\x04nut\0\0\0\x02okb\0\0\0\x02\xff\0";
    let values = vec![
        TupleValue::Null,
        TupleValue::UnchangedToast,
        TupleValue::Text("ok".into()),
        TupleValue::Binary(vec![255, 0]),
    ];
    let empty = b"\0\0";
    let mut cases = vec![
        (
            packet(b'B', &[&lsn, &time, &id]),
            Message::Begin {
                final_lsn: pos,
                commit_timestamp_us: -9,
                xid: 7,
            },
        ),
        (
            packet(b'C', &[&[0], &lsn, &lsn, &time]),
            Message::Commit {
                flags: 0,
                commit_lsn: pos,
                end_lsn: pos,
                commit_timestamp_us: -9,
            },
        ),
        (
            packet(
                b'R',
                &[
                    &id,
                    b"public\0orders\0d\0\x01\x01id\0",
                    &23_u32.to_be_bytes(),
                    &(-1_i32).to_be_bytes(),
                ],
            ),
            Message::Relation(Relation {
                rel_id: 7,
                namespace: "public".into(),
                name: "orders".into(),
                replica_identity: b'd',
                columns: vec![RelationColumn {
                    flags: 1,
                    name: "id".into(),
                    type_oid: 23,
                    type_modifier: -1,
                }],
            }),
        ),
        (
            packet(b'I', &[&id, b"N", tuple]),
            Message::Insert {
                rel_id: 7,
                tuple: values.clone(),
            },
        ),
        (
            packet(b'U', &[&id, b"N", tuple]),
            Message::Update {
                rel_id: 7,
                old_key: None,
                old_tuple: None,
                new_tuple: values.clone(),
            },
        ),
        (
            packet(
                b'T',
                &[&2_i32.to_be_bytes(), &[3], &id, &8_u32.to_be_bytes()],
            ),
            Message::Truncate {
                options: 3,
                rel_ids: vec![7, 8],
            },
        ),
        (
            packet(b'O', &[&lsn, b"upstream\0"]),
            Message::Origin {
                origin_lsn: pos,
                name: "upstream".into(),
            },
        ),
        (
            packet(b'Y', &[&id, b"\0kind\0"]),
            Message::Type {
                type_id: 7,
                namespace: String::new(),
                name: "kind".into(),
            },
        ),
    ];
    for &marker in b"KO" {
        cases.push((
            packet(b'U', &[&id, &[marker], empty, b"N", tuple]),
            Message::Update {
                rel_id: 7,
                old_key: (marker == b'K').then(Vec::new),
                old_tuple: (marker == b'O').then(Vec::new),
                new_tuple: values.clone(),
            },
        ));
        cases.push((
            packet(b'D', &[&id, &[marker], tuple]),
            Message::Delete {
                rel_id: 7,
                is_full_old: marker == b'O',
                key_or_old: values.clone(),
            },
        ));
    }
    cases
}

#[test]
fn decodes_all_v1_message_layouts_and_tuple_formats() {
    for (wire, expected) in messages() {
        assert_eq!(decode(&wire).unwrap(), expected);
    }
}

#[test]
fn rejects_every_truncated_prefix_and_trailing_bytes() {
    for (mut wire, _) in messages() {
        for end in 0..wire.len() {
            assert!(decode(&wire[..end]).is_err());
        }
        wire.push(0);
        assert_eq!(decode(&wire), Err(PgOutputError::TrailingBytes));
    }
}

#[test]
fn malformed_flags_lengths_markers_and_text_are_rejected() {
    for wire in [
        &b"T\x7f\xff\xff\xff\0"[..],
        b"T\xff\xff\xff\xff\0",
        b"T\0\0\0\x01\x80\0\0\0\x01",
        b"D\0\0\0\x07N\0\0",
        b"U\0\0\0\x07K\0\0O\0\0",
        b"I\0\0\0\x07N\0\x01t\xff\xff\xff\xff",
        b"I\0\0\0\x07N\0\x01z",
        b"I\0\0\0\x07N\0\x01t\0\0\0\x01\xff",
        b"R\0\0\0\x07public\0t\0x\0\0",
        b"R\0\0\0\x07public\0t\0d\0\x01\x02",
        b"S",
    ] {
        assert!(decode(wire).is_err(), "{wire:?}");
    }
}

#[test]
fn lsn_text_is_strict_and_round_trips_all_64_bits() {
    for lsn in [
        PgLsn(0),
        PgLsn(0xffffffff),
        PgLsn(0x123456789abcdef),
        PgLsn(u64::MAX),
    ] {
        assert_eq!(lsn.to_string().parse::<PgLsn>().unwrap(), lsn);
    }
    assert_eq!("a/b".parse::<PgLsn>().unwrap().to_string(), "A/B");
    for invalid in [
        "/",
        "0",
        "/1",
        "1/",
        "1/+2",
        " 0/1",
        "0/1/2",
        "100000000/0",
        "0/100000000",
        "G/B",
    ] {
        assert_eq!(invalid.parse::<PgLsn>(), Err(PgOutputError::InvalidLsn));
    }
}

// A test-side publisher writes fields in network order. Fixed byte fixtures
// above independently pin the output of both sides of the round trip.
fn encode(message: &Message) -> Vec<u8> {
    fn cstring(bytes: &mut Vec<u8>, value: &str) {
        bytes.extend_from_slice(value.as_bytes());
        bytes.push(0);
    }
    fn tuple(bytes: &mut Vec<u8>, fields: &[TupleValue]) {
        bytes.extend_from_slice(&(fields.len() as u16).to_be_bytes());
        for field in fields {
            let data: &[u8] = match field {
                TupleValue::Null => {
                    bytes.push(b'n');
                    continue;
                }
                TupleValue::UnchangedToast => {
                    bytes.push(b'u');
                    continue;
                }
                TupleValue::Text(text) => {
                    bytes.push(b't');
                    text.as_bytes()
                }
                TupleValue::Binary(data) => {
                    bytes.push(b'b');
                    data
                }
            };
            bytes.extend_from_slice(&(data.len() as i32).to_be_bytes());
            bytes.extend_from_slice(data);
        }
    }
    match message {
        Message::Begin {
            final_lsn,
            commit_timestamp_us,
            xid,
        } => packet(
            b'B',
            &[
                &final_lsn.0.to_be_bytes(),
                &commit_timestamp_us.to_be_bytes(),
                &xid.to_be_bytes(),
            ],
        ),
        Message::Commit {
            flags,
            commit_lsn,
            end_lsn,
            commit_timestamp_us,
        } => packet(
            b'C',
            &[
                &[*flags],
                &commit_lsn.0.to_be_bytes(),
                &end_lsn.0.to_be_bytes(),
                &commit_timestamp_us.to_be_bytes(),
            ],
        ),
        Message::Relation(rel) => {
            let mut bytes = packet(b'R', &[&rel.rel_id.to_be_bytes()]);
            cstring(&mut bytes, &rel.namespace);
            cstring(&mut bytes, &rel.name);
            bytes.push(rel.replica_identity);
            bytes.extend_from_slice(&(rel.columns.len() as u16).to_be_bytes());
            for col in &rel.columns {
                bytes.push(col.flags);
                cstring(&mut bytes, &col.name);
                bytes.extend_from_slice(&col.type_oid.to_be_bytes());
                bytes.extend_from_slice(&col.type_modifier.to_be_bytes());
            }
            bytes
        }
        Message::Insert {
            rel_id,
            tuple: fields,
        } => {
            let mut bytes = packet(b'I', &[&rel_id.to_be_bytes(), b"N"]);
            tuple(&mut bytes, fields);
            bytes
        }
        Message::Update {
            rel_id,
            old_key,
            old_tuple,
            new_tuple,
        } => {
            let mut bytes = packet(b'U', &[&rel_id.to_be_bytes()]);
            for (tag, old) in [(b'K', old_key), (b'O', old_tuple)] {
                if let Some(fields) = old {
                    bytes.push(tag);
                    tuple(&mut bytes, fields);
                }
            }
            bytes.push(b'N');
            tuple(&mut bytes, new_tuple);
            bytes
        }
        Message::Delete {
            rel_id,
            key_or_old,
            is_full_old,
        } => {
            let mut bytes = packet(b'D', &[&rel_id.to_be_bytes()]);
            bytes.push(if *is_full_old { b'O' } else { b'K' });
            tuple(&mut bytes, key_or_old);
            bytes
        }
        Message::Truncate { options, rel_ids } => {
            let mut bytes = packet(b'T', &[&(rel_ids.len() as i32).to_be_bytes(), &[*options]]);
            for rel_id in rel_ids {
                bytes.extend_from_slice(&rel_id.to_be_bytes());
            }
            bytes
        }
        Message::Origin { origin_lsn, name } => {
            let mut bytes = packet(b'O', &[&origin_lsn.0.to_be_bytes()]);
            cstring(&mut bytes, name);
            bytes
        }
        Message::Type {
            type_id,
            namespace,
            name,
        } => {
            let mut bytes = packet(b'Y', &[&type_id.to_be_bytes()]);
            cstring(&mut bytes, namespace);
            cstring(&mut bytes, name);
            bytes
        }
    }
}

#[test]
fn independent_publisher_round_trips_each_message_against_fixed_wire_bytes() {
    for (wire, message) in messages() {
        let encoded = encode(&message);
        assert_eq!(encoded, wire);
        assert_eq!(decode(&encoded).unwrap(), message);
    }
}
