//! PostgreSQL logical replication protocol version 1. Each call consumes exactly
//! one plugin message, after the replication transport has removed its envelope.

use std::{fmt, str::FromStr};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PgLsn(pub u64);

impl fmt::Display for PgLsn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:X}/{:X}", self.0 >> 32, self.0 as u32)
    }
}

impl serde::Serialize for PgLsn {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl FromStr for PgLsn {
    type Err = PgOutputError;

    fn from_str(s: &str) -> Result<Self> {
        fn half(s: &str) -> Result<u32> {
            if !(1..=8).contains(&s.len()) || !s.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Err(PgOutputError::InvalidLsn);
            }
            u32::from_str_radix(s, 16).map_err(|_| PgOutputError::InvalidLsn)
        }
        let (upper, lower) = s.split_once('/').ok_or(PgOutputError::InvalidLsn)?;
        Ok(Self(
            u64::from(half(upper)?) << 32 | u64::from(half(lower)?),
        ))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum PgOutputError {
    #[error("invalid WAL position")]
    InvalidLsn,
    #[error("truncated pgoutput message")]
    Truncated,
    #[error("invalid pgoutput field")]
    InvalidField,
    #[error("invalid pgoutput text encoding")]
    InvalidUtf8,
    #[error("unsupported pgoutput message")]
    UnsupportedMessage,
    #[error("trailing pgoutput bytes")]
    TrailingBytes,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationColumn {
    pub flags: u8,
    pub name: String,
    pub type_oid: u32,
    pub type_modifier: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Relation {
    pub rel_id: u32,
    pub namespace: String,
    pub name: String,
    pub replica_identity: u8,
    pub columns: Vec<RelationColumn>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TupleValue {
    Null,
    UnchangedToast,
    Text(String),
    Binary(Vec<u8>),
}

pub type TupleData = Vec<TupleValue>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Message {
    Begin {
        final_lsn: PgLsn,
        commit_timestamp_us: i64,
        xid: u32,
    },
    Commit {
        flags: u8,
        commit_lsn: PgLsn,
        end_lsn: PgLsn,
        commit_timestamp_us: i64,
    },
    Relation(Relation),
    Insert {
        rel_id: u32,
        tuple: TupleData,
    },
    Update {
        rel_id: u32,
        old_key: Option<TupleData>,
        old_tuple: Option<TupleData>,
        new_tuple: TupleData,
    },
    Delete {
        rel_id: u32,
        key_or_old: TupleData,
        is_full_old: bool,
    },
    Truncate {
        options: u8,
        rel_ids: Vec<u32>,
    },
    Origin {
        origin_lsn: PgLsn,
        name: String,
    },
    Type {
        type_id: u32,
        namespace: String,
        name: String,
    },
}

struct Reader<'a>(&'a [u8]);

type Result<T> = std::result::Result<T, PgOutputError>;

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let (item, rest) = self.0.split_at_checked(n).ok_or(PgOutputError::Truncated)?;
        self.0 = rest;
        Ok(item)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        self.take(N)?
            .try_into()
            .map_err(|_| PgOutputError::Truncated)
    }

    fn byte(&mut self) -> Result<u8> {
        Ok(self.array::<1>()?[0])
    }

    fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_be_bytes(self.array()?))
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(self.array()?))
    }

    fn length(&mut self) -> Result<usize> {
        usize::try_from(i32::from_be_bytes(self.array()?)).map_err(|_| PgOutputError::InvalidField)
    }

    fn lsn(&mut self) -> Result<PgLsn> {
        Ok(PgLsn(u64::from_be_bytes(self.array()?)))
    }

    fn timestamp(&mut self) -> Result<i64> {
        Ok(i64::from_be_bytes(self.array()?))
    }

    fn string(&mut self) -> Result<String> {
        let end = self
            .0
            .iter()
            .position(|&b| b == 0)
            .ok_or(PgOutputError::Truncated)?;
        let bytes = self.take(end + 1)?;
        utf8(&bytes[..end])
    }

    fn marker(&mut self, allowed: &[u8]) -> Result<u8> {
        let value = self.byte()?;
        allowed
            .contains(&value)
            .then_some(value)
            .ok_or(PgOutputError::InvalidField)
    }

    fn tuple(&mut self) -> Result<TupleData> {
        let count = self.u16()?;
        (0..count)
            .map(|_| {
                Ok(match self.byte()? {
                    b'n' => TupleValue::Null,
                    b'u' => TupleValue::UnchangedToast,
                    tag @ (b't' | b'b') => {
                        let len = self.length()?;
                        let bytes = self.take(len)?;
                        if tag == b't' {
                            TupleValue::Text(utf8(bytes)?)
                        } else {
                            TupleValue::Binary(bytes.to_vec())
                        }
                    }
                    _ => return Err(PgOutputError::InvalidField),
                })
            })
            .collect()
    }

    fn relation(&mut self) -> Result<Relation> {
        let rel_id = self.u32()?;
        let namespace = self.string()?;
        let name = self.string()?;
        let replica_identity = self.marker(b"dfin")?;
        let count = self.u16()?;
        let columns = (0..count)
            .map(|_| {
                Ok(RelationColumn {
                    flags: self.marker(&[0, 1])?,
                    name: self.string()?,
                    type_oid: self.u32()?,
                    type_modifier: i32::from_be_bytes(self.array()?),
                })
            })
            .collect::<Result<_>>()?;
        Ok(Relation {
            rel_id,
            namespace,
            name,
            replica_identity,
            columns,
        })
    }
}

fn utf8(bytes: &[u8]) -> Result<String> {
    std::str::from_utf8(bytes)
        .map(str::to_owned)
        .map_err(|_| PgOutputError::InvalidUtf8)
}

pub fn decode(payload: &[u8]) -> Result<Message> {
    let mut r = Reader(payload);
    let message = match r.byte()? {
        b'B' => Message::Begin {
            final_lsn: r.lsn()?,
            commit_timestamp_us: r.timestamp()?,
            xid: r.u32()?,
        },
        b'C' => Message::Commit {
            flags: r.marker(&[0])?,
            commit_lsn: r.lsn()?,
            end_lsn: r.lsn()?,
            commit_timestamp_us: r.timestamp()?,
        },
        b'R' => Message::Relation(r.relation()?),
        b'I' => {
            let rel_id = r.u32()?;
            r.marker(b"N")?;
            Message::Insert {
                rel_id,
                tuple: r.tuple()?,
            }
        }
        b'U' => {
            let rel_id = r.u32()?;
            let (old_key, old_tuple) = match r.marker(b"KON")? {
                b'K' => (Some(r.tuple()?), None),
                b'O' => (None, Some(r.tuple()?)),
                _ => (None, None),
            };
            if old_key.is_some() || old_tuple.is_some() {
                r.marker(b"N")?;
            }
            Message::Update {
                rel_id,
                old_key,
                old_tuple,
                new_tuple: r.tuple()?,
            }
        }
        b'D' => {
            let rel_id = r.u32()?;
            let is_full_old = r.marker(b"OK")? == b'O';
            Message::Delete {
                rel_id,
                is_full_old,
                key_or_old: r.tuple()?,
            }
        }
        b'T' => {
            let count = r.length()?;
            let options = r.marker(&[0, 1, 2, 3])?;
            if count == 0 {
                return Err(PgOutputError::InvalidField);
            }
            if count > r.0.len() / 4 {
                return Err(PgOutputError::Truncated);
            }
            let rel_ids = (0..count).map(|_| r.u32()).collect::<Result<_>>()?;
            Message::Truncate { options, rel_ids }
        }
        b'O' => Message::Origin {
            origin_lsn: r.lsn()?,
            name: r.string()?,
        },
        b'Y' => Message::Type {
            type_id: r.u32()?,
            namespace: r.string()?,
            name: r.string()?,
        },
        _ => return Err(PgOutputError::UnsupportedMessage),
    };
    if !r.0.is_empty() {
        return Err(PgOutputError::TrailingBytes);
    }
    Ok(message)
}
