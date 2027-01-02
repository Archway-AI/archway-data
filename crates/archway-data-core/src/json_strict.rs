//! Duplicate-key rejection for JSON documents, with the manifest's finite-number policy
//! available to callers that require parity with its Python parser.

use std::fmt;

use serde::de::{self, Deserialize, DeserializeSeed, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Number, Value};

const DUPLICATE_MARKER: &str = "manifest contains duplicate JSON key: ";

/// Failure modes of [`parse_strict_json`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StrictJsonError {
    /// An object repeated a key (Python-style `repr` of the key).
    DuplicateKey(String),
    /// Any other syntax error (including `NaN` / `Infinity` / out-of-range numbers).
    Syntax(String),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Numbers {
    /// Finite-only, rounded through `f64` (the original manifest contract).
    Float,
    /// Finite-only, but keep the exact decimal text under `arbitrary_precision`.
    FiniteExact,
    /// Whatever serde_json's configured precision produces.
    Preserve,
}

#[derive(Clone, Copy)]
struct StrictVisitor {
    numbers: Numbers,
}

impl<'de> DeserializeSeed<'de> for StrictVisitor {
    type Value = Value;
    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Value, D::Error> {
        deserializer.deserialize_any(self)
    }
}

// With serde_json's arbitrary_precision feature, deserialize_any presents a
// decimal as a synthetic one-entry map. An actual JSON object key is always
// Some(string), even when its spelling equals serde_json's private marker.
enum ObjectKey {
    Field(String),
    Number,
}

impl<'de> Deserialize<'de> for ObjectKey {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        struct KeyVisitor;
        impl<'de> Visitor<'de> for KeyVisitor {
            type Value = ObjectKey;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a JSON object key")
            }

            fn visit_some<D: Deserializer<'de>>(self, de: D) -> Result<ObjectKey, D::Error> {
                String::deserialize(de).map(ObjectKey::Field)
            }

            fn visit_borrowed_str<E: de::Error>(self, _: &'de str) -> Result<ObjectKey, E> {
                Ok(ObjectKey::Number)
            }
        }
        de.deserialize_option(KeyVisitor)
    }
}

impl<'de> Visitor<'de> for StrictVisitor {
    type Value = Value;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a JSON value")
    }
    fn visit_bool<E>(self, v: bool) -> Result<Value, E> {
        Ok(Value::Bool(v))
    }
    fn visit_i64<E>(self, v: i64) -> Result<Value, E> {
        Ok(Value::Number(v.into()))
    }
    fn visit_u64<E>(self, v: u64) -> Result<Value, E> {
        Ok(Value::Number(v.into()))
    }
    fn visit_f64<E: de::Error>(self, v: f64) -> Result<Value, E> {
        Number::from_f64(v)
            .map(Value::Number)
            .ok_or_else(|| E::custom("manifest contains unsupported non-finite JSON number"))
    }
    fn visit_str<E>(self, v: &str) -> Result<Value, E> {
        Ok(Value::String(v.to_owned()))
    }
    fn visit_string<E>(self, v: String) -> Result<Value, E> {
        Ok(Value::String(v))
    }
    fn visit_unit<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }
    fn visit_none<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        let mut out = Vec::new();
        while let Some(v) = seq.next_element_seed(self)? {
            out.push(v);
        }
        Ok(Value::Array(out))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<Value, A::Error> {
        let mut out = Map::new();
        while let Some(key) = access.next_key::<ObjectKey>()? {
            let ObjectKey::Field(key) = key else {
                let raw: String = access.next_value()?;
                if self.numbers == Numbers::Preserve {
                    return raw
                        .parse::<Number>()
                        .map(Value::Number)
                        .map_err(de::Error::custom);
                }
                // Keep the manifest's original finite-number contract.
                let value: f64 = serde_json::from_str(&raw).map_err(de::Error::custom)?;
                let rounded = self.visit_f64(value)?;
                if self.numbers == Numbers::FiniteExact {
                    return raw
                        .parse::<Number>()
                        .map(Value::Number)
                        .map_err(de::Error::custom);
                }
                return Ok(rounded);
            };
            if out.contains_key(&key) {
                return Err(de::Error::custom(format!(
                    "{DUPLICATE_MARKER}{}",
                    crate::pyfmt::py_repr(&key)
                )));
            }
            let value = access.next_value_seed(self)?;
            out.insert(key, value);
        }
        Ok(Value::Object(out))
    }
}

/// Parse UTF-8 JSON with the manifest's finite-number policy and unique keys.
pub fn parse_strict_json(text: &str) -> Result<Value, StrictJsonError> {
    parse(text, Numbers::Float)
}

/// [`parse_strict_json`] that keeps each finite number's exact decimal text when
/// serde_json's `arbitrary_precision` feature is on, so exact decimals (a reconcile
/// tolerance, for example) never round through `f64`. Non-finite and out-of-range
/// numbers are still refused.
pub fn parse_strict_json_exact(text: &str) -> Result<Value, StrictJsonError> {
    parse(text, Numbers::FiniteExact)
}

/// Reject duplicate keys while preserving serde_json's configured number precision.
pub fn parse_unique_json(text: &str) -> Result<Value, StrictJsonError> {
    parse(text, Numbers::Preserve)
}

fn parse(text: &str, numbers: Numbers) -> Result<Value, StrictJsonError> {
    let visitor = StrictVisitor { numbers };
    let mut de = serde_json::Deserializer::from_str(text);
    let parsed = visitor
        .deserialize(&mut de)
        .and_then(|value| de.end().map(|()| value));
    parsed.map_err(|e| {
        let msg = e.to_string();
        match msg.find(DUPLICATE_MARKER) {
            Some(idx) => {
                let rest = &msg[idx + DUPLICATE_MARKER.len()..];
                let key = rest.rsplit_once(" at line ").map_or(rest, |(k, _)| k);
                StrictJsonError::DuplicateKey(key.to_string())
            }
            None => StrictJsonError::Syntax(msg),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn duplicate_keys_rejected_at_any_depth() {
        assert!(
            matches!(parse_strict_json(r#"{"a":1,"a":2}"#), Err(StrictJsonError::DuplicateKey(k)) if k == "'a'")
        );
        assert!(matches!(
            parse_strict_json(r#"{"x":[{"b":{"c":1,"c":1}}]}"#),
            Err(StrictJsonError::DuplicateKey(k)) if k == "'c'"
        ));
        let v = parse_strict_json(r#"{"z":1,"a":[1.5,true,null,"s"]}"#).unwrap();
        assert_eq!(
            v.as_object().unwrap().keys().collect::<Vec<_>>(),
            vec!["z", "a"]
        );
    }

    #[test]
    fn decimal_numbers_and_literal_object_keys_remain_distinct() {
        let doc =
            parse_strict_json(r#"{"$serde_json::private::Number":"2","value":1.25}"#).unwrap();
        assert_eq!(doc["$serde_json::private::Number"].as_str(), Some("2"));
        assert_eq!(doc["value"].as_f64(), Some(1.25));
    }

    #[test]
    fn non_finite_and_garbage_rejected() {
        for bad in [
            "NaN",
            "{\"a\": NaN}",
            "{\"a\": Infinity}",
            "{\"a\": -Infinity}",
            "{\"a\": 1e400}",
            "{} x",
            "{'a':1}",
        ] {
            assert!(
                matches!(parse_strict_json(bad), Err(StrictJsonError::Syntax(_))),
                "{bad}"
            );
        }
    }
}
