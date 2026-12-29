//! JSON is private to the adapter. Reject ambiguous decisions before dispatch.
use crate::{Error, Limit};
use schemars::{generate::SchemaSettings, JsonSchema};
use serde::{de::DeserializeOwned, Deserialize};
use serde_json::{json, Value};

const MAX_BYTES: usize = 65536;

pub(super) fn check_size(value: &Value) -> Result<(), Error> {
    if value.to_string().len() > MAX_BYTES {
        Err(Error::Limit(Limit::Payload))
    } else {
        Ok(())
    }
}
pub(super) fn schema<T: JsonSchema>() -> Result<Value, Error> {
    let mut settings = SchemaSettings::draft07();
    settings.inline_subschemas = true;
    let mut value = settings.into_generator().root_schema_for::<T>().to_value();
    if let Some(map) = value.as_object_mut() {
        map.remove("$schema");
        map.remove("title");
        if map.contains_key("definitions") {
            return Err(Error::InvalidInput);
        }
    }
    check_size(&value)?;
    Ok(value)
}
pub(super) fn field(name: &str, value: Value) -> Value {
    json!({"type":"object","properties":{(name):value},"required":[name],"additionalProperties":false})
}
// Closed objects at the wire boundary, including duplicate nested keys.
// serde_json::Value alone would keep only the final value of a repeated key.
pub(super) struct Strict(pub(super) Value);
impl<'de> Deserialize<'de> for Strict {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        use serde::de::{Error as _, MapAccess, SeqAccess, Visitor};
        struct Unique;
        impl<'de> Visitor<'de> for Unique {
            type Value = Strict;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("unambiguous JSON")
            }
            fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Strict, M::Error> {
                let mut values = serde_json::Map::new();
                while let Some((key, value)) = map.next_entry::<String, Strict>()? {
                    if values.insert(key, value.0).is_some() {
                        return Err(M::Error::custom("duplicate field"));
                    }
                }
                Ok(Strict(Value::Object(values)))
            }
            fn visit_seq<S: SeqAccess<'de>>(self, mut seq: S) -> Result<Strict, S::Error> {
                let mut values = Vec::new();
                while let Some(item) = seq.next_element::<Strict>()? {
                    values.push(item.0)
                }
                Ok(Strict(Value::Array(values)))
            }
            fn visit_unit<E>(self) -> Result<Strict, E> {
                Ok(Strict(Value::Null))
            }
            fn visit_str<E>(self, v: &str) -> Result<Strict, E> {
                Ok(Strict(v.into()))
            }
            fn visit_bool<E>(self, v: bool) -> Result<Strict, E> {
                Ok(Strict(v.into()))
            }
            fn visit_i64<E>(self, v: i64) -> Result<Strict, E> {
                Ok(Strict(v.into()))
            }
            fn visit_u64<E>(self, v: u64) -> Result<Strict, E> {
                Ok(Strict(v.into()))
            }
            fn visit_f64<E>(self, v: f64) -> Result<Strict, E> {
                Ok(Strict(v.into()))
            }
        }
        d.deserialize_any(Unique)
    }
}
pub(super) fn decode<T: DeserializeOwned>(value: Value) -> Result<T, Error> {
    let mut extra = false;
    let out =
        serde_ignored::deserialize(value, |_| extra = true).map_err(|_| Error::InvalidOutput)?;
    if extra {
        Err(Error::InvalidOutput)
    } else {
        Ok(out)
    }
}
