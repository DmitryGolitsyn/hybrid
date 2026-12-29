//! Numeric tags and JSON bytes match the Go v1 journal. Reject incompatible documents.
#[cfg(any(feature = "runtime", feature = "blocking"))]
use super::Event;
#[cfg(any(test, feature = "runtime", feature = "blocking"))]
use super::{Error, Result};
#[cfg(any(test, feature = "runtime", feature = "blocking"))]
use serde::{de::DeserializeOwned, Serialize};

#[cfg(any(test, feature = "runtime", feature = "blocking"))]
pub fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    let json = serde_json::to_string(value).map_err(|_| Error::Invalid)?;
    // Most journal documents already match Go's JSON escaping. Keep the
    // original allocation unless there is HTML or a possible U+2028/U+2029.
    if !json
        .as_bytes()
        .iter()
        .any(|byte| matches!(byte, b'<' | b'>' | b'&' | 0xe2))
    {
        return Ok(json.into_bytes());
    }
    Ok(json
        .replace('<', "\\u003c")
        .replace('>', "\\u003e")
        .replace('&', "\\u0026")
        .replace('\u{2028}', "\\u2028")
        .replace('\u{2029}', "\\u2029")
        .into_bytes())
}
#[cfg(any(test, feature = "runtime", feature = "blocking"))]
pub fn decode<T: DeserializeOwned + Serialize>(raw: &[u8]) -> Result<T> {
    let value: T = serde_json::from_slice(raw).map_err(|_| Error::Invalid)?;
    if encode(&value)? != raw {
        return Err(Error::Invalid);
    }
    Ok(value)
}
#[cfg(any(feature = "runtime", feature = "blocking"))]
pub fn event(event: Event) -> i16 {
    match event {
        Event::Approve => 1,
        Event::Claim => 2,
        Event::Block => 3,
        Event::Lost => 4,
        Event::Missing => 5,
        Event::Applied => 6,
        Event::Conflict => 7,
        Event::Denied => 8,
        Event::Cancel => 9,
    }
}
pub mod phase {
    use hybrid::delivery::Phase::{self, *};
    use serde::{Deserialize, Deserializer, Serializer};
    const TAGS: [Phase; 9] = [
        Proposed, Ready, Sending, Unknown, Review, Applied, Conflict, Denied, Cancelled,
    ];
    pub fn code(phase: Phase) -> i16 {
        match phase {
            Proposed => 1,
            Ready => 2,
            Sending => 3,
            Unknown => 4,
            Review => 5,
            Applied => 6,
            Conflict => 7,
            Denied => 8,
            Cancelled => 9,
        }
    }
    pub fn serialize<S: Serializer>(value: &Phase, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_i16(code(*value))
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Phase, D::Error> {
        let tag = u8::deserialize(d)?;
        TAGS.get(usize::from(tag.wrapping_sub(1)))
            .copied()
            .ok_or_else(|| serde::de::Error::custom("invalid phase"))
    }
}
pub mod timestamp {
    use serde::{Deserialize, Deserializer, Serializer};
    use std::time::SystemTime;
    use time::{format_description::well_known::Rfc3339, OffsetDateTime};
    pub fn serialize<S: Serializer>(value: &SystemTime, s: S) -> Result<S::Ok, S::Error> {
        let since = value.duration_since(SystemTime::UNIX_EPOCH);
        let nanos = match since {
            Ok(d) => d.as_nanos() as i128,
            Err(e) => -(e.duration().as_nanos() as i128),
        };
        let timestamp =
            OffsetDateTime::from_unix_timestamp_nanos(nanos).map_err(serde::ser::Error::custom)?;
        s.serialize_str(
            &timestamp
                .format(&Rfc3339)
                .map_err(serde::ser::Error::custom)?,
        )
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<SystemTime, D::Error> {
        let value = String::deserialize(d)?;
        Ok(OffsetDateTime::parse(&value, &Rfc3339)
            .map_err(serde::de::Error::custom)?
            .into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn fast_path_and_go_json_escaping_round_trip() {
        for text in [
            "plain",
            "Русский",
            "日本語",
            "€",
            "<>&\u{2028}\u{2029}",
            "\\u003c",
        ] {
            let raw = encode(&text).unwrap();
            assert_eq!(decode::<String>(&raw).unwrap(), text);
        }
        assert_eq!(
            encode(&"<>&\u{2028}\u{2029}").unwrap(),
            br#""\u003c\u003e\u0026\u2028\u2029""#
        );
        assert!(decode::<String>(br#""<""#).is_err());
    }
}
