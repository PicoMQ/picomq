use bytes::Bytes;
use http::Method;
use serde_json::{Map, Value, json};

use crate::durability::Durability;
use crate::error::CodecError;
use crate::json::{json_body, json_request, object, string};
use crate::wire::{WireRequest, stream_path};

pub const STREAMS_PATH_PREFIX: &str = "/_streams";

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TopicConfig {
    pub kafka_topic: Option<String>,
    pub partitions: u32,
    pub retention_ms: Option<u64>,
    pub retention_bytes: Option<u64>,
    pub durability: Durability,
}

impl TopicConfig {
    pub fn encode(&self) -> Bytes {
        json_body(json!({
            "kafkaTopic": self.kafka_topic,
            "partitions": self.partitions,
            "retentionMs": self.retention_ms,
            "retentionBytes": self.retention_bytes,
            "durability": self.durability.name(),
        }))
    }

    pub fn decode(body: &[u8]) -> Result<Self, CodecError> {
        let node = object(body)?;
        Ok(Self {
            kafka_topic: string(&node, "kafkaTopic")?,
            partitions: partitions_of(&node)?.unwrap_or(1),
            retention_ms: limit_of(&node, "retentionMs")?.flatten(),
            retention_bytes: limit_of(&node, "retentionBytes")?.flatten(),
            durability: durability_of(&node)?.unwrap_or_default(),
        })
    }
}

#[derive(Debug, Clone)]
pub struct ConfigRequest<'a> {
    pub stream: &'a str,
}

impl ConfigRequest<'_> {
    pub fn encode(&self) -> WireRequest {
        let path = format!("{STREAMS_PATH_PREFIX}{}", stream_path(self.stream));
        WireRequest::new(Method::GET, path, &[200, 404])
    }
}

/// A change to a topic's settings. An absent field is left alone, and
/// `Some(None)` removes a setting.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ConfigUpdate {
    pub stream: String,
    pub retention_ms: Option<Option<u64>>,
    pub retention_bytes: Option<Option<u64>>,
    pub partitions: Option<u32>,
    pub durability: Option<Durability>,
}

impl ConfigUpdate {
    pub fn encode(&self) -> WireRequest {
        let mut body = Map::new();
        if let Some(ms) = self.retention_ms {
            body.insert("retentionMs".into(), json!(ms));
        }
        if let Some(bytes) = self.retention_bytes {
            body.insert("retentionBytes".into(), json!(bytes));
        }
        if let Some(partitions) = self.partitions {
            body.insert("partitions".into(), json!(partitions));
        }
        if let Some(durability) = self.durability {
            body.insert("durability".into(), json!(durability.name()));
        }
        let path = format!("{STREAMS_PATH_PREFIX}{}", stream_path(&self.stream));
        json_request(Method::PATCH, path, body, &[200])
    }

    pub fn decode(stream: String, body: &[u8]) -> Result<Self, CodecError> {
        let node = object(body)?;
        if node.contains_key("kafkaTopic") {
            return Err(CodecError::new(
                "kafkaTopic is derived from the stream name and cannot be set",
            ));
        }

        Ok(Self {
            stream,
            retention_ms: limit_of(&node, "retentionMs")?,
            retention_bytes: limit_of(&node, "retentionBytes")?,
            partitions: partitions_of(&node)?,
            durability: durability_of(&node)?,
        })
    }
}

fn limit_of(node: &Map<String, Value>, key: &str) -> Result<Option<Option<u64>>, CodecError> {
    match node.get(key) {
        None => Ok(None),
        Some(Value::Null) => Ok(Some(None)),
        Some(value) => value
            .as_u64()
            .map(|limit| Some(Some(limit)))
            .ok_or_else(|| CodecError::new(format!("{key} must be a positive integer or null"))),
    }
}

fn durability_of(node: &Map<String, Value>) -> Result<Option<Durability>, CodecError> {
    match node.get("durability") {
        None => Ok(None),
        Some(value) => value
            .as_str()
            .unwrap_or_default()
            .parse::<Durability>()
            .map(Some)
            .map_err(|error| CodecError::new(error.to_string())),
    }
}

fn partitions_of(node: &Map<String, Value>) -> Result<Option<u32>, CodecError> {
    match node.get("partitions") {
        None => Ok(None),
        Some(value) => value
            .as_u64()
            .and_then(|count| u32::try_from(count).ok())
            .map(Some)
            .ok_or_else(|| CodecError::new("partitions must be a positive integer")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_round_trips() {
        let config = TopicConfig {
            kafka_topic: Some("orders".to_owned()),
            partitions: 3,
            retention_ms: Some(60_000),
            retention_bytes: None,
            durability: Durability::Object,
        };

        assert_eq!(TopicConfig::decode(&config.encode()).unwrap(), config);
    }

    #[test]
    fn update_round_trips_removals_and_omissions() {
        let update = ConfigUpdate {
            stream: "/orders".to_owned(),
            retention_ms: Some(Some(1_000)),
            retention_bytes: Some(None),
            partitions: Some(4),
            durability: Some(Durability::Object),
        };

        let wire = update.encode();
        assert_eq!(wire.path_and_query, "/_streams/orders");
        assert_eq!(
            ConfigUpdate::decode("/orders".to_owned(), &wire.body).unwrap(),
            update
        );
    }

    #[test]
    fn config_defaults_missing_fields() {
        assert_eq!(
            TopicConfig::decode(b"{}").unwrap(),
            TopicConfig {
                partitions: 1,
                ..Default::default()
            }
        );
    }

    #[test]
    fn update_rejects_bad_fields() {
        for body in [
            r#"{"kafkaTopic": "x"}"#,
            r#"{"retentionMs": -1}"#,
            r#"{"partitions": 1.5}"#,
            r#"{"durability": "disk"}"#,
            r#"{"durability": 1}"#,
            "[]",
        ] {
            assert!(
                ConfigUpdate::decode("/orders".to_owned(), body.as_bytes()).is_err(),
                "{body}"
            );
        }
    }
}
