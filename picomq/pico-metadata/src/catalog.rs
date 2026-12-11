use picomq_core::topic::Topic;
use serde_json::Value as Json;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupRow {
    pub name: String,
    pub stream_id: u64,
    pub shard_id: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TokenRow {
    pub token_id: String,
    pub verifier: Vec<u8>,
    pub scope: Json,
    pub created_at_ms: i64,
    pub issued_by: Option<String>,
    pub expires_at_ms: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CatalogKey {
    Topic(String),
    Group(String),
    Token(String),
}

#[derive(Debug, Clone, PartialEq)]
pub enum CatalogRow {
    Topic(Topic),
    Group(GroupRow),
    Token(TokenRow),
}

impl CatalogRow {
    pub fn key(&self) -> CatalogKey {
        match self {
            CatalogRow::Topic(topic) => CatalogKey::Topic(topic.name.canonical().to_owned()),
            CatalogRow::Group(row) => CatalogKey::Group(row.name.clone()),
            CatalogRow::Token(row) => CatalogKey::Token(row.token_id.clone()),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Expected {
    Any,
    Absent,
    Row(Box<CatalogRow>),
}
