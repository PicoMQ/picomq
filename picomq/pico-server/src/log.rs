use picomq_metadata::{CatalogRow, Listing, Lookup, MetadataError};

use crate::partition::Partition;

const PARTITION_PREFIX: &str = "log/partition/";
const GROUP_PREFIX: &str = "log/group/";

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Log {
    Partition(Partition),
    Group(String),
}

impl Log {
    pub fn key(&self) -> String {
        match self {
            Log::Partition(partition) => {
                format!(
                    "{PARTITION_PREFIX}{}/{}",
                    partition.topic.hex(),
                    partition.index
                )
            }
            Log::Group(group_id) => format!("{GROUP_PREFIX}{}", hex::encode(group_id)),
        }
    }

    pub async fn groups(
        lookup: &Lookup,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<String>, MetadataError> {
        let rows = lookup.page(Listing::Groups, prefix, after, limit).await?;

        Ok(rows
            .into_iter()
            .filter_map(|row| match row {
                CatalogRow::Group(row) => Some(row.name),
                _ => None,
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use picomq_core::topic::TopicId;

    use super::*;

    #[test]
    fn keys_are_distinct_per_log() {
        let topic = TopicId(*b"0123456789abcdef");
        assert_eq!(
            Log::Partition(Partition::new(topic, 2)).key(),
            "log/partition/30313233343536373839616263646566/2"
        );
        assert_eq!(Log::Group("g".into()).key(), "log/group/67");
        assert_ne!(
            Log::Group("a/b".into()).key(),
            Log::Group("a%2fb".into()).key()
        );
    }
}
