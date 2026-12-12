#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Table {
    Nodes,
    Shards,
    Objects,
    Trims,
    Prepared,
    Destroyed,
    Topics,
    Groups,
    Tokens,
    Producers,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Read {
    /// Every node keeps the whole table in memory. It stays small whatever
    /// the number of streams.
    Local,
    /// A node reads a row through a bounded cache, which changes to the
    /// row keep current.
    Cached,
    /// A node reads a row from the store when it needs it. Only the node
    /// that serves the row's shard does, and it made the last change.
    Stored,
}

impl Table {
    pub const ALL: [Table; 10] = [
        Table::Nodes,
        Table::Shards,
        Table::Objects,
        Table::Trims,
        Table::Prepared,
        Table::Destroyed,
        Table::Topics,
        Table::Groups,
        Table::Tokens,
        Table::Producers,
    ];

    pub const fn read(self) -> Read {
        match self {
            Table::Nodes | Table::Shards => Read::Local,
            Table::Topics | Table::Groups | Table::Tokens => Read::Cached,
            Table::Objects
            | Table::Trims
            | Table::Prepared
            | Table::Destroyed
            | Table::Producers => Read::Stored,
        }
    }

    pub const fn notified(self) -> bool {
        !matches!(self.read(), Read::Stored)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_table_is_listed_once() {
        for (index, table) in Table::ALL.iter().enumerate() {
            assert!(!Table::ALL[..index].contains(table), "{table:?}");
        }
    }

    #[test]
    fn only_tables_nodes_hold_copies_of_are_notified() {
        let notified: Vec<Table> = Table::ALL
            .into_iter()
            .filter(|table| table.notified())
            .collect();
        assert_eq!(
            notified,
            [
                Table::Nodes,
                Table::Shards,
                Table::Topics,
                Table::Groups,
                Table::Tokens
            ]
        );
    }
}
