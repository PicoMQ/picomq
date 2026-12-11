use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use imbl::OrdMap;
use picomq_metadata::{
    Local, Lookup, MetadataError, MetadataNodeHandle, NodeRow, ShardAssignment, ShardRow,
};
use picomq_metrics::TransferOutcome;
use s3stream::{Extent, ShardEpoch, Stream, StreamClient};

use crate::error::{ErrorKind, ServiceError};
use crate::locks::Locks;
use crate::types::LogStream;

const RESUME_RETRIES: usize = 16;
const RESUME_RETRY_WAIT: Duration = Duration::from_millis(250);

pub struct Shards {
    client: Arc<dyn StreamClient>,
    node: MetadataNodeHandle,
    lookup: Arc<Lookup>,
    count: u64,
    serving: Mutex<HashMap<u64, u64>>,
    locks: Locks<u64>,
}

impl Shards {
    pub async fn open(
        client: Arc<dyn StreamClient>,
        node: MetadataNodeHandle,
        configured: u64,
    ) -> Result<Self, ServiceError> {
        let count = node.set_shards(configured).await?;
        if count != configured {
            tracing::warn!(configured, count, "the cluster already has a shard count");
        }

        Ok(Self {
            client,
            lookup: node.lookup().clone(),
            node,
            count,
            serving: Mutex::new(HashMap::new()),
            locks: Locks::new(),
        })
    }

    pub fn count(&self) -> u64 {
        self.count
    }

    pub fn choose(&self, node: i32, pick: u64) -> Option<u64> {
        let local = self.lookup.local();
        let owned: Vec<u64> = (0..self.count)
            .filter(|shard_id| Self::owner(&local, *shard_id) == Some(node))
            .collect();
        let chosen = usize::try_from(pick % u64::try_from(owned.len().max(1)).ok()?).ok()?;
        owned.get(chosen).copied()
    }

    pub fn served(&self) -> Vec<u64> {
        let mut served: Vec<u64> = self.serving.lock().unwrap().keys().copied().collect();
        served.sort_unstable();
        served
    }

    pub fn owner(local: &Local, shard_id: u64) -> Option<i32> {
        owner(local.nodes(), local.shard(shard_id).node_id, shard_id)
    }

    pub async fn stream(&self, log_stream: LogStream) -> Result<Arc<dyn Stream>, ServiceError> {
        self.serve(log_stream.shard_id).await?;
        let stream = self
            .client
            .stream(log_stream.shard_id, log_stream.stream_id);
        Ok(stream.await?)
    }

    pub async fn streams(&self, shard_id: u64) -> Result<HashMap<u64, Extent>, ServiceError> {
        Ok(self.client.streams(shard_id).await?)
    }

    pub fn owned(&self) -> Vec<u64> {
        let local = self.lookup.local();
        let own = Some(self.node.node_id());
        (0..self.count)
            .filter(|shard_id| local.shard(*shard_id).epoch > 0)
            .filter(|shard_id| Self::owner(&local, *shard_id) == own)
            .collect()
    }

    pub async fn serve(&self, shard_id: u64) -> Result<u64, ServiceError> {
        if let Some(epoch) = self.epoch(shard_id) {
            return Ok(epoch);
        }

        let _lock = self.locks.exclusive(shard_id).await;
        if let Some(epoch) = self.epoch(shard_id) {
            return Ok(epoch);
        }
        let local = self.lookup.local();
        let row = local.shard(shard_id);
        match (Self::owner(&local, shard_id), row.node_id) {
            (Some(owner), _) if owner == self.node.node_id() => self.adopt(row).await,
            (Some(owner), _) => Err(not_owner(shard_id, owner)),
            (None, Some(holder)) => Err(transferring(format!(
                "shard {shard_id} waits for the WAL of node {holder} to be replayed"
            ))),
            (None, None) => Err(ServiceError::with_message(
                ErrorKind::Unavailable,
                None,
                false,
                format!("no active node has slots for shard {shard_id}"),
            )),
        }
    }

    pub fn epoch(&self, shard_id: u64) -> Option<u64> {
        let mut serving = self.serving.lock().unwrap();
        let epoch = *serving.get(&shard_id)?;

        let row = self.lookup.local().shard(shard_id);
        if row.node_id == Some(self.node.node_id()) && row.epoch == epoch {
            return Some(epoch);
        }
        serving.remove(&shard_id);
        None
    }

    /// Takes back every shard the cluster says this node holds, then
    /// replays the node's own WAL into them. Run once at start, before any
    /// request is served. A shard the leader was recovering at that moment
    /// is taken on the next look, since the shard of a node that is not
    /// fenced is left to it.
    pub async fn resume(&self) -> Result<(), ServiceError> {
        let own = self.node.node_id();
        let mut retries = 0;

        loop {
            let local = self.lookup.local();
            let rows = local.shards().values().copied();
            let pending: Vec<ShardRow> = rows
                .filter(|row| row.node_id == Some(own) && self.epoch(row.shard_id).is_none())
                .collect();
            if pending.is_empty() {
                break;
            }

            let mut locks = Vec::with_capacity(pending.len());
            for row in &pending {
                locks.push(self.locks.exclusive(row.shard_id).await);
            }

            let mut raced = false;
            let mut taken = Vec::with_capacity(pending.len());
            for (row, epoch) in pending.iter().zip(self.assign(&pending, Some(own)).await?) {
                match epoch {
                    Ok(epoch) => taken.push(ShardEpoch {
                        shard_id: row.shard_id,
                        epoch,
                    }),
                    Err(MetadataError::ShardFenced { .. }) if retries < RESUME_RETRIES => {
                        raced = true;
                    }
                    Err(error) => return Err(error.into()),
                }
            }

            self.client.adopt(&taken).await?;

            let taken = taken.iter().map(|shard| (shard.shard_id, shard.epoch));
            self.serving.lock().unwrap().extend(taken);
            drop(locks);

            if raced {
                retries += 1;
                self.lookup
                    .wait_past(local.version(), RESUME_RETRY_WAIT)
                    .await;
            }
        }
        Ok(self.client.recover().await?)
    }

    /// Replays a fenced node's WAL into the shards it holds, then frees
    /// them. `replay` runs once every one of those shards can be written
    /// here, and not at all when one could not be reached, so a replay
    /// never skips records of a shard it could not write. Returns how many
    /// shards were freed.
    ///
    /// The node's fence and its shards are read from one view of the
    /// cluster. A view is the state at one version, and a fenced node takes
    /// no shard, so every shard the node ever took is among them.
    pub async fn recover<F>(
        &self,
        node_id: i32,
        replay: impl FnOnce() -> F,
    ) -> Result<usize, ServiceError>
    where
        F: Future<Output = Result<(), ServiceError>>,
    {
        let local = self.lookup.local();
        let fenced = local.nodes().get(&node_id).is_none_or(NodeRow::fenced);
        if !fenced {
            return Ok(0);
        }
        let shards = local.shards().values().copied();
        let rows: Vec<ShardRow> = shards.filter(|row| row.node_id == Some(node_id)).collect();
        if rows.is_empty() {
            return Ok(0);
        }

        let mut locks = Vec::with_capacity(rows.len());
        for row in &rows {
            locks.push(self.locks.exclusive(row.shard_id).await);
        }

        let mut raised = Vec::with_capacity(rows.len());
        let mut replayed = Ok(());
        for (row, epoch) in rows.iter().zip(self.assign(&rows, Some(node_id)).await?) {
            match epoch {
                Ok(epoch) => raised.push(ShardRow { epoch, ..*row }),
                Err(error) if replayed.is_ok() => replayed = Err(error.into()),
                Err(_) => {}
            }
        }

        let taken: Vec<ShardEpoch> = raised
            .iter()
            .map(|row| ShardEpoch {
                shard_id: row.shard_id,
                epoch: row.epoch,
            })
            .collect();
        if let Err(error) = self.client.adopt(&taken).await {
            replayed = replayed.and(Err(error.into()));
        }
        if replayed.is_ok() {
            replayed = replay().await;
        }

        let ids: Vec<u64> = raised.iter().map(|row| row.shard_id).collect();
        if let Err(error) = self.client.release(&ids).await {
            tracing::warn!(%error, "replayed shards not let go");
        }
        replayed?;

        let mut freed = 0;
        for epoch in self.assign(&raised, None).await? {
            epoch?;
            freed += 1;
        }
        Ok(freed)
    }

    pub async fn transfer(&self, shard_id: u64, node_id: i32) -> Result<(), ServiceError> {
        if node_id == self.node.node_id() {
            return Ok(());
        }
        self.serve(shard_id).await?;

        let passed = match self.release_to(shard_id, Some(node_id)).await {
            Ok(true) => Ok(()),
            Ok(false) => Err(transferring(format!(
                "shard {shard_id} left this node meanwhile"
            ))),
            Err(error) => Err(error),
        };
        picomq_metrics::transfer(match passed {
            Ok(()) => TransferOutcome::Completed,
            Err(_) => TransferOutcome::Failed,
        });
        passed
    }

    pub async fn release(&self, shard_id: u64) -> Result<(), ServiceError> {
        self.release_to(shard_id, None).await?;
        Ok(())
    }

    /// Frees every shard this node holds, with one upload and one commit:
    /// the ones it serves, and the ones it was given and never served.
    /// When the upload fails they all stay this node's, and its WAL is
    /// replayed once the node is fenced.
    pub async fn release_all(&self) {
        let own = Some(self.node.node_id());
        let local = self.lookup.local();
        let held = local.shards().values().filter(|row| row.node_id == own);
        let shards: BTreeSet<u64> = self
            .served()
            .into_iter()
            .chain(held.map(|row| row.shard_id))
            .collect();

        let mut locks = Vec::new();
        let mut released = Vec::new();
        let mut served = Vec::new();
        for shard_id in shards {
            locks.push(self.locks.exclusive(shard_id).await);
            let serving = self.serving.lock().unwrap().remove(&shard_id);
            let row = self.lookup.local().shard(shard_id);
            let epoch = match serving {
                Some(epoch) => epoch,
                None if row.node_id == own => row.epoch,
                None => continue,
            };

            if serving.is_some() {
                served.push((shard_id, epoch));
            }
            released.push(ShardRow {
                shard_id,
                node_id: own,
                epoch,
            });
        }

        let ids: Vec<u64> = released.iter().map(|row| row.shard_id).collect();
        if let Err(error) = self.client.release(&ids).await {
            self.serving.lock().unwrap().extend(served);
            tracing::warn!(%error, "shards not released");
            return;
        }

        match self.assign(&released, None).await {
            Ok(epochs) => {
                for (row, epoch) in released.iter().zip(epochs) {
                    if let Err(error) = epoch {
                        tracing::warn!(%error, shard_id = row.shard_id, "shard not freed");
                    }
                }
            }
            Err(error) => tracing::warn!(%error, "shards not freed"),
        }
    }

    async fn assign(
        &self,
        rows: &[ShardRow],
        node_id: Option<i32>,
    ) -> Result<Vec<Result<u64, MetadataError>>, ServiceError> {
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let assignments = rows.iter().map(|row| ShardAssignment {
            shard_id: row.shard_id,
            node_id,
            expected_epoch: row.epoch,
        });
        Ok(self.node.assign_shards(assignments.collect()).await?)
    }

    /// Uploads what the shard still has to write, then names its next
    /// holder, so that node needs nothing from this one. Returns whether
    /// this node was serving the shard.
    ///
    /// The shard leaves `serving` first, so no request starts on it while
    /// it is uploaded for the last time. When that upload fails the engine
    /// still serves the shard at the same epoch, and it goes back in.
    async fn release_to(&self, shard_id: u64, next: Option<i32>) -> Result<bool, ServiceError> {
        let _lock = self.locks.exclusive(shard_id).await;
        let Some(epoch) = self.serving.lock().unwrap().remove(&shard_id) else {
            return Ok(false);
        };

        if let Err(error) = self.client.release(&[shard_id]).await {
            self.serving.lock().unwrap().insert(shard_id, epoch);
            return Err(error.into());
        }
        self.node.assign_shard(shard_id, next, epoch).await?;
        Ok(true)
    }

    async fn adopt(&self, row: ShardRow) -> Result<u64, ServiceError> {
        let shard_id = row.shard_id;
        let own = Some(self.node.node_id());
        let epoch = match self.node.assign_shard(shard_id, own, row.epoch).await {
            Ok(epoch) => epoch,
            Err(MetadataError::ShardFenced { .. }) => {
                return Err(transferring(format!("shard {shard_id} changed hands")));
            }
            Err(error) => return Err(error.into()),
        };

        self.client.adopt(&[ShardEpoch { shard_id, epoch }]).await?;
        self.serving.lock().unwrap().insert(shard_id, epoch);
        Ok(epoch)
    }
}

fn not_owner(shard_id: u64, owner: i32) -> ServiceError {
    transferring(format!("shard {shard_id} is served by node {owner}"))
}

fn transferring(message: String) -> ServiceError {
    ServiceError::with_message(ErrorKind::Transferring, None, false, message)
}

/// The node that serves a shard: its holder unless that node is fenced or
/// gone, and for a free shard the node it is assigned to.
pub(crate) fn owner(
    nodes: &OrdMap<i32, NodeRow>,
    holder: Option<i32>,
    shard_id: u64,
) -> Option<i32> {
    match holder {
        Some(holder) => {
            let fenced = nodes.get(&holder).is_none_or(NodeRow::fenced);
            (!fenced).then_some(holder)
        }
        None => assigned(nodes, shard_id),
    }
}

/// The node a free shard goes to. Active nodes share the shards in
/// proportion to their slots, and every node works out the same answer
/// from the same nodes. It changes only when a node joins, leaves or
/// changes its slots.
pub(crate) fn assigned(nodes: &OrdMap<i32, NodeRow>, shard_id: u64) -> Option<i32> {
    let open = || nodes.values().filter(|node| node.assignable());
    let slots: u64 = open().map(|node| u64::from(node.slots)).sum();
    if slots == 0 {
        return None;
    }

    let mut slot = shard_id % slots;
    for node in open() {
        let own = u64::from(node.slots);
        if slot < own {
            return Some(node.node_id);
        }
        slot -= own;
    }
    None
}

#[cfg(test)]
pub(crate) mod tests {
    use picomq_metadata::Membership::{self, Active, Fenced, Joining};

    use super::*;

    pub(crate) fn node(node_id: i32, slots: u32, membership: Membership) -> (i32, NodeRow) {
        let row = NodeRow {
            node_id,
            epoch: 1,
            http_address: String::new(),
            slots,
            protocol_addresses: Default::default(),
            wal: String::new(),
            heartbeats: 0,
            membership,
        };
        (node_id, row)
    }

    #[test]
    fn a_joining_node_is_assigned_no_free_shard() {
        let nodes = OrdMap::from_iter([node(1, 1, Active), node(2, 1, Joining)]);

        for shard_id in 0..16 {
            assert_eq!(assigned(&nodes, shard_id), Some(1));
        }
    }

    fn shares(nodes: &OrdMap<i32, NodeRow>, shards: u64) -> HashMap<i32, u64> {
        let mut shares = HashMap::new();
        for shard_id in 0..shards {
            *shares
                .entry(assigned(nodes, shard_id).unwrap())
                .or_default() += 1;
        }
        shares
    }

    #[test]
    fn free_shards_are_shared_by_slots() {
        let nodes = OrdMap::from_iter([node(1, 1, Active), node(2, 3, Active)]);
        let shares = shares(&nodes, 4096);

        assert_eq!(shares, HashMap::from([(1, 1024), (2, 3072)]));
    }

    #[test]
    fn fenced_nodes_and_nodes_without_slots_get_no_shard() {
        let nodes = OrdMap::from_iter([node(1, 1, Fenced), node(2, 0, Active), node(3, 2, Active)]);
        assert_eq!(shares(&nodes, 256), HashMap::from([(3, 256)]));

        let nobody = OrdMap::from_iter([node(1, 1, Fenced), node(2, 0, Active)]);
        assert_eq!(assigned(&nobody, 7), None);
    }
}
