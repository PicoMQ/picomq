mod assign;
pub mod consumer;
mod offsets;
mod state;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Bound;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Instant;

use crate::log::Log;
use crate::page::{self, Page};
use crate::partition::Partition;
use crate::topics::Topics;
use crate::types::Location;
use crate::{
    ErrorKind, MetadataOwnershipService, OffsetToken, OwnershipService, S3StreamService,
    ServiceError,
};
use bytes::Bytes;
use picomq_auth::{Operation, Scope};
use picomq_common::name::canonical;
use picomq_core::record::LogRecord;
use picomq_core::topic::TopicId;
use picomq_metadata::MetadataNodeHandle;
use tokio::sync::{Mutex, oneshot};

pub type StreamName = Arc<str>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum GroupError {
    #[error("group coordinator is not available")]
    CoordinatorNotAvailable,
    #[error("this node is not the group coordinator")]
    NotCoordinator,
    #[error("illegal group generation")]
    IllegalGeneration,
    #[error("group members use inconsistent protocols")]
    InconsistentProtocol,
    #[error("unknown group member")]
    UnknownMember,
    #[error("group rebalance is in progress")]
    RebalanceInProgress,
    #[error("invalid group request")]
    InvalidRequest,
    #[error("group state could not be persisted")]
    Storage,
    #[error("group was not found")]
    GroupNotFound,
    #[error("group still has members")]
    NonEmpty,
    #[error("the member ID assigned by the coordinator is required")]
    MemberIdRequired,
    #[error("group capacity was exceeded")]
    CapacityExceeded,
    #[error("static group member was fenced")]
    FencedInstance,
    #[error("a newer request from the same member replaced this one")]
    Superseded,
    #[error("not authorized for this group")]
    Unauthorized,
}

pub use offsets::{CommittedOffset, OffsetCommit};
pub use state::GroupState;

use offsets::{OffsetTable, decode_into, encode_commits, encode_deletes, encode_snapshot};
use state::{
    Group, MAX_MEMBERS_PER_GROUP, MAX_PARTITIONS_PER_GROUP, MAX_STREAMS_PER_GROUP,
    MAX_SUBSCRIPTION_ENTRIES_PER_GROUP, Mode, Rebalance, Role, compatible, depart,
    evict_idle_groups, member_from_input, mode_of, new_member_id, settle, validate_group_id,
    validate_join,
};

const OFFSET_SNAPSHOT_INTERVAL: u64 = 64;

pub const DEFAULT_MAX_GROUPS: usize = 10_000;

#[derive(Debug, Clone)]
pub struct JoinProtocol {
    pub name: String,
    pub metadata: Bytes,
}

#[derive(Debug, Clone)]
pub enum Membership {
    Subscribed(Vec<String>),
    Client {
        protocol_type: String,
        protocols: Vec<JoinProtocol>,
    },
}

#[derive(Debug, Clone)]
pub struct JoinInput {
    pub group_id: String,
    pub member_id: String,
    pub instance_id: Option<String>,
    pub client_id: String,
    pub client_host: String,
    pub membership: Membership,
    pub session_timeout_ms: i32,
    pub rebalance_timeout_ms: i32,
    pub require_known_member_id: bool,
}

#[derive(Debug, Clone)]
pub struct JoinMember {
    pub member_id: String,
    pub instance_id: Option<String>,
    pub metadata: Bytes,
}

#[derive(Debug, Clone)]
pub enum Joined {
    Subscribed {
        assignment: Vec<String>,
        members: Vec<String>,
    },
    Client {
        protocol_type: String,
        protocol_name: String,
        leader: String,
        members: Vec<JoinMember>,
    },
}

#[derive(Debug, Clone)]
pub struct JoinOutcome {
    pub generation: i32,
    pub member_id: String,
    pub result: Result<Joined, GroupError>,
}

impl JoinOutcome {
    pub(crate) fn error(error: GroupError, member_id: String) -> Self {
        Self {
            generation: -1,
            member_id,
            result: Err(error),
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct MemberFence<'a> {
    pub generation: i32,
    pub member_id: &'a str,
    pub instance_id: Option<&'a str>,
}

#[derive(Debug, Clone)]
pub struct SyncInput {
    pub group_id: String,
    pub generation: i32,
    pub member_id: String,
    pub instance_id: Option<String>,
    pub assignments: Vec<(String, Bytes)>,
}

#[derive(Debug, Clone)]
pub struct SyncOutcome {
    pub protocol_type: String,
    pub protocol_name: String,
    pub assignment: Bytes,
}

#[derive(Debug, Clone)]
pub enum MemberRole {
    Subscribed {
        subscription: Vec<String>,
        assignment: Vec<String>,
    },
    Client {
        metadata: Bytes,
        assignment: Bytes,
        partitions: Option<Vec<(String, Vec<i32>)>>,
    },
}

#[derive(Debug, Clone)]
pub struct MemberDescription {
    pub member_id: String,
    pub instance_id: Option<String>,
    pub client_id: String,
    pub client_host: String,
    pub role: MemberRole,
}

#[derive(Debug, Clone)]
pub struct GroupDescription {
    pub group_id: String,
    pub state: GroupState,
    pub generation: i32,
    pub protocol_type: String,
    pub protocol_name: String,
    pub members: Vec<MemberDescription>,
}

#[derive(Debug, Clone)]
pub struct ListedGroup {
    pub group_id: String,
    pub state: GroupState,
    pub protocol_type: String,
    pub protocol_name: String,
    pub generation: i32,
    pub members: usize,
}

pub struct GroupCoordinator {
    node_id: i32,
    max_groups: usize,
    service: Arc<S3StreamService>,
    topics: Arc<Topics>,
    ownership: Arc<MetadataOwnershipService>,
    metadata: MetadataNodeHandle,
    groups: StdMutex<HashMap<String, Arc<Mutex<Group>>>>,
}

impl GroupCoordinator {
    pub fn new(
        node_id: i32,
        max_groups: usize,
        service: Arc<S3StreamService>,
        topics: Arc<Topics>,
        ownership: Arc<MetadataOwnershipService>,
        metadata: MetadataNodeHandle,
    ) -> Arc<Self> {
        Arc::new(Self {
            node_id,
            max_groups,
            service,
            topics,
            ownership,
            metadata,
            groups: StdMutex::new(HashMap::new()),
        })
    }

    pub fn log(group_id: &str) -> Log {
        Log::Group(group_id.to_owned())
    }

    pub async fn find_coordinator(
        &self,
        scope: Option<&Scope>,
        group_id: &str,
    ) -> Result<i32, GroupError> {
        authorize(scope, Operation::DescribeGroup, group_id)?;
        validate_group_id(group_id)?;
        let owner = self
            .ownership
            .owner_of(&Self::log(group_id))
            .await
            .map_err(|_| GroupError::CoordinatorNotAvailable)?;

        match owner.location {
            Location::Local => Ok(self.node_id),
            Location::Remote { node_id, .. } => Ok(node_id),
            Location::Unavailable => Err(GroupError::CoordinatorNotAvailable),
        }
    }

    pub async fn join(self: &Arc<Self>, scope: Option<&Scope>, input: JoinInput) -> JoinOutcome {
        if let Err(code) = authorize(scope, Operation::Consume, &input.group_id) {
            return JoinOutcome::error(code, input.member_id);
        }
        if let Err(code) = validate_join(&input) {
            return JoinOutcome::error(code, input.member_id);
        }
        let group = match self.local_group(&input.group_id, true).await {
            Ok(group) => group,
            Err(code) => return JoinOutcome::error(code, input.member_id),
        };

        let (receiver, schedule) = {
            let mut state = group.lock().await;
            let now = Instant::now();
            state.expire_members(now);
            state.last_activity = now;

            let mut member_id = input.member_id.clone();
            if member_id.is_empty()
                && let Some(instance_id) = input.instance_id.as_deref()
                && let Some((existing, _)) = state
                    .members
                    .iter()
                    .find(|(_, member)| member.instance_id.as_deref() == Some(instance_id))
            {
                member_id = existing.clone();
            }
            let is_new = member_id.is_empty();
            if is_new {
                if state.members.len() >= MAX_MEMBERS_PER_GROUP {
                    return JoinOutcome::error(GroupError::CapacityExceeded, String::new());
                }
                member_id = new_member_id(&input.client_id);
            } else if !state.members.contains_key(&member_id) {
                return JoinOutcome::error(GroupError::UnknownMember, member_id);
            }

            if let Some(mode) = &state.mode
                && !compatible(mode, &input.membership)
            {
                return JoinOutcome::error(GroupError::InconsistentProtocol, member_id);
            }
            if let Membership::Subscribed(subscription) = &input.membership {
                let previous = state
                    .members
                    .get(&member_id)
                    .and_then(|member| member.subscription())
                    .map_or(0, BTreeSet::len);
                let new_names = subscription
                    .iter()
                    .filter(|name| !state.names.contains(name))
                    .collect::<BTreeSet<_>>()
                    .len();
                if state.names.len() + new_names > MAX_STREAMS_PER_GROUP
                    || state.subscription_entries() - previous + subscription.len()
                        > MAX_SUBSCRIPTION_ENTRIES_PER_GROUP
                {
                    return JoinOutcome::error(GroupError::CapacityExceeded, member_id);
                }
            }

            if is_new {
                let member = member_from_input(&input, &mut state.names, now);
                state.members.insert(member_id.clone(), member);
                if input.require_known_member_id {
                    return JoinOutcome::error(GroupError::MemberIdRequired, member_id);
                }
            }

            if let Some(instance_id) = input.instance_id.as_deref() {
                let stale: Vec<String> = state
                    .members
                    .iter()
                    .filter(|(id, member)| {
                        *id != &member_id && member.instance_id.as_deref() == Some(instance_id)
                    })
                    .map(|(id, _)| id.clone())
                    .collect();
                for id in stale {
                    depart(&mut state, &id, GroupError::FencedInstance);
                }
            }

            if state.members[&member_id].instance_id != input.instance_id {
                return JoinOutcome::error(GroupError::FencedInstance, member_id);
            }
            if !is_new {
                let member = member_from_input(&input, &mut state.names, now);
                state.members.insert(member_id.clone(), member);
            }
            if state.mode.is_none() {
                state.mode = Some(mode_of(&input.membership));
            }

            let mut schedule = None;
            if state.rebalance.is_none() {
                state.phase = GroupState::PreparingRebalance;
                let id = state.next_rebalance_id;
                state.next_rebalance_id = state.next_rebalance_id.wrapping_add(1).max(1);
                let timeout = state
                    .members
                    .values()
                    .map(|member| member.rebalance_timeout)
                    .max()
                    .unwrap_or(std::time::Duration::from_secs(1));
                state.rebalance = Some(Rebalance {
                    id,
                    expected: state.members.keys().cloned().collect(),
                    joined: BTreeSet::new(),
                    waiters: BTreeMap::new(),
                });
                schedule = Some((id, now + timeout));
            }

            let (sender, receiver) = oneshot::channel();
            let rebalance = state.rebalance.as_mut().expect("rebalance initialized");
            rebalance.expected.insert(member_id.clone());
            rebalance.joined.insert(member_id.clone());
            if let Some(previous) = rebalance.waiters.insert(member_id.clone(), sender) {
                let _ = previous.send(JoinOutcome::error(GroupError::Superseded, member_id));
            }
            settle(&mut state);
            (receiver, schedule)
        };

        if let Some((id, deadline)) = schedule {
            let coordinator = Arc::clone(self);
            let group_id = input.group_id.clone();
            tokio::spawn(async move {
                coordinator.watch_rebalance(&group_id, id, deadline).await;
            });
        }
        receiver.await.expect("a pending join is always answered")
    }

    /// Completes a rebalance as soon as every surviving member has joined,
    /// waking at the earliest session expiry so a crashed consumer's
    /// replacement is not blocked for the full rebalance timeout.
    async fn watch_rebalance(&self, group_id: &str, rebalance_id: u64, deadline: Instant) {
        let group = {
            let groups = self.groups.lock().expect("group map lock");
            groups.get(group_id).cloned()
        };
        let Some(group) = group else {
            return;
        };
        loop {
            let wake = {
                let mut state = group.lock().await;
                let now = Instant::now();
                state.expire_members(now);
                let Some(rebalance) = state.rebalance.as_ref().filter(|r| r.id == rebalance_id)
                else {
                    return;
                };

                if now >= deadline {
                    let missing: Vec<String> = rebalance
                        .expected
                        .difference(&rebalance.joined)
                        .cloned()
                        .collect();
                    for id in missing {
                        depart(&mut state, &id, GroupError::UnknownMember);
                    }
                    settle(&mut state);
                    return;
                }

                rebalance
                    .expected
                    .difference(&rebalance.joined)
                    .filter_map(|id| state.members.get(id))
                    .map(|member| member.last_heartbeat + member.session_timeout)
                    .min()
                    .unwrap_or(deadline)
                    .min(deadline)
            };
            tokio::time::sleep_until(tokio::time::Instant::from_std(wake)).await;
        }
    }

    pub async fn sync(
        &self,
        scope: Option<&Scope>,
        input: SyncInput,
    ) -> Result<SyncOutcome, GroupError> {
        authorize(scope, Operation::Consume, &input.group_id)?;
        let group = self.local_group(&input.group_id, false).await?;
        let (receiver, timeout) = {
            let mut state = group.lock().await;
            state.expire_members(Instant::now());
            check_fence(
                &state,
                MemberFence {
                    generation: input.generation,
                    member_id: &input.member_id,
                    instance_id: input.instance_id.as_deref(),
                },
            )?;
            let Some(Mode::Client { leader, .. }) = &state.mode else {
                return Err(GroupError::InvalidRequest);
            };
            if state.phase == GroupState::PreparingRebalance {
                return Err(GroupError::RebalanceInProgress);
            }
            if state.phase == GroupState::Stable {
                return Ok(sync_outcome(&state, &input.member_id));
            }

            // The leader's sync distributes assignments even when the list
            // is empty. Parking the leader would stall the whole group.
            if input.member_id == *leader {
                let assignments: BTreeMap<String, Bytes> = input.assignments.into_iter().collect();
                if assignments.keys().any(|id| !state.members.contains_key(id)) {
                    return Err(GroupError::UnknownMember);
                }
                let now = Instant::now();
                for (id, member) in &mut state.members {
                    member.last_heartbeat = now;
                    if let Role::Client { assignment, .. } = &mut member.role {
                        *assignment = assignments.get(id).cloned().unwrap_or_default();
                    }
                }
                state.phase = GroupState::Stable;
                let waiters = std::mem::take(&mut state.sync_waiters);
                for (id, sender) in waiters {
                    let _ = sender.send(Ok(sync_outcome(&state, &id)));
                }
                return Ok(sync_outcome(&state, &input.member_id));
            }
            let timeout = state.members[&input.member_id].rebalance_timeout;
            let (sender, receiver) = oneshot::channel();
            if let Some(previous) = state.sync_waiters.insert(input.member_id, sender) {
                let _ = previous.send(Err(GroupError::Superseded));
            }
            (receiver, timeout)
        };
        match tokio::time::timeout(timeout, receiver).await {
            Ok(answer) => answer.expect("a pending sync is always answered"),
            Err(_) => Err(GroupError::RebalanceInProgress),
        }
    }

    pub async fn assignment(
        &self,
        scope: Option<&Scope>,
        group_id: &str,
        fence: MemberFence<'_>,
    ) -> Result<Vec<String>, GroupError> {
        authorize(scope, Operation::Consume, group_id)?;
        let group = self.local_group(group_id, false).await?;
        let mut state = group.lock().await;
        state.expire_members(Instant::now());
        check_fence(&state, fence)?;
        if state.phase != GroupState::Stable {
            return Err(GroupError::RebalanceInProgress);
        }
        match &state.members[fence.member_id].role {
            Role::Subscribed { assignment, .. } => {
                Ok(assignment.iter().map(|s| s.to_string()).collect())
            }
            Role::Client { .. } => Err(GroupError::InvalidRequest),
        }
    }

    pub async fn heartbeat(
        &self,
        scope: Option<&Scope>,
        group_id: &str,
        fence: MemberFence<'_>,
    ) -> Result<(), GroupError> {
        authorize(scope, Operation::Consume, group_id)?;
        let group = self.local_group(group_id, false).await?;
        let mut state = group.lock().await;
        let now = Instant::now();
        state.expire_members(now);
        check_fence(&state, fence)?;
        state
            .members
            .get_mut(fence.member_id)
            .expect("fenced member exists")
            .last_heartbeat = now;
        if state.phase != GroupState::Stable {
            return Err(GroupError::RebalanceInProgress);
        }
        Ok(())
    }

    pub async fn leave(
        &self,
        scope: Option<&Scope>,
        group_id: &str,
        members: &[(String, Option<String>)],
    ) -> Result<Vec<Result<(), GroupError>>, GroupError> {
        authorize(scope, Operation::Consume, group_id)?;
        let group = match self.local_group(group_id, false).await {
            Ok(group) => group,
            Err(error) => return Ok(vec![Err(error); members.len()]),
        };
        let mut state = group.lock().await;
        let now = Instant::now();
        state.expire_members(now);
        state.last_activity = now;
        let mut results = Vec::with_capacity(members.len());
        let mut removed_any = false;
        for (member_id, instance_id) in members {
            let result = match state.members.get(member_id) {
                None => Err(GroupError::UnknownMember),
                Some(member) if member.instance_id != *instance_id => {
                    Err(GroupError::FencedInstance)
                }
                Some(_) => {
                    depart(&mut state, member_id, GroupError::UnknownMember);
                    removed_any = true;
                    Ok(())
                }
            };
            results.push(result);
        }
        if removed_any {
            settle(&mut state);
        }
        Ok(results)
    }

    pub async fn commit_offsets(
        &self,
        scope: Option<&Scope>,
        group_id: &str,
        fence: Option<MemberFence<'_>>,
        commits: &[OffsetCommit],
    ) -> Result<(), GroupError> {
        authorize(scope, Operation::Consume, group_id)?;
        let group = self.local_group(group_id, true).await?;
        let log = Self::log(group_id);
        let mut state = group.lock().await;
        let now = Instant::now();
        state.expire_members(now);
        state.last_activity = now;
        match fence {
            Some(fence) => {
                check_fence(&state, fence)?;
                if state.phase != GroupState::Stable {
                    return Err(GroupError::RebalanceInProgress);
                }
            }
            None if state.phase != GroupState::Empty => return Err(GroupError::UnknownMember),
            None => {}
        }
        if commits.is_empty() {
            return Ok(());
        }
        let new_partitions = commits
            .iter()
            .filter(|commit| !state.offsets.contains_key(&commit.partition))
            .map(|commit| commit.partition)
            .collect::<BTreeSet<_>>()
            .len();
        if state.offsets.len() + new_partitions > MAX_PARTITIONS_PER_GROUP {
            return Err(GroupError::CapacityExceeded);
        }

        self.record(&log, encode_commits(commits)).await?;
        for commit in commits {
            state.offsets.insert(commit.partition, commit.value.clone());
        }
        self.recorded(&log, &mut state).await;

        Ok(())
    }

    pub async fn delete_offsets(
        &self,
        scope: Option<&Scope>,
        group_id: &str,
        partitions: &[Partition],
    ) -> Result<(), GroupError> {
        authorize(scope, Operation::DeleteGroup, group_id)?;
        let group = self.local_group(group_id, false).await?;
        let log = Self::log(group_id);
        let mut state = group.lock().await;
        state.last_activity = Instant::now();

        let committed: Vec<Partition> = partitions
            .iter()
            .filter(|partition| state.offsets.contains_key(partition))
            .copied()
            .collect();
        if committed.is_empty() {
            return Ok(());
        }

        self.record(&log, encode_deletes(&committed)).await?;
        for partition in &committed {
            state.offsets.remove(partition);
        }
        self.recorded(&log, &mut state).await;

        Ok(())
    }

    pub async fn delete(&self, scope: Option<&Scope>, group_id: &str) -> Result<(), GroupError> {
        authorize(scope, Operation::DeleteGroup, group_id)?;
        let group = self.local_group(group_id, false).await?;
        let mut state = group.lock().await;
        state.expire_members(Instant::now());
        if !state.members.is_empty() {
            return Err(GroupError::NonEmpty);
        }

        if let Err(error) = self.service.destroy_log(&Self::log(group_id)).await {
            tracing::warn!(%error, group_id, "group log not deleted");
        }
        self.groups.lock().expect("group map lock").remove(group_id);

        Ok(())
    }

    async fn record(&self, log: &Log, payload: Bytes) -> Result<(), GroupError> {
        self.service
            .append_records(log, vec![LogRecord::value(payload)])
            .await
            .map(|_| ())
            .map_err(|error| match error.kind {
                ErrorKind::NotFound | ErrorKind::Fenced => GroupError::NotCoordinator,
                ErrorKind::Durability => GroupError::Storage,
                _ => GroupError::InvalidRequest,
            })
    }

    async fn recorded(&self, log: &Log, state: &mut Group) {
        state.appends_since_snapshot += 1;
        if state.appends_since_snapshot >= OFFSET_SNAPSHOT_INTERVAL {
            self.snapshot_and_trim(log, state).await;
        }
    }

    async fn snapshot_and_trim(&self, log: &Log, state: &mut Group) {
        let mut deleted = BTreeSet::new();
        for partition in state.offsets.keys() {
            if !deleted.contains(&partition.topic)
                && matches!(self.topics.exists(&partition.topic).await, Ok(false))
            {
                deleted.insert(partition.topic);
            }
        }
        state
            .offsets
            .retain(|partition, _| !deleted.contains(&partition.topic));

        let Ok(appended) = self
            .service
            .append_records(log, vec![LogRecord::value(encode_snapshot(&state.offsets))])
            .await
        else {
            // Best effort: the delta already committed and the next commit
            // retries the snapshot.
            return;
        };
        let newest = appended.next_offset.record_offset().saturating_sub(1);
        if self.service.trim(log, newest).await.is_ok() {
            state.appends_since_snapshot = 0;
        }
    }

    pub async fn fetch_offsets(
        &self,
        scope: Option<&Scope>,
        group_id: &str,
        partitions: Option<&[Partition]>,
    ) -> Result<BTreeMap<Partition, CommittedOffset>, GroupError> {
        authorize(scope, Operation::DescribeGroup, group_id)?;
        let group = match self.local_group(group_id, false).await {
            Ok(group) => group,
            Err(GroupError::GroupNotFound) => return Ok(BTreeMap::new()),
            Err(error) => return Err(error),
        };
        let mut state = group.lock().await;
        state.last_activity = Instant::now();
        Ok(match partitions {
            Some(partitions) => partitions
                .iter()
                .filter_map(|partition| {
                    state
                        .offsets
                        .get(partition)
                        .map(|value| (*partition, value.clone()))
                })
                .collect(),
            None => state.offsets.clone(),
        })
    }

    pub async fn describe(
        &self,
        scope: Option<&Scope>,
        group_id: &str,
    ) -> Result<GroupDescription, GroupError> {
        authorize(scope, Operation::DescribeGroup, group_id)?;
        let group = self.local_group(group_id, false).await?;
        let mut state = group.lock().await;
        state.expire_members(Instant::now());
        let members = state
            .members
            .iter()
            .map(|(id, member)| member_description(id, member, &state))
            .collect();
        let protocol_name = state.protocol_name().to_owned();
        Ok(GroupDescription {
            group_id: group_id.to_owned(),
            state: state.phase,
            generation: state.generation,
            protocol_type: state.protocol_type().to_owned(),
            protocol_name,
            members,
        })
    }

    pub async fn list(
        &self,
        scope: Option<&Scope>,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Page<String, ()>, ServiceError> {
        let ids = Log::groups(
            self.metadata.lookup(),
            prefix,
            after,
            page::fetch_count(limit),
        )
        .await?;

        Ok(Page::scan(
            ids.into_iter().map(|id| (id, ())),
            limit,
            |id, _| authorize(scope, Operation::DescribeGroup, id).is_ok(),
        ))
    }

    pub async fn listed_groups(
        &self,
        scope: Option<&Scope>,
        group_ids: &[String],
    ) -> Vec<ListedGroup> {
        let mut listed = Vec::with_capacity(group_ids.len());
        for group_id in group_ids {
            if authorize(scope, Operation::DescribeGroup, group_id).is_err() {
                continue;
            }
            let loaded = self
                .groups
                .lock()
                .expect("group map lock")
                .get(group_id)
                .map(Arc::clone);
            let summary = match loaded {
                Some(group) => listed_group(group_id, &mut *group.lock().await),
                None => ListedGroup::unloaded(group_id),
            };
            listed.push(summary);
        }
        listed
    }

    pub async fn listed_group(
        &self,
        scope: Option<&Scope>,
        group_id: &str,
    ) -> Result<(ListedGroup, usize), GroupError> {
        authorize(scope, Operation::DescribeGroup, group_id)?;
        let group = self.local_group(group_id, false).await?;
        let mut state = group.lock().await;

        let committed = state.offsets.len();
        Ok((listed_group(group_id, &mut state), committed))
    }

    pub async fn members(
        &self,
        scope: Option<&Scope>,
        group_id: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Page<String, MemberDescription>, GroupError> {
        authorize(scope, Operation::DescribeGroup, group_id)?;
        let group = self.local_group(group_id, false).await?;
        let mut state = group.lock().await;
        state.expire_members(Instant::now());

        let from = after.map_or(Bound::Unbounded, |after| Bound::Excluded(after.to_owned()));
        let members = state
            .members
            .range::<String, _>((from, Bound::Unbounded))
            .map(|(id, member)| (id.clone(), member_description(id, member, &state)));
        Ok(Page::scan(members, limit, |_, _| true))
    }

    pub async fn fetch_offsets_after(
        &self,
        scope: Option<&Scope>,
        group_id: &str,
        topic: Option<TopicId>,
        after: Option<Partition>,
        count: usize,
    ) -> Result<Vec<(Partition, CommittedOffset)>, GroupError> {
        authorize(scope, Operation::DescribeGroup, group_id)?;
        let group = match self.local_group(group_id, false).await {
            Ok(group) => group,
            Err(GroupError::GroupNotFound) => return Ok(Vec::new()),
            Err(error) => return Err(error),
        };
        let state = group.lock().await;

        let from = match (after, topic) {
            (Some(after), _) => Bound::Excluded(after),
            (None, Some(topic)) => Bound::Included(Partition::new(topic, 0)),
            (None, None) => Bound::Unbounded,
        };
        Ok(state
            .offsets
            .range((from, Bound::Unbounded))
            .take_while(|(partition, _)| topic.is_none_or(|topic| partition.topic == topic))
            .take(count)
            .map(|(partition, offset)| (*partition, offset.clone()))
            .collect())
    }

    pub async fn subscribed_topics(
        &self,
        scope: Option<&Scope>,
        group_id: &str,
    ) -> Result<BTreeSet<String>, GroupError> {
        let described = self.describe(scope, group_id).await?;

        let mut subscribed = BTreeSet::new();
        for member in &described.members {
            match &member.role {
                MemberRole::Subscribed { subscription, .. } => {
                    subscribed.extend(subscription.iter().map(|name| canonical(name)));
                }
                MemberRole::Client { metadata, .. }
                    if described.protocol_type == consumer::PROTOCOL_TYPE =>
                {
                    let topics =
                        consumer::subscription(metadata).ok_or(GroupError::InvalidRequest)?;
                    subscribed.extend(topics.iter().map(|topic| canonical(topic)));
                }
                MemberRole::Client { .. } => return Err(GroupError::NonEmpty),
            }
        }

        Ok(subscribed)
    }

    pub async fn coordinated(&self, scope: Option<&Scope>) -> Vec<ListedGroup> {
        let groups: Vec<(String, Arc<Mutex<Group>>)> = {
            self.groups
                .lock()
                .expect("group map lock")
                .iter()
                .filter(|(id, _)| authorize(scope, Operation::DescribeGroup, id).is_ok())
                .map(|(id, group)| (id.clone(), Arc::clone(group)))
                .collect()
        };
        let mut listed = Vec::new();
        for (group_id, group) in groups {
            let listed_group = listed_group(&group_id, &mut *group.lock().await);
            if listed_group.members > 0 {
                listed.push(listed_group);
            }
        }
        listed.sort_by(|a, b| a.group_id.cmp(&b.group_id));
        listed
    }

    async fn local_group(
        &self,
        group_id: &str,
        create: bool,
    ) -> Result<Arc<Mutex<Group>>, GroupError> {
        validate_group_id(group_id)?;
        let log = Self::log(group_id);
        if create {
            self.service
                .create_group(group_id)
                .await
                .map_err(|_| GroupError::CoordinatorNotAvailable)?;
        } else if self
            .service
            .stream_id(&log)
            .await
            .map_err(|_| GroupError::CoordinatorNotAvailable)?
            .is_none()
        {
            return Err(GroupError::GroupNotFound);
        }
        let owner = self
            .ownership
            .owner_of(&log)
            .await
            .map_err(|_| GroupError::NotCoordinator)?;
        match owner.location {
            Location::Local if owner.stream_id.is_some() => {}
            Location::Unavailable => return Err(GroupError::CoordinatorNotAvailable),
            Location::Local | Location::Remote { .. } => return Err(GroupError::NotCoordinator),
        }
        let epoch = self
            .service
            .watermarks(&log)
            .await
            .map_err(|error| {
                tracing::warn!(group = group_id, %error, "group log could not be opened");
                GroupError::CoordinatorNotAvailable
            })?
            .epoch;

        let group = {
            let mut groups = self.groups.lock().expect("group map lock");
            if let Some(group) = groups.get(group_id) {
                Arc::clone(group)
            } else {
                evict_idle_groups(&mut groups, Instant::now(), self.max_groups);
                if groups.len() >= self.max_groups {
                    return Err(GroupError::CapacityExceeded);
                }
                let group = Arc::new(Mutex::new(Group::loaded(None, OffsetTable::new(), 0)));
                groups.insert(group_id.to_owned(), Arc::clone(&group));
                group
            }
        };
        let mut state = group.lock().await;
        if state.loaded_epoch != Some(epoch) {
            if let Some(loaded) = state.loaded_epoch {
                tracing::info!(
                    group = group_id,
                    from = loaded,
                    to = epoch,
                    members = state.members.len(),
                    "group log moved to a new epoch, reloading the group"
                );
            }
            let (offsets, replayed) = self.replay_offsets(&log).await?;
            state.unload();
            *state = Group::loaded(Some(epoch), offsets, replayed);
        }
        drop(state);
        Ok(group)
    }

    async fn replay_offsets(&self, log: &Log) -> Result<(OffsetTable, u64), GroupError> {
        let watermarks = self
            .service
            .watermarks(log)
            .await
            .map_err(|_| GroupError::NotCoordinator)?;
        let mut cursor = watermarks.log_start_offset;
        let mut offsets = OffsetTable::new();
        let mut replayed = 0u64;
        while cursor < watermarks.high_watermark {
            let read = self
                .service
                .read(
                    log,
                    OffsetToken::of_record_offset(cursor),
                    8 * 1024 * 1024,
                    1024,
                )
                .await
                .map_err(|_| GroupError::NotCoordinator)?;
            if read.records.is_empty() {
                break;
            }
            for record in read.records {
                decode_into(
                    record.record.value.as_deref().unwrap_or_default(),
                    &mut offsets,
                )
                .map_err(|_| GroupError::NotCoordinator)?;
                replayed += 1;
            }
            cursor = read.next_offset.record_offset();
        }
        Ok((offsets, replayed))
    }
}

impl ListedGroup {
    pub fn unloaded(group_id: &str) -> Self {
        Self {
            group_id: group_id.to_owned(),
            state: GroupState::Empty,
            protocol_type: String::new(),
            protocol_name: String::new(),
            generation: 0,
            members: 0,
        }
    }
}

fn listed_group(group_id: &str, state: &mut Group) -> ListedGroup {
    state.expire_members(Instant::now());
    ListedGroup {
        group_id: group_id.to_owned(),
        state: state.phase,
        protocol_type: state.protocol_type().to_owned(),
        protocol_name: state.protocol_name().to_owned(),
        generation: state.generation,
        members: state.members.len(),
    }
}

fn member_description(id: &str, member: &state::Member, group: &Group) -> MemberDescription {
    MemberDescription {
        member_id: id.to_owned(),
        instance_id: member.instance_id.clone(),
        client_id: member.client_id.clone(),
        client_host: member.client_host.clone(),
        role: match &member.role {
            Role::Subscribed {
                subscription,
                assignment,
            } => MemberRole::Subscribed {
                subscription: subscription.iter().map(|s| s.to_string()).collect(),
                assignment: assignment.iter().map(|s| s.to_string()).collect(),
            },
            Role::Client {
                protocols,
                assignment,
            } => MemberRole::Client {
                metadata: protocols
                    .iter()
                    .find(|protocol| protocol.name == group.protocol_name())
                    .map(|protocol| protocol.metadata.clone())
                    .unwrap_or_default(),
                assignment: assignment.clone(),
                partitions: (group.protocol_type() == consumer::PROTOCOL_TYPE)
                    .then(|| consumer::assignment(assignment))
                    .flatten(),
            },
        },
    }
}

fn check_fence(state: &Group, fence: MemberFence<'_>) -> Result<(), GroupError> {
    let Some(member) = state.members.get(fence.member_id) else {
        return Err(GroupError::UnknownMember);
    };
    if member.instance_id.as_deref() != fence.instance_id {
        return Err(GroupError::FencedInstance);
    }
    if state.generation != fence.generation {
        return Err(GroupError::IllegalGeneration);
    }
    Ok(())
}

fn sync_outcome(state: &Group, member_id: &str) -> SyncOutcome {
    SyncOutcome {
        protocol_type: state.protocol_type().to_owned(),
        protocol_name: state.protocol_name().to_owned(),
        assignment: match state.members.get(member_id).map(|m| &m.role) {
            Some(Role::Client { assignment, .. }) => assignment.clone(),
            _ => Bytes::new(),
        },
    }
}

fn authorize(scope: Option<&Scope>, op: Operation, group_id: &str) -> Result<(), GroupError> {
    match scope {
        Some(scope) if !scope.allows(op, Some(group_id)) => Err(GroupError::Unauthorized),
        _ => Ok(()),
    }
}
