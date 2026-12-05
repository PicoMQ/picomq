use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use picomq_metadata::{
    MetadataCommand, MetadataResult, MetadataState, MetadataView, Proposer, Registration,
    ViewPublisher, apply,
};
use s3stream::block::{BLOCK_SIZE, MemoryDevice, MemoryHost, RING_START};
use s3stream::{FailoverRequest, StreamRecordBatch};

pub const CLUSTER: &str = "picomq";
pub const ZONE: &str = "a";

pub fn path(node_id: i32) -> PathBuf {
    PathBuf::from(format!("/dev/wal-{node_id}"))
}

pub fn location(node_id: i32) -> String {
    format!("0@block://{}", path(node_id).display())
}

pub fn record(base_offset: u64) -> StreamRecordBatch {
    StreamRecordBatch::new(9, 1, base_offset, 1, Bytes::from_static(b"payload"))
}

pub fn takeover(fenced: Proposer, location: &str) -> FailoverRequest {
    FailoverRequest {
        node_id: fenced.node_id as u32,
        node_epoch: fenced.node_epoch as u64,
        wal_config: location.to_owned(),
    }
}

pub fn node(node_id: i32, wal: &str, zone: &str) -> Registration {
    Registration {
        node_id,
        node_epoch: 1,
        slots: 1,
        wal: wal.to_owned(),
        zone: zone.to_owned(),
        ..Default::default()
    }
}

pub fn register(state: &mut MetadataState, registration: Registration) -> Proposer {
    let node_id = registration.node_id;

    match apply(state, &MetadataCommand::RegisterNode(registration)).unwrap() {
        MetadataResult::Id(epoch) => Proposer::new(node_id, epoch as i64),
        other => panic!("unexpected result {other:?}"),
    }
}

pub fn fence(state: &mut MetadataState, proposer: Proposer) {
    let fence = MetadataCommand::FenceNode {
        proposer,
        node_id: proposer.node_id,
        node_epoch: proposer.node_epoch,
        heartbeats: 0,
    };

    apply(state, &fence).unwrap();
}

pub fn heartbeat(state: &mut MetadataState, proposer: Proposer, count: u64) {
    for _ in 0..count {
        apply(state, &MetadataCommand::Heartbeat { proposer }).unwrap();
    }
}

pub fn open_stream(state: &mut MetadataState, proposer: Proposer) {
    let created = apply(state, &MetadataCommand::CreateStream { proposer }).unwrap();
    let MetadataResult::Id(stream_id) = created else {
        panic!("unexpected result {created:?}");
    };
    let open = MetadataCommand::OpenStream {
        proposer,
        stream_id,
        epoch: 0,
    };

    apply(state, &open).unwrap();
}

pub fn state(nodes: &[(i32, &str, &str)]) -> MetadataState {
    let mut state = MetadataState::new();
    for (node_id, wal, zone) in nodes {
        register(&mut state, node(*node_id, wal, zone));
    }

    state
}

pub fn views(nodes: &[(i32, &str, &str)]) -> Arc<ViewPublisher> {
    Arc::new(ViewPublisher::with_view(MetadataView {
        applied_index: nodes.len() as u64,
        state: state(nodes),
    }))
}

#[derive(Default)]
pub struct ZoneHosts {
    hosts: Mutex<HashMap<i32, Arc<MemoryHost>>>,
    devices: Mutex<HashMap<i32, Arc<MemoryDevice>>>,
}

impl ZoneHosts {
    pub fn new(node_ids: &[i32]) -> Self {
        let zone = Self::default();
        for node_id in node_ids {
            zone.attach_new_device(*node_id);
        }

        zone
    }

    pub fn host(&self, node_id: i32) -> Arc<MemoryHost> {
        let mut hosts = self.hosts.lock().unwrap();
        let host = hosts.entry(node_id).or_insert_with(|| {
            let host = MemoryHost::new(node_id as u32);
            for (owner, device) in self.devices.lock().unwrap().iter() {
                host.attach(path(*owner), device.clone());
            }

            Arc::new(host)
        });

        host.clone()
    }

    pub fn device(&self, node_id: i32) -> Arc<MemoryDevice> {
        self.devices.lock().unwrap()[&node_id].clone()
    }

    pub fn attach_new_device(&self, node_id: i32) {
        let device = Arc::new(MemoryDevice::new(RING_START + 256 * BLOCK_SIZE));
        for host in self.hosts.lock().unwrap().values() {
            host.attach(path(node_id), device.clone());
        }

        self.devices.lock().unwrap().insert(node_id, device);
    }
}
