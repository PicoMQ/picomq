use std::path::PathBuf;
use std::sync::Arc;

use picomq_metadata::{
    MetadataCommand, MetadataState, MetadataView, Registration, ViewPublisher, apply,
};
use s3stream::block::{BLOCK_SIZE, MemoryDevice, MemoryHost, RING_START};

pub(super) const CLUSTER: &str = "picomq";
pub(super) const ZONE: &str = "a";

pub(super) fn path(node_id: i32) -> PathBuf {
    PathBuf::from(format!("/dev/wal-{node_id}"))
}

pub(super) fn location(node_id: i32) -> String {
    format!("0@block://{}", path(node_id).display())
}

pub(super) fn devices(node_ids: &[i32]) -> Vec<(i32, Arc<MemoryDevice>)> {
    node_ids
        .iter()
        .map(|node_id| {
            let device = MemoryDevice::new(RING_START + 64 * BLOCK_SIZE);

            (*node_id, Arc::new(device))
        })
        .collect()
}

pub(super) fn host(id: u32, devices: &[(i32, Arc<MemoryDevice>)]) -> Arc<MemoryHost> {
    let host = MemoryHost::new(id);
    for (node_id, device) in devices {
        host.attach(path(*node_id), device.clone());
    }

    Arc::new(host)
}

pub(super) fn state(nodes: &[(i32, &str, &str)]) -> MetadataState {
    let mut state = MetadataState::new();
    for (node_id, wal, zone) in nodes {
        let registration = Registration {
            node_id: *node_id,
            node_epoch: 1,
            slots: 1,
            wal: (*wal).to_owned(),
            zone: (*zone).to_owned(),
            ..Default::default()
        };

        apply(&mut state, &MetadataCommand::RegisterNode(registration)).unwrap();
    }

    state
}

pub(super) fn views(nodes: &[(i32, &str, &str)]) -> Arc<ViewPublisher> {
    Arc::new(ViewPublisher::with_view(MetadataView {
        applied_index: nodes.len() as u64,
        state: state(nodes),
    }))
}
