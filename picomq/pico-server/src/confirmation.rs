use std::sync::Arc;

use s3stream::Stream;

use crate::error::ServiceError;

pub(crate) struct Confirmation {
    stream: Arc<dyn Stream>,
    offset: u64,
}

impl Confirmation {
    pub(crate) fn of(stream: &Arc<dyn Stream>) -> Self {
        Self {
            stream: stream.clone(),
            offset: stream.next_offset(),
        }
    }

    pub(crate) async fn wait(&self) -> Result<(), ServiceError> {
        self.stream
            .confirmed(self.offset)
            .await
            .map_err(ServiceError::durability)
    }
}
