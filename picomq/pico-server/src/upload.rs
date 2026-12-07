use std::sync::Arc;

use s3stream::Stream;

use crate::error::ServiceError;

pub(crate) struct Upload(Option<Arc<dyn Stream>>);

impl Upload {
    pub(crate) fn none() -> Self {
        Self(None)
    }

    pub(crate) fn of(stream: &Arc<dyn Stream>) -> Self {
        Self(Some(stream.clone()))
    }

    pub(crate) async fn wait(&self) -> Result<(), ServiceError> {
        match &self.0 {
            Some(stream) => stream
                .force_upload()
                .await
                .map_err(ServiceError::durability),
            None => Ok(()),
        }
    }
}
