use crate::error::SqlError;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Int,
    OptionalInt,
    Flag,
    Blob,
    Text,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Value {
    Null,
    Int(i64),
    Flag(bool),
    Blob(Vec<u8>),
    Text(String),
}

#[derive(Debug)]
pub(crate) struct Row(Vec<Value>);

impl Row {
    pub(crate) fn new(values: Vec<Value>) -> Self {
        Self(values)
    }

    pub(crate) fn int(&self, index: usize) -> Result<i64, SqlError> {
        match self.0.get(index) {
            Some(Value::Int(value)) => Ok(*value),
            _ => Err(SqlError::Column(index)),
        }
    }

    pub(crate) fn unsigned(&self, index: usize) -> Result<u64, SqlError> {
        u64::try_from(self.int(index)?).map_err(|_| SqlError::OutOfRange(index))
    }

    pub(crate) fn int32(&self, index: usize) -> Result<i32, SqlError> {
        i32::try_from(self.int(index)?).map_err(|_| SqlError::OutOfRange(index))
    }

    pub(crate) fn optional_int32(&self, index: usize) -> Result<Option<i32>, SqlError> {
        match self.0.get(index) {
            Some(Value::Null) => Ok(None),
            Some(Value::Int(value)) => i32::try_from(*value)
                .map(Some)
                .map_err(|_| SqlError::OutOfRange(index)),
            _ => Err(SqlError::Column(index)),
        }
    }

    pub(crate) fn flag(&self, index: usize) -> Result<bool, SqlError> {
        match self.0.get(index) {
            Some(Value::Flag(value)) => Ok(*value),
            _ => Err(SqlError::Column(index)),
        }
    }

    pub(crate) fn blob(&self, index: usize) -> Result<&[u8], SqlError> {
        match self.0.get(index) {
            Some(Value::Blob(value)) => Ok(value),
            _ => Err(SqlError::Column(index)),
        }
    }

    pub(crate) fn text(&self, index: usize) -> Result<&str, SqlError> {
        match self.0.get(index) {
            Some(Value::Text(value)) => Ok(value),
            _ => Err(SqlError::Column(index)),
        }
    }
}

pub(crate) fn unsigned(value: u64) -> Result<Value, SqlError> {
    i64::try_from(value)
        .map(Value::Int)
        .map_err(|_| SqlError::Unstorable("an unsigned value above i64::MAX"))
}
