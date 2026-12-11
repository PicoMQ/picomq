use serde_json::Value as Json;

use crate::error::SqlError;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Int,
    OptionalInt,
    Flag,
    Blob,
    Text,
    OptionalText,
    Json,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Value {
    Null(Kind),
    Int(i64),
    Flag(bool),
    Blob(Vec<u8>),
    Text(String),
    Json(Json),
    Array(Kind, Vec<Value>),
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

    pub(crate) fn optional_int(&self, index: usize) -> Result<Option<i64>, SqlError> {
        match self.0.get(index) {
            Some(Value::Null(_)) => Ok(None),
            Some(Value::Int(value)) => Ok(Some(*value)),
            _ => Err(SqlError::Column(index)),
        }
    }

    pub(crate) fn optional_unsigned(&self, index: usize) -> Result<Option<u64>, SqlError> {
        self.optional_int(index)?
            .map(|value| u64::try_from(value).map_err(|_| SqlError::OutOfRange(index)))
            .transpose()
    }

    pub(crate) fn optional_text(&self, index: usize) -> Result<Option<&str>, SqlError> {
        match self.0.get(index) {
            Some(Value::Null(_)) => Ok(None),
            Some(Value::Text(value)) => Ok(Some(value)),
            _ => Err(SqlError::Column(index)),
        }
    }

    pub(crate) fn json(&self, index: usize) -> Result<&Json, SqlError> {
        match self.0.get(index) {
            Some(Value::Json(value)) => Ok(value),
            _ => Err(SqlError::Column(index)),
        }
    }

    pub(crate) fn optional_int32(&self, index: usize) -> Result<Option<i32>, SqlError> {
        match self.0.get(index) {
            Some(Value::Null(_)) => Ok(None),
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

pub(crate) fn optional_unsigned(value: Option<u64>) -> Result<Value, SqlError> {
    value.map_or(Ok(Value::Null(Kind::OptionalInt)), unsigned)
}

pub(crate) fn optional_int(value: Option<i64>) -> Value {
    value.map_or(Value::Null(Kind::OptionalInt), Value::Int)
}

pub(crate) fn optional_text(value: Option<&str>) -> Value {
    value.map_or(Value::Null(Kind::OptionalText), |text| {
        Value::Text(text.to_owned())
    })
}

pub(crate) fn unsigned(value: u64) -> Result<Value, SqlError> {
    i64::try_from(value)
        .map(Value::Int)
        .map_err(|_| SqlError::Unstorable("an unsigned value above i64::MAX"))
}
