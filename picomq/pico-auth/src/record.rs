//! Stored access-token record. It holds everything needed to authenticate
//! and authorize except the secret.

use crate::scope::Scope;
use crate::token::Verifier;

/// Server-side token record. Never contains the secret.
#[derive(Clone, PartialEq, Eq)]
pub struct TokenRecord {
    pub id: String,
    pub verifier: Verifier,
    pub scope: Scope,
    /// Creation time in unix milliseconds.
    pub created_at_ms: i64,
    /// Id of the issuing token. Empty for bootstrap.
    pub issued_by: String,
}

impl std::fmt::Debug for TokenRecord {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TokenRecord")
            .field("id", &self.id)
            .field("verifier", &self.verifier)
            .field("scope", &self.scope)
            .field("created_at_ms", &self.created_at_ms)
            .field("issued_by", &self.issued_by)
            .finish()
    }
}
