//! Local capability-scoped immutable metadata cache. Never an external data authority.
use crate::postgres_import::ValidatedImport;
use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, Instant},
};

pub const IMPORT_BODY_LIMIT: usize = 4 * 1024 * 1024;
const SCOPE_BYTES: usize = 16 * 1024 * 1024;
const MAX_SCOPES: usize = 16;
const MAX_VERSIONS: usize = 8;
const RETENTION: Duration = Duration::from_secs(3600);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScopeError {
    Unauthorized,
    Capacity,
    TooLarge,
    ImmutableVersion,
    UnknownVersion,
}
impl ScopeError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Unauthorized => "session_expired",
            Self::Capacity => "catalog_capacity",
            Self::TooLarge => "catalog_size_limit",
            Self::ImmutableVersion => "immutable_version",
            Self::UnknownVersion => "unknown_dataset",
        }
    }
}
struct Scope {
    id: String,
    created: Instant,
    bytes: usize,
    versions: BTreeMap<String, Arc<ValidatedImport>>,
}
#[derive(Default)]
pub struct SessionCatalogs {
    scopes: BTreeMap<String, Scope>,
}
impl SessionCatalogs {
    /// The HTTP owner must generate `secret` from 32 CSPRNG bytes. Tokens are never
    /// accepted from user-selected IDs or written into metadata/history contexts.
    pub fn create(
        &mut self,
        secret: String,
        public_id: String,
        now: Instant,
    ) -> Result<(), ScopeError> {
        self.expire(now);
        if secret.len() != 64
            || !secret.bytes().all(|byte| byte.is_ascii_hexdigit())
            || self.scopes.contains_key(&secret)
        {
            return Err(ScopeError::Unauthorized);
        }
        if self.scopes.len() >= MAX_SCOPES {
            return Err(ScopeError::Capacity);
        }
        self.scopes.insert(
            secret,
            Scope {
                id: public_id,
                created: now,
                bytes: 0,
                versions: BTreeMap::new(),
            },
        );
        Ok(())
    }
    pub fn scope_id(&mut self, secret: &str, now: Instant) -> Result<String, ScopeError> {
        self.expire(now);
        Ok(self
            .scopes
            .get(secret)
            .ok_or(ScopeError::Unauthorized)?
            .id
            .clone())
    }
    pub fn list(
        &mut self,
        secret: &str,
        now: Instant,
    ) -> Result<Vec<Arc<ValidatedImport>>, ScopeError> {
        self.expire(now);
        Ok(self
            .scopes
            .get(secret)
            .ok_or(ScopeError::Unauthorized)?
            .versions
            .values()
            .cloned()
            .collect())
    }
    pub fn get(
        &mut self,
        secret: &str,
        version: &str,
        now: Instant,
    ) -> Result<Arc<ValidatedImport>, ScopeError> {
        self.expire(now);
        self.scopes
            .get(secret)
            .ok_or(ScopeError::Unauthorized)?
            .versions
            .get(version)
            .cloned()
            .ok_or(ScopeError::UnknownVersion)
    }
    /// Only a completely validated artifact is admitted. One atomic insertion
    /// publishes readiness; failures never expose a staged or partially built version.
    pub fn publish(
        &mut self,
        secret: &str,
        ready: ValidatedImport,
        now: Instant,
    ) -> Result<Arc<ValidatedImport>, ScopeError> {
        let bytes = serde_json::to_vec(&ready.bundle)
            .map_err(|_| ScopeError::TooLarge)?
            .len()
            .checked_add(
                serde_json::to_vec(&ready.snapshot)
                    .map_err(|_| ScopeError::TooLarge)?
                    .len(),
            )
            .ok_or(ScopeError::TooLarge)?;
        if bytes > SCOPE_BYTES {
            return Err(ScopeError::TooLarge);
        }
        self.expire(now);
        let scope = self
            .scopes
            .get_mut(secret)
            .ok_or(ScopeError::Unauthorized)?;
        if scope.versions.contains_key(&ready.snapshot.version) {
            return Err(ScopeError::ImmutableVersion);
        }
        if scope.versions.len() >= MAX_VERSIONS
            || scope
                .bytes
                .checked_add(bytes)
                .is_none_or(|bytes| bytes > SCOPE_BYTES)
        {
            return Err(ScopeError::Capacity);
        }
        let version = ready.snapshot.version.clone();
        let ready = Arc::new(ready);
        scope.versions.insert(version, ready.clone());
        scope.bytes += bytes;
        Ok(ready)
    }
    /// Eager retention cleanup for the HTTP owner's periodic maintenance task.
    pub fn purge_expired(&mut self, now: Instant) {
        self.expire(now);
    }
    fn expire(&mut self, now: Instant) {
        self.scopes
            .retain(|_, scope| now.saturating_duration_since(scope.created) < RETENTION);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn ready(version: &str) -> ValidatedImport {
        let bundle =
            serde_json::from_str(include_str!("../tests/fixtures/synthetic-pg-export.json"))
                .unwrap();
        crate::postgres_import::validate_bundle(bundle, version.into()).unwrap()
    }
    #[test]
    fn private_versions_are_owner_scoped_and_never_overwritten() {
        let now = Instant::now();
        let a = "a".repeat(64);
        let b = "b".repeat(64);
        let mut store = SessionCatalogs::default();
        store.create(a.clone(), "owner-a".into(), now).unwrap();
        store.create(b.clone(), "owner-b".into(), now).unwrap();
        let original = store.publish(&a, ready("version-1"), now).unwrap();
        assert!(matches!(
            store.get(&b, "version-1", now),
            Err(ScopeError::UnknownVersion)
        ));
        assert!(store.list(&b, now).unwrap().is_empty());
        assert!(matches!(
            store.publish(&a, ready("version-1"), now),
            Err(ScopeError::ImmutableVersion)
        ));
        assert!(Arc::ptr_eq(
            &original,
            &store.get(&a, "version-1", now).unwrap()
        ));
    }
    #[test]
    fn idle_expired_metadata_is_purged_without_a_client_access() {
        let now = Instant::now();
        let token = "d".repeat(64);
        let mut store = SessionCatalogs::default();
        store.create(token.clone(), "owner".into(), now).unwrap();
        store.publish(&token, ready("v1"), now).unwrap();
        store.purge_expired(now + RETENTION);
        assert!(store.scopes.is_empty());
    }
    #[test]
    fn expiry_and_capacity_never_publish_a_partial_or_fallback_version() {
        let now = Instant::now();
        let token = "c".repeat(64);
        let mut store = SessionCatalogs::default();
        store.create(token.clone(), "owner".into(), now).unwrap();
        for index in 0..MAX_VERSIONS {
            store
                .publish(&token, ready(&format!("v{index}")), now)
                .unwrap();
        }
        assert!(matches!(
            store.publish(&token, ready("overflow"), now),
            Err(ScopeError::Capacity)
        ));
        assert_eq!(store.list(&token, now).unwrap().len(), MAX_VERSIONS);
        assert!(matches!(
            store.get(&token, "v0", now + RETENTION),
            Err(ScopeError::Unauthorized)
        ));
        assert!(store.scopes.is_empty());
        assert!(matches!(
            store.create("weak".into(), "owner".into(), now),
            Err(ScopeError::Unauthorized)
        ));
    }
}
