//! Watch Cache / Multiplexer
//!
//! Maintains a single etcd watch per resource prefix and fans out events
//! to all subscribed client watches. This avoids creating N etcd watches
//! for N clients, which overwhelms etcd and exhausts HTTP/2 stream limits.

use axum::{
    http::{header, HeaderValue},
    response::{IntoResponse, Response},
};
use rusternetes_storage::StorageBackend;
use rusternetes_storage::{Storage, WatchEvent, WatchStream};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use tokio::sync::{broadcast, watch, RwLock};
use tracing::{debug, error, info};

/// Default number of events retained in the history ring buffer per prefix,
/// for storage backends that cannot replay from a revision themselves.
///
/// Worst case memory is roughly `capacity × object size × active prefixes`
/// (500 × ~3KB × 26 ≈ 40MB for typical objects), and each entry holds the full
/// object JSON, so large Secrets/ConfigMaps can push this much higher.
pub const DEFAULT_HISTORY_CAPACITY: usize = 500;

/// History capacity used when the caller does not choose one explicitly.
///
/// Backends whose `watch_from_revision` replays from a durable revision log
/// (etcd, SQLite/Redis via rhino, redb) serve resumed watches themselves, so
/// the API server keeps no history of its own (capacity 0). Only backends
/// without replay (the in-memory test backend) keep a buffer.
pub fn default_history_capacity(storage: &StorageBackend) -> usize {
    if storage.replays_from_revision() {
        0
    } else {
        DEFAULT_HISTORY_CAPACITY
    }
}

/// A cached watch event with metadata
#[derive(Debug, Clone)]
pub struct CachedWatchEvent {
    pub event: WatchEventData,
    pub revision: i64,
}

/// The event data (simplified from WatchEvent).
/// Uses Arc<String> for value JSON to avoid cloning large JSON strings
/// across multiple broadcast subscribers and the history buffer.
#[derive(Debug, Clone)]
pub enum WatchEventData {
    Added(String, Arc<String>),    // key, value JSON
    Modified(String, Arc<String>), // key, value JSON
    Deleted(String, Arc<String>),  // key, previous value JSON
}

#[derive(Clone)]
struct PrefixWatch {
    events: broadcast::Sender<CachedWatchEvent>,
    started: watch::Receiver<bool>,
}

/// WatchCache manages shared watch streams for resource prefixes.
/// Instead of one etcd watch per client, we have one per prefix.
pub struct WatchCache {
    watchers: Arc<RwLock<HashMap<String, PrefixWatch>>>,
    storage: Arc<StorageBackend>,
    /// Ring buffer of recent events per prefix for history replay
    history: Arc<RwLock<HashMap<String, VecDeque<CachedWatchEvent>>>>,
    /// Max events kept per prefix in `history`; 0 disables history entirely.
    history_capacity: usize,
}

impl WatchCache {
    pub fn new(storage: Arc<StorageBackend>) -> Self {
        let capacity = default_history_capacity(&storage);
        Self::with_history_capacity(storage, capacity)
    }

    /// Create a cache that retains up to `history_capacity` events per prefix.
    /// Zero disables history: resumed watches are served only by storage and
    /// a revision storage cannot replay is answered with `410 Gone`.
    pub fn with_history_capacity(storage: Arc<StorageBackend>, history_capacity: usize) -> Self {
        Self {
            watchers: Arc::new(RwLock::new(HashMap::new())),
            storage,
            history: Arc::new(RwLock::new(HashMap::new())),
            history_capacity,
        }
    }

    /// Configured history capacity, for tests of the wiring that sets it.
    #[cfg(test)]
    pub(crate) fn history_capacity(&self) -> usize {
        self.history_capacity
    }

    /// Fallback for a resumed watch whose replay storage could not start.
    ///
    /// Serves from the history buffer when it covers `since_revision`.
    /// Otherwise returns the response to send: `410 Gone` when storage said the
    /// revision is compacted (clients relist), or `429 Retry-After` for other
    /// storage errors such as a revision that is not available yet.
    pub(crate) async fn replay_fallback(
        &self,
        prefix: &str,
        since_revision: i64,
        cause: &rusternetes_common::Error,
    ) -> std::result::Result<WatchStream, Response> {
        debug!(
            "Storage could not replay {} from revision {}: {}",
            prefix, since_revision, cause
        );
        if let Some((history, rx)) = self.subscribe_from(prefix, since_revision).await {
            return Ok(broadcast_to_stream_with_history(history, rx));
        }
        Err(match cause {
            rusternetes_common::Error::Gone(msg) => {
                rusternetes_common::Error::Gone(msg.clone()).into_response()
            }
            _ => Self::retry_response(since_revision),
        })
    }

    /// The request can use a direct storage read or storage-backed watch, but
    /// neither can yet satisfy a resourceVersion ahead of storage itself.
    pub(crate) async fn retry_after_for_future_revision(
        &self,
        requested: Option<&str>,
    ) -> rusternetes_common::Result<Option<Response>> {
        let Some(requested) = requested.filter(|rv| !rv.is_empty()) else {
            return Ok(None);
        };

        let revision = requested
            .parse::<i64>()
            .ok()
            .filter(|rv| *rv >= 0)
            .ok_or_else(|| {
                rusternetes_common::Error::BadRequest(format!(
                    "invalid resourceVersion: {requested}"
                ))
            })?;

        if revision == 0 || self.storage.current_revision().await? >= revision {
            return Ok(None);
        }

        Ok(Some(Self::retry_response(revision)))
    }

    pub(crate) fn retry_response(revision: i64) -> Response {
        let mut response = rusternetes_common::Error::TooManyRequests(format!(
            "resourceVersion {revision} is not available yet",
        ))
        .into_response();
        response
            .headers_mut()
            .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
        response
    }

    /// Subscribe to watch events for a resource prefix.
    /// Returns a broadcast receiver that will receive all events for this prefix.
    /// If no etcd watch exists for this prefix, one is started.
    pub async fn subscribe(&self, prefix: &str) -> broadcast::Receiver<CachedWatchEvent> {
        let existing = self.watchers.read().await.get(prefix).cloned();

        let (rx, mut started) = if let Some(watcher) = existing {
            (watcher.events.subscribe(), watcher.started)
        } else {
            let mut watchers = self.watchers.write().await;
            if let Some(watcher) = watchers.get(prefix) {
                (watcher.events.subscribe(), watcher.started.clone())
            } else {
                let (events, rx) = broadcast::channel(1000);
                let (mark_started, started) = watch::channel(false);
                watchers.insert(
                    prefix.to_owned(),
                    PrefixWatch {
                        events: events.clone(),
                        started: started.clone(),
                    },
                );
                self.spawn_watch(prefix, events, mark_started);
                (rx, started)
            }
        };

        // Register the client before the underlying watch can deliver events,
        // but don't return the first client response until storage has subscribed.
        let _ =
            tokio::time::timeout(std::time::Duration::from_secs(5), started.wait_for(|v| *v)).await;
        rx
    }

    fn spawn_watch(
        &self,
        prefix: &str,
        events: broadcast::Sender<CachedWatchEvent>,
        started: watch::Sender<bool>,
    ) {
        let storage = self.storage.clone();
        let prefix_owned = prefix.to_string();
        let history_ref = self.history.clone();
        let history_capacity = self.history_capacity;
        let watchers_ref = self.watchers.clone();
        // Namespaced prefixes look like `/registry/<kind>/<namespace>/` (>= 4 slashes).
        // Ephemeral test namespaces are deleted after each test; reaping idle
        // namespaced watches prevents unbounded etcd gRPC stream + history growth.
        let is_namespaced_prefix = prefix_owned.matches('/').count() >= 4;

        tokio::spawn(async move {
            info!(
                "WatchCache: starting shared watch for prefix {}",
                prefix_owned
            );
            loop {
                match storage.watch(&prefix_owned).await {
                    Ok(mut stream) => {
                        started.send_replace(true);
                        use futures::StreamExt;
                        let mut idle_check =
                            tokio::time::interval(std::time::Duration::from_secs(30));
                        idle_check.tick().await;
                        loop {
                            let event_result = tokio::select! {
                                next_ev = stream.next() => match next_ev {
                                    Some(ev) => ev,
                                    None => break,
                                },
                                _ = idle_check.tick(), if is_namespaced_prefix => {
                                    if events.receiver_count() == 0 {
                                        let mut watchers = watchers_ref.write().await;
                                        if events.receiver_count() == 0 {
                                            watchers.remove(&prefix_owned);
                                            history_ref.write().await.remove(&prefix_owned);
                                            debug!(
                                                "WatchCache: reaped idle namespaced watch for {}",
                                                prefix_owned
                                            );
                                            return;
                                        }
                                    }
                                    continue;
                                }
                            };
                            // Extract the resourceVersion from the event value's metadata.
                            // Uses string search instead of full JSON parse since the format
                            // is controlled by our inject_resource_version() and is always
                            // "resourceVersion":"<digits>".
                            fn extract_rv(value: &str) -> i64 {
                                const NEEDLE: &str = "\"resourceVersion\":\"";
                                if let Some(start) = value.find(NEEDLE) {
                                    let num_start = start + NEEDLE.len();
                                    if let Some(end) = value[num_start..].find('"') {
                                        return value[num_start..num_start + end]
                                            .parse::<i64>()
                                            .unwrap_or(0);
                                    }
                                }
                                0
                            }

                            let cached = match event_result {
                                Ok(WatchEvent::Added(key, value)) => {
                                    let rev = extract_rv(&value);
                                    CachedWatchEvent {
                                        event: WatchEventData::Added(key, Arc::new(value)),
                                        revision: rev,
                                    }
                                }
                                Ok(WatchEvent::Modified(key, value)) => {
                                    let rev = extract_rv(&value);
                                    CachedWatchEvent {
                                        event: WatchEventData::Modified(key, Arc::new(value)),
                                        revision: rev,
                                    }
                                }
                                Ok(WatchEvent::Deleted(key, prev_value)) => {
                                    let rev = extract_rv(&prev_value);
                                    CachedWatchEvent {
                                        event: WatchEventData::Deleted(key, Arc::new(prev_value)),
                                        revision: rev,
                                    }
                                }
                                Err(_) => break,
                            };

                            // Append to history ring buffer (skipped when disabled,
                            // so no lock, no clone and no retained JSON).
                            if history_capacity > 0 {
                                let mut hist: tokio::sync::RwLockWriteGuard<
                                    '_,
                                    HashMap<String, VecDeque<CachedWatchEvent>>,
                                > = history_ref.write().await;
                                let buf = hist.entry(prefix_owned.clone()).or_default();
                                buf.push_back(cached.clone());
                                while buf.len() > history_capacity {
                                    buf.pop_front();
                                }
                            }

                            // Broadcast to live subscribers (Err is OK if no receivers)
                            let _ = events.send(cached);
                        }
                        // A new stream cannot replay changes missed between streams.
                        history_ref.write().await.remove(&prefix_owned);
                        // Stream ended, reconnect after brief pause
                        // Don't check subscriber count here — new subscribers may arrive
                        debug!(
                            "WatchCache: stream ended for {}, reconnecting",
                            prefix_owned
                        );
                        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    }
                    Err(e) => {
                        error!(
                            "WatchCache: failed to create watch for {}: {}",
                            prefix_owned, e
                        );
                        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                    }
                }
            }
        });
    }

    /// Subscribe to watch events and replay any historical events since the
    /// given resourceVersion. Returns (historical_events, live_receiver).
    /// The caller should send historical events first, then consume the receiver.
    pub(crate) async fn subscribe_from(
        &self,
        prefix: &str,
        since_revision: i64,
    ) -> Option<(Vec<CachedWatchEvent>, broadcast::Receiver<CachedWatchEvent>)> {
        // With history disabled there is nothing to replay; don't start a
        // shared watch just to return None.
        if self.history_capacity == 0 {
            return None;
        }

        // Subscribe first to avoid missing events between history query and subscribe
        let rx = self.subscribe(prefix).await;

        // Then get historical events
        let history = self.history.read().await;
        let buffer = history.get(prefix)?;

        // Never use an empty or lagging cache, or a buffer that no longer
        // covers the starting revision. Storage replay is preferred.
        if !(buffer.front()?.revision..=buffer.back()?.revision).contains(&since_revision) {
            return None;
        }

        let events = buffer
            .iter()
            .filter(|e| e.revision > since_revision)
            .cloned()
            .collect();
        Some((events, rx))
    }
}

/// Convert a broadcast receiver into a WatchStream compatible with existing handlers.
pub fn broadcast_to_stream(mut rx: broadcast::Receiver<CachedWatchEvent>) -> WatchStream {
    let stream = async_stream::stream! {
        loop {
            match rx.recv().await {
                Ok(cached) => {
                    let event = match cached.event {
                        WatchEventData::Added(key, value) => WatchEvent::Added(key, (*value).clone()),
                        WatchEventData::Modified(key, value) => WatchEvent::Modified(key, (*value).clone()),
                        WatchEventData::Deleted(key, prev) => WatchEvent::Deleted(key, (*prev).clone()),
                    };
                    yield Ok(event);
                }
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    debug!("Watch stream lagged by {} events, continuing", n);
                    continue;
                }
                Err(broadcast::error::RecvError::Closed) => {
                    break;
                }
            }
        }
    };
    Box::pin(stream)
}

/// Convert historical events + a broadcast receiver into a WatchStream.
/// Historical events are replayed first (in order), then live events follow.
pub fn broadcast_to_stream_with_history(
    history: Vec<CachedWatchEvent>,
    mut rx: broadcast::Receiver<CachedWatchEvent>,
) -> WatchStream {
    // Track the highest revision we replayed so we can deduplicate
    let max_history_rev = history.iter().map(|e| e.revision).max().unwrap_or(0);

    let stream = async_stream::stream! {
        // Replay historical events first
        for cached in history {
            let event = match cached.event {
                WatchEventData::Added(key, value) => WatchEvent::Added(key, (*value).clone()),
                WatchEventData::Modified(key, value) => WatchEvent::Modified(key, (*value).clone()),
                WatchEventData::Deleted(key, prev) => WatchEvent::Deleted(key, (*prev).clone()),
            };
            yield Ok(event);
        }

        // Then stream live events, skipping any that overlap with history
        loop {
            match rx.recv().await {
                Ok(cached) => {
                    // Skip events we already replayed from history
                    if cached.revision <= max_history_rev {
                        continue;
                    }
                    let event = match cached.event {
                        WatchEventData::Added(key, value) => WatchEvent::Added(key, (*value).clone()),
                        WatchEventData::Modified(key, value) => WatchEvent::Modified(key, (*value).clone()),
                        WatchEventData::Deleted(key, prev) => WatchEvent::Deleted(key, (*prev).clone()),
                    };
                    yield Ok(event);
                }
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    debug!("Watch stream lagged by {} events, continuing", n);
                    continue;
                }
                Err(broadcast::error::RecvError::Closed) => {
                    break;
                }
            }
        }
    };
    Box::pin(stream)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::StatusCode;

    #[test]
    fn default_history_capacity_follows_backend_replay_support() {
        // The in-memory backend ignores the revision, so it keeps a buffer.
        let memory = StorageBackend::new_memory();
        assert!(!memory.replays_from_revision());
        assert_eq!(default_history_capacity(&memory), DEFAULT_HISTORY_CAPACITY);
    }

    #[tokio::test]
    async fn disabled_history_does_not_start_a_watch_or_replay() {
        let cache = WatchCache::with_history_capacity(Arc::new(StorageBackend::new_memory()), 0);
        assert!(cache.subscribe_from("/registry/pods/", 5).await.is_none());
        // No shared watch was spawned just to answer a replay request.
        assert!(cache.watchers.read().await.is_empty());
        assert!(cache.history.read().await.is_empty());
    }

    #[tokio::test]
    async fn replay_fallback_without_history_maps_compaction_to_410() {
        let cache = WatchCache::with_history_capacity(Arc::new(StorageBackend::new_memory()), 0);

        let gone = rusternetes_common::Error::Gone("too old resource version: 3 (9)".into());
        let response = cache
            .replay_fallback("/registry/pods/", 3, &gone)
            .await
            .err()
            .expect("no history, so the caller must get a response");
        assert_eq!(response.status(), StatusCode::GONE);

        // Other storage errors keep the existing retry behaviour.
        let other = rusternetes_common::Error::Storage("connection reset".into());
        let response = cache
            .replay_fallback("/registry/pods/", 3, &other)
            .await
            .err()
            .expect("no history, so the caller must get a response");
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(response.headers().contains_key(header::RETRY_AFTER));
    }

    /// Create `count` ConfigMaps and wait until the shared watch has processed
    /// every one: history is appended before an event is broadcast, so once the
    /// receiver has seen them all the buffer is final.
    async fn feed_events(cache: &WatchCache, storage: &StorageBackend, count: usize) {
        let prefix = "/registry/configmaps/";
        let mut rx = cache.subscribe(prefix).await;
        for i in 0..count {
            let cm = serde_json::json!({
                "apiVersion": "v1", "kind": "ConfigMap",
                "metadata": {"name": format!("cm{i}"), "namespace": "default"},
            });
            let _: serde_json::Value = storage
                .create(&format!("/registry/configmaps/default/cm{i}"), &cm)
                .await
                .unwrap();
        }
        for _ in 0..count {
            tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
                .await
                .expect("timed out waiting for the shared watch")
                .expect("broadcast channel closed");
        }
    }

    #[tokio::test]
    async fn history_keeps_only_the_newest_events_up_to_capacity() {
        let storage = Arc::new(StorageBackend::new_memory());
        let cache = WatchCache::with_history_capacity(storage.clone(), 3);
        feed_events(&cache, &storage, 10).await;
        let history = cache.history.read().await;
        let buffer = history.get("/registry/configmaps/").expect("history recorded");
        assert_eq!(buffer.len(), 3);
    }

    #[tokio::test]
    async fn disabled_history_records_nothing_for_live_events() {
        let storage = Arc::new(StorageBackend::new_memory());
        let cache = WatchCache::with_history_capacity(storage.clone(), 0);
        feed_events(&cache, &storage, 5).await;
        assert!(cache.history.read().await.is_empty());
    }

    #[tokio::test]
    async fn cache_replay_requires_coverage_for_the_requested_revision() {
        let cache = WatchCache::new(Arc::new(StorageBackend::new_memory()));
        let prefix = "/registry/namespaces/";
        let (tx, _rx) = broadcast::channel(4);
        let (_, started) = watch::channel(true);
        cache.watchers.write().await.insert(
            prefix.into(),
            PrefixWatch {
                events: tx,
                started,
            },
        );
        assert!(cache.subscribe_from(prefix, 5).await.is_none());

        let event = |revision| CachedWatchEvent {
            event: WatchEventData::Added("ns".into(), Arc::new("{}".into())),
            revision,
        };
        cache
            .history
            .write()
            .await
            .insert(prefix.into(), VecDeque::from([event(4), event(6)]));

        assert!(cache.subscribe_from(prefix, 3).await.is_none());
        assert!(cache.subscribe_from(prefix, 7).await.is_none());

        let (events, _) = cache.subscribe_from(prefix, 5).await.unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].revision, 6);
    }

    #[tokio::test]
    async fn future_resource_version_returns_429_with_retry_after() {
        let storage = Arc::new(StorageBackend::new_memory());
        let cache = WatchCache::new(storage.clone());
        let current = storage.current_revision().await.unwrap();
        let future = (current + 1000).to_string();

        assert!(cache
            .retry_after_for_future_revision(None)
            .await
            .unwrap()
            .is_none());
        assert!(cache
            .retry_after_for_future_revision(Some(""))
            .await
            .unwrap()
            .is_none());
        assert!(cache
            .retry_after_for_future_revision(Some("0"))
            .await
            .unwrap()
            .is_none());
        assert!(cache
            .retry_after_for_future_revision(Some(&current.to_string()))
            .await
            .unwrap()
            .is_none());

        let response = cache
            .retry_after_for_future_revision(Some(&future))
            .await
            .unwrap()
            .expect("expected 429 response for future resourceVersion");
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(
            response
                .headers()
                .get(header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok()),
            Some("1")
        );

        assert!(matches!(
            cache
                .retry_after_for_future_revision(Some("not-a-rv"))
                .await,
            Err(rusternetes_common::Error::BadRequest(_))
        ));
        assert!(matches!(
            cache.retry_after_for_future_revision(Some("-1")).await,
            Err(rusternetes_common::Error::BadRequest(_))
        ));
    }
}
