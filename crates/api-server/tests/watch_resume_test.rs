//! End-to-end tests for resumed watches: watch requests that carry a
//! `resourceVersion` and so ask the server to replay what the client missed.
//!
//! Every request goes through the real router and handlers. There are four
//! places in the API server that start a resumed watch, so each test is run
//! against all of them:
//!
//! | site                          | route used here                                          |
//! |-------------------------------|----------------------------------------------------------|
//! | `watch_namespaced`            | `/api/v1/watch/namespaces/default/configmaps`            |
//! | `watch_cluster_scoped`        | `/api/v1/watch/namespaces`                               |
//! | `watch_cluster_scoped_json`   | `/apis/resource.k8s.io/v1/deviceclasses?watch=true`      |
//! | `watch_custom_resources`      | `/apis/example.com/v1/namespaces/default/widgets?watch=true` |
//!
//! The in-memory backend runs in every build. The replay tests need a store
//! that really keeps a revision log, so they use redb and only compile with
//! `--features redb` (they are included by `--all-features`).

use axum::{
    body::{Body, BodyDataStream},
    http::{Method, Request, StatusCode},
    Router,
};
use futures::StreamExt;
use rusternetes_api_server::{router::build_router, state::ApiServerState};
use rusternetes_common::{
    auth::TokenManager, authz::AlwaysAllowAuthorizer, observability::MetricsRegistry,
};
use rusternetes_storage::{build_key, memory::MemoryStorage, Storage, StorageBackend};
use serde_json::{json, Value};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tower::ServiceExt;

// ---------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------

fn router_for(storage: Arc<StorageBackend>) -> Router {
    let state = ApiServerState::new(
        storage,
        Arc::new(TokenManager::new(b"test-secret")),
        Arc::new(AlwaysAllowAuthorizer),
        Arc::new(MetricsRegistry::new()),
        true,
    );
    build_router(Arc::new(state), None)
}

/// Like `router_for`, with the watch-history capacity set as `--watch-history-events` does.
#[cfg(feature = "redb")]
fn router_with_history_events(storage: Arc<StorageBackend>, events: usize) -> Router {
    let state = ApiServerState::new(
        storage,
        Arc::new(TokenManager::new(b"test-secret")),
        Arc::new(AlwaysAllowAuthorizer),
        Arc::new(MetricsRegistry::new()),
        true,
    )
    .with_watch_history_events(Some(events));
    build_router(Arc::new(state), None)
}

/// One of the four code paths that start a resumed watch.
struct Site {
    name: &'static str,
    /// Route up to and including the `?` or `&` that precedes `resourceVersion=`.
    path: &'static str,
    key: fn(&str) -> String,
    object: fn(&str) -> Value,
    /// Whether events for this site are asserted on. Custom resources are
    /// converted through their CRD on the way out, which these tests do not
    /// model, so they are checked for status codes only.
    streams_events: bool,
}

fn sites() -> Vec<Site> {
    vec![
        Site {
            name: "namespaced (configmaps)",
            path: "/api/v1/watch/namespaces/default/configmaps?",
            key: |n| build_key("configmaps", Some("default"), n),
            object: |n| {
                json!({
                    "apiVersion": "v1", "kind": "ConfigMap",
                    "metadata": {"name": n, "namespace": "default"},
                    "data": {}
                })
            },
            streams_events: true,
        },
        Site {
            name: "cluster-scoped (namespaces)",
            path: "/api/v1/watch/namespaces?",
            key: |n| build_key("namespaces", None, n),
            object: |n| {
                json!({"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": n}})
            },
            streams_events: true,
        },
        Site {
            name: "cluster-scoped JSON (deviceclasses)",
            path: "/apis/resource.k8s.io/v1/deviceclasses?watch=true&",
            key: |n| build_key("deviceclasses", None, n),
            object: |n| {
                json!({
                    "apiVersion": "resource.k8s.io/v1", "kind": "DeviceClass",
                    "metadata": {"name": n}, "spec": {}
                })
            },
            streams_events: true,
        },
        Site {
            name: "custom resources (widgets)",
            path: "/apis/example.com/v1/namespaces/default/widgets?watch=true&",
            key: |n| build_key("example_com_widgets", Some("default"), n),
            object: |n| {
                json!({
                    "apiVersion": "example.com/v1", "kind": "Widget",
                    "metadata": {"name": n, "namespace": "default"}, "spec": {}
                })
            },
            streams_events: false,
        },
    ]
}

/// Seed what every site needs, and move the revision counter past 1 (watches
/// at resourceVersion 0 or 1 mean "start from now" and never replay).
async fn seed(storage: &StorageBackend) {
    let crd = json!({
        "apiVersion": "apiextensions.k8s.io/v1",
        "kind": "CustomResourceDefinition",
        "metadata": {"name": "widgets.example.com", "uid": "crd-uid-1"},
        "spec": {
            "group": "example.com",
            "names": {"kind": "Widget", "plural": "widgets"},
            "scope": "Namespaced",
            "versions": [{"name": "v1", "served": true, "storage": true}]
        }
    });
    let _: Value = storage
        .create(
            &build_key("customresourcedefinitions", None, "widgets.example.com"),
            &crd,
        )
        .await
        .unwrap();
    for i in 0..3 {
        let _: Value = storage
            .create(
                &format!("/registry/seeds/s{i}"),
                &json!({"metadata": {"name": format!("s{i}")}}),
            )
            .await
            .unwrap();
    }
}

async fn create(storage: &StorageBackend, site: &Site, name: &str) {
    let _: Value = storage
        .create(&(site.key)(name), &(site.object)(name))
        .await
        .unwrap();
}

/// Start a watch at `resourceVersion=rv` and return the response headers/status.
async fn watch_at(router: &Router, site: &Site, rv: &str) -> axum::response::Response {
    let req = Request::builder()
        .method(Method::GET)
        .uri(format!("{}resourceVersion={}", site.path, rv))
        .header("accept", "application/json")
        .body(Body::empty())
        .unwrap();
    router.clone().oneshot(req).await.unwrap()
}

/// Start a watch with no `resourceVersion`: a plain live watch.
async fn watch_live(router: &Router, site: &Site) -> axum::response::Response {
    let req = Request::builder()
        .method(Method::GET)
        .uri(site.path.trim_end_matches(['?', '&']))
        .header("accept", "application/json")
        .body(Body::empty())
        .unwrap();
    router.clone().oneshot(req).await.unwrap()
}

/// Reads newline-delimited watch events from a response body.
struct Watch {
    body: BodyDataStream,
    buf: String,
}

impl Watch {
    fn new(response: axum::response::Response) -> Self {
        assert_eq!(response.status(), StatusCode::OK, "watch did not start");
        Self {
            body: response.into_body().into_data_stream(),
            buf: String::new(),
        }
    }

    async fn next_event(&mut self, deadline: Instant) -> Option<Value> {
        loop {
            if let Some(pos) = self.buf.find('\n') {
                let line: String = self.buf.drain(..=pos).collect();
                if let Ok(v) = serde_json::from_str::<Value>(line.trim()) {
                    return Some(v);
                }
                continue;
            }
            if let Ok(v) = serde_json::from_str::<Value>(self.buf.trim()) {
                self.buf.clear();
                return Some(v);
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            match tokio::time::timeout(remaining, self.body.next()).await {
                Ok(Some(Ok(chunk))) => self.buf.push_str(&String::from_utf8_lossy(&chunk)),
                _ => return None,
            }
        }
    }

    /// Read events until every name in `wanted` has been seen, returning the
    /// events that carried them (in arrival order), or None on timeout.
    async fn wait_for_names(&mut self, wanted: &[&str], within: Duration) -> Option<Vec<Value>> {
        let deadline = Instant::now() + within;
        let mut missing: Vec<&str> = wanted.to_vec();
        let mut seen = Vec::new();
        while !missing.is_empty() {
            let event = self.next_event(deadline).await?;
            let name = event["object"]["metadata"]["name"].as_str().map(String::from);
            if let Some(name) = name {
                if let Some(i) = missing.iter().position(|m| *m == name) {
                    missing.remove(i);
                    seen.push(event);
                }
            }
        }
        Some(seen)
    }
}

fn memory_storage() -> Arc<StorageBackend> {
    Arc::new(StorageBackend::Memory(Arc::new(MemoryStorage::new())))
}

// ---------------------------------------------------------------------------
// In-memory backend: runs in every build
// ---------------------------------------------------------------------------

/// A resourceVersion ahead of the store is answered `429` + `Retry-After`
/// (the client is ahead of us and should retry), on every watch path.
#[tokio::test]
async fn future_resource_version_is_429_with_retry_after_on_every_site() {
    let storage = memory_storage();
    seed(&storage).await;
    let router = router_for(storage.clone());
    let future = (storage.current_revision().await.unwrap() + 1000).to_string();

    for site in sites() {
        let response = watch_at(&router, &site, &future).await;
        assert_eq!(
            response.status(),
            StatusCode::TOO_MANY_REQUESTS,
            "{}",
            site.name
        );
        assert_eq!(
            response
                .headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok()),
            Some("1"),
            "{}",
            site.name
        );
    }
}

/// A watch that resumes at an old resourceVersion starts (200) and then
/// delivers events for objects created afterwards.
#[tokio::test]
async fn resumed_watch_starts_and_delivers_new_events_on_memory_backend() {
    let storage = memory_storage();
    seed(&storage).await;
    let router = router_for(storage.clone());

    for site in sites() {
        let response = watch_at(&router, &site, "5").await;
        assert_eq!(response.status(), StatusCode::OK, "{}", site.name);
        if !site.streams_events {
            continue;
        }
        let mut watch = Watch::new(response);
        create(&storage, &site, "live-object").await;
        let seen = watch
            .wait_for_names(&["live-object"], Duration::from_secs(5))
            .await;
        assert!(seen.is_some(), "{}: no event for the new object", site.name);
    }
}

/// A plain watch (no resourceVersion) delivers events for new objects.
#[tokio::test]
async fn live_watch_delivers_new_events_on_memory_backend() {
    let storage = memory_storage();
    seed(&storage).await;
    let router = router_for(storage.clone());

    for site in sites().into_iter().filter(|s| s.streams_events) {
        let mut watch = Watch::new(watch_live(&router, &site).await);
        create(&storage, &site, "plain-live").await;
        let seen = watch
            .wait_for_names(&["plain-live"], Duration::from_secs(5))
            .await;
        assert!(seen.is_some(), "{}: no event for the new object", site.name);
    }
}

// ---------------------------------------------------------------------------
// redb backend: a store that keeps a real revision log
// ---------------------------------------------------------------------------

#[cfg(feature = "redb")]
mod redb {
    use super::*;
    use rusternetes_storage::RedbStorage;

    async fn redb_storage() -> (Arc<StorageBackend>, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("watch-resume.redb");
        let store = RedbStorage::new(path.to_str().unwrap()).await.unwrap();
        let storage = Arc::new(StorageBackend::Redb(store));
        seed(&storage).await;
        (storage, dir)
    }

    /// A watch resumed at the current revision starts and streams, on every site.
    #[tokio::test]
    async fn resume_at_current_revision_starts_on_every_site() {
        let (storage, _dir) = redb_storage().await;
        let router = router_for(storage.clone());
        let rv = storage.current_revision().await.unwrap().to_string();

        for site in sites() {
            let response = watch_at(&router, &site, &rv).await;
            assert_eq!(response.status(), StatusCode::OK, "{}", site.name);
        }
    }

    /// Events the client missed while it was disconnected are replayed from
    /// the store when it resumes at the last revision it saw.
    #[tokio::test]
    async fn resume_replays_events_missed_while_disconnected() {
        let (storage, _dir) = redb_storage().await;
        let router = router_for(storage.clone());

        for site in sites().into_iter().filter(|s| s.streams_events) {
            create(&storage, &site, "seen-before").await;
            let last_seen = storage.current_revision().await.unwrap().to_string();
            create(&storage, &site, "missed-1").await;
            create(&storage, &site, "missed-2").await;

            let mut watch = Watch::new(watch_at(&router, &site, &last_seen).await);
            let replayed = watch
                .wait_for_names(&["missed-1", "missed-2"], Duration::from_secs(5))
                .await;
            assert!(
                replayed.is_some(),
                "{}: missed events were not replayed",
                site.name
            );
        }
    }

    /// Replayed events carry the revision they were written at, so a client
    /// can keep resuming from the last one it saw.
    #[tokio::test]
    async fn replayed_events_carry_increasing_resource_versions() {
        let (storage, _dir) = redb_storage().await;
        let router = router_for(storage.clone());
        let site = &sites()[0];

        create(&storage, site, "rv-base").await;
        let last_seen = storage.current_revision().await.unwrap();
        create(&storage, site, "rv-1").await;
        create(&storage, site, "rv-2").await;

        let mut watch = Watch::new(watch_at(&router, site, &last_seen.to_string()).await);
        let events = watch
            .wait_for_names(&["rv-1", "rv-2"], Duration::from_secs(5))
            .await
            .expect("missed events were not replayed");
        let rvs: Vec<i64> = events
            .iter()
            .map(|e| {
                e["object"]["metadata"]["resourceVersion"]
                    .as_str()
                    .and_then(|s| s.parse().ok())
                    .expect("event has a numeric resourceVersion")
            })
            .collect();
        assert!(rvs[0] > last_seen && rvs[1] > rvs[0], "{rvs:?}");
    }

    /// A future resourceVersion is still 429 on a store with a revision log.
    #[tokio::test]
    async fn future_resource_version_is_429_on_every_site() {
        let (storage, _dir) = redb_storage().await;
        let router = router_for(storage.clone());
        let future = (storage.current_revision().await.unwrap() + 1000).to_string();

        for site in sites() {
            let response = watch_at(&router, &site, &future).await;
            assert_eq!(
                response.status(),
                StatusCode::TOO_MANY_REQUESTS,
                "{}",
                site.name
            );
        }
    }

    // -----------------------------------------------------------------------
    // Compacted revisions
    //
    // redb compacts its revision log in the background. A client resuming at
    // a revision older than that must be told the revision is gone so it
    // relists. The store is the source of truth for replay; the API server
    // does not keep a second copy of recent history to serve from instead.
    // -----------------------------------------------------------------------

    /// Compact the store up to its latest revision.
    fn compact_to_latest(storage: &StorageBackend) {
        let StorageBackend::Redb(redb) = storage else {
            panic!("expected the redb backend");
        };
        let latest = redb.store().revision();
        redb.store().compact(latest).unwrap();
    }

    /// A revision the store has compacted is `410 Gone` on every watch path,
    /// never `429`, which means "try again, your revision is not here yet".
    ///
    /// Fails today: the API server falls back to its own history, finds none
    /// and answers `429 Retry-After`, so the client retries the same stale
    /// revision forever instead of relisting.
    #[tokio::test]
    async fn compacted_resource_version_is_410_gone_on_every_site() {
        let (storage, _dir) = redb_storage().await;
        let router = router_for(storage.clone());

        for site in sites() {
            create(&storage, &site, "old").await;
            let last_seen = storage.current_revision().await.unwrap().to_string();
            create(&storage, &site, "newer-1").await;
            create(&storage, &site, "newer-2").await;
            compact_to_latest(&storage);

            let response = watch_at(&router, &site, &last_seen).await;
            assert_eq!(
                response.status(),
                StatusCode::GONE,
                "{}: a compacted resourceVersion must be 410 so clients relist",
                site.name
            );
        }
    }

    /// What the store has compacted is gone, even if this API server happened
    /// to see those events live. The API server must not serve a replay the
    /// store itself no longer vouches for.
    ///
    /// Fails today: a live watcher fills the API server's history buffer, and
    /// the resume is then served from that buffer (`200`) after the store has
    /// answered `Gone`.
    #[tokio::test]
    async fn compacted_resource_version_is_not_served_from_api_server_history() {
        let (storage, _dir) = redb_storage().await;
        let router = router_for(storage.clone());
        let site = &sites()[0];

        // A live watcher, so the API server sees (and could remember) events.
        let mut live = Watch::new(watch_live(&router, site).await);
        create(&storage, site, "h-1").await;
        create(&storage, site, "h-2").await;
        create(&storage, site, "h-3").await;
        let events = live
            .wait_for_names(&["h-1", "h-2", "h-3"], Duration::from_secs(5))
            .await
            .expect("live watcher did not see the events");
        let first_rv = events[0]["object"]["metadata"]["resourceVersion"]
            .as_str()
            .expect("event has a resourceVersion")
            .to_string();

        compact_to_latest(&storage);

        let response = watch_at(&router, site, &first_rv).await;
        assert_eq!(
            response.status(),
            StatusCode::GONE,
            "a revision the store compacted must not be replayed from API-server memory"
        );
    }

    /// `--watch-history-events N` brings the API-server history buffer back:
    /// with it, a live watcher's events can be replayed after the store has
    /// compacted them. This is the opt-in escape hatch for the new default.
    #[tokio::test]
    async fn explicit_history_capacity_replays_from_api_server_history() {
        let (storage, _dir) = redb_storage().await;
        let router = router_with_history_events(storage.clone(), 500);
        let site = &sites()[0];

        let mut live = Watch::new(watch_live(&router, site).await);
        create(&storage, site, "o-1").await;
        create(&storage, site, "o-2").await;
        let events = live
            .wait_for_names(&["o-1", "o-2"], Duration::from_secs(5))
            .await
            .expect("live watcher did not see the events");
        let first_rv = events[0]["object"]["metadata"]["resourceVersion"]
            .as_str()
            .expect("event has a resourceVersion")
            .to_string();

        compact_to_latest(&storage);

        let mut resumed = Watch::new(watch_at(&router, site, &first_rv).await);
        let replayed = resumed
            .wait_for_names(&["o-2"], Duration::from_secs(5))
            .await;
        assert!(replayed.is_some(), "event was not replayed from history");
    }

    /// With history disabled explicitly, the same sequence is `410`.
    #[tokio::test]
    async fn zero_history_capacity_is_410_after_compaction() {
        let (storage, _dir) = redb_storage().await;
        let router = router_with_history_events(storage.clone(), 0);
        let site = &sites()[0];

        let mut live = Watch::new(watch_live(&router, site).await);
        create(&storage, site, "z-1").await;
        create(&storage, site, "z-2").await;
        let events = live
            .wait_for_names(&["z-1", "z-2"], Duration::from_secs(5))
            .await
            .expect("live watcher did not see the events");
        let first_rv = events[0]["object"]["metadata"]["resourceVersion"]
            .as_str()
            .expect("event has a resourceVersion")
            .to_string();

        compact_to_latest(&storage);

        let response = watch_at(&router, site, &first_rv).await;
        assert_eq!(response.status(), StatusCode::GONE);
    }
}
