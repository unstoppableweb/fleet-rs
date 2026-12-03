//! The models Codex offers, for pickers.
//!
//! `codex app-server` lists the account's models with `model/list` (name,
//! description, the reasoning efforts each accepts, which one is the default).
//! Asking costs a pooled process round trip, so the answer is cached: a
//! success for [`TTL`], a failure for [`RETRY_AFTER`] (so a missing binary or
//! an expired login does not make every `list_harnesses` spawn something).
//!
//! `HarnessDriver::models` is called whenever a client lists harnesses and
//! must not wait on a process, so only the very first call can: with nothing
//! cached it waits for the refresh, for at most [`REFRESH_TIMEOUT`]. Every
//! later call answers at once from the cache. An expired answer is served
//! stale while **one** refresh runs on its own task (single-flight), and a
//! slow or failed refresh keeps model names but clears unconfirmed ultrafast. Nothing is known without
//! an answer, so the failure list is empty and a picker offers only the
//! free-text model id.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use fleet_core::capabilities::ModelInfo;
use fleet_harness::ListChanged;
use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::protocol::requests::{ModelListResponse, ModelView};

/// How long a successful answer is reused.
pub(crate) const TTL: Duration = Duration::from_secs(300);
/// How long a failure is remembered before asking again.
pub(crate) const RETRY_AFTER: Duration = Duration::from_secs(60);
/// Longest one refresh may take (a process may have to start), and the
/// longest the very first caller waits for it.
pub(crate) const REFRESH_TIMEOUT: Duration = Duration::from_secs(10);
/// Models asked for per `model/list` page.
pub(crate) const PAGE: u32 = 100;
/// Most pages read: a runaway cursor cannot loop forever.
pub(crate) const MAX_PAGES: usize = 10;

#[derive(Debug)]
struct Cached {
    until: Instant,
    models: Vec<ModelInfo>,
}

#[derive(Debug, Default)]
struct State {
    generation: u64,
    cached: Option<Cached>,
    /// A refresh task is running.
    refreshing: bool,
}

#[derive(Default)]
struct Inner {
    state: Mutex<State>,
    /// Pulsed when a refresh ends, for the first caller waiting on it.
    refreshed: Notify,
    /// Told when a refresh brought a list that differs from the one held
    /// (the daemon announces it: a client showing the list re-reads it).
    changed: Mutex<Option<ListChanged>>,
}

impl std::fmt::Debug for Inner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Inner")
            .field("state", &self.state)
            .finish_non_exhaustive()
    }
}

/// Cached `model/list` answer with single-flight, background refresh.
#[derive(Debug, Clone, Default)]
pub(crate) struct ModelCatalog {
    inner: Arc<Inner>,
}

impl ModelCatalog {
    /// A sign-in changed: old account facts, including in-flight reads, expire.
    pub(crate) fn invalidate(&self) {
        let mut state = self.inner.state.lock();
        state.generation = state.generation.wrapping_add(1);
        state.cached = None;
        state.refreshing = false;
        drop(state);
        self.inner.refreshed.notify_waiters();
        let callback = self.inner.changed.lock().clone();
        if let Some(callback) = callback {
            callback();
        }
    }

    /// Registers what to call when a refresh changes the list.
    pub(crate) fn on_change(&self, changed: ListChanged) {
        *self.inner.changed.lock() = Some(changed);
    }

    /// The cached models. When they are older than [`TTL`] (or there are none)
    /// a refresh with `fetch` starts on its own task, unless one is running.
    ///
    /// Only a call that finds nothing cached waits (up to
    /// [`REFRESH_TIMEOUT`]); any other returns the stale list at once. A
    /// failed or slow `fetch` keeps the previous list (empty before the first
    /// success) and is not retried for [`RETRY_AFTER`].
    pub(crate) async fn get<F, Fut, E>(&self, fetch: F) -> Vec<ModelInfo>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<Vec<ModelInfo>, E>> + Send + 'static,
        E: std::fmt::Display + 'static,
    {
        self.read(fetch, false).await
    }

    /// Admission waits for a stale catalog's single shared refresh instead of
    /// treating the loading interval as a definite refusal of a saved tier.
    pub(crate) async fn get_fresh<F, Fut, E>(&self, fetch: F) -> Vec<ModelInfo>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<Vec<ModelInfo>, E>> + Send + 'static,
        E: std::fmt::Display + 'static,
    {
        self.read(fetch, true).await
    }

    async fn read<F, Fut, E>(&self, fetch: F, wait_for_refresh: bool) -> Vec<ModelInfo>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<Vec<ModelInfo>, E>> + Send + 'static,
        E: std::fmt::Display + 'static,
    {
        let (stale, waiting, lost_tier) = {
            let mut state = self.inner.state.lock();
            let fresh = state.cached.as_ref().filter(|c| c.until > Instant::now());
            if let Some(fresh) = fresh {
                return fresh.models.clone();
            }
            // Registered before the lock is released, so a refresh that ends
            // right after cannot slip past the wait below.
            let waiting = self.inner.refreshed.notified();
            let lost_tier = state.cached.as_ref().is_some_and(|c| {
                c.models.iter().any(|m| {
                    m.speed_levels
                        .contains(&fleet_core::SessionSpeed::Ultrafast)
                })
            });
            let stale = state.cached.as_mut().map(|c| {
                clear_ultrafast(&mut c.models);
                c.models.clone()
            });
            if !state.refreshing {
                state.refreshing = true;
                self.spawn_refresh(fetch, state.generation);
            }
            (stale, waiting, lost_tier)
        };
        // Admission can be the read that expires an entitlement. Tell pickers
        // even if the refresh fails and only the old model names survive.
        if lost_tier {
            let callback = self.inner.changed.lock().clone();
            if let Some(callback) = callback {
                callback();
            }
        }
        if !wait_for_refresh && let Some(stale) = stale {
            return stale;
        }
        // Nothing to serve yet: wait for the first answer, but not for long.
        let _ = tokio::time::timeout(REFRESH_TIMEOUT, waiting).await;
        self.inner
            .state
            .lock()
            .cached
            .as_ref()
            .map(|c| c.models.clone())
            .unwrap_or_default()
    }

    fn spawn_refresh<F, Fut, E>(&self, fetch: F, generation: u64)
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<Vec<ModelInfo>, E>> + Send + 'static,
        E: std::fmt::Display + 'static,
    {
        // Ends the flight even if the task is dropped or `fetch` panics.
        let mut flight = Flight {
            inner: Arc::clone(&self.inner),
            answered: false,
            generation,
        };
        tokio::spawn(async move {
            let outcome = tokio::time::timeout(REFRESH_TIMEOUT, fetch()).await;
            match outcome {
                Ok(Ok(models)) => flight.finish(Some(models), TTL),
                Ok(Err(error)) => {
                    tracing::warn!(%error, "could not list codex models");
                    flight.finish(None, RETRY_AFTER);
                }
                Err(_) => {
                    tracing::warn!("listing codex models timed out");
                    flight.finish(None, RETRY_AFTER);
                }
            }
        });
    }
}

/// A refresh in progress; clears the flag and wakes the waiters when it ends.
struct Flight {
    inner: Arc<Inner>,
    answered: bool,
    generation: u64,
}

impl Flight {
    /// Records the outcome: `models` of `None` keeps the previous list.
    fn finish(&mut self, models: Option<Vec<ModelInfo>>, ttl: Duration) {
        let models_are_unknown = models.is_none();
        let mut state = self.inner.state.lock();
        if state.generation != self.generation {
            return;
        }
        let mut removed_tier = false;
        let previous = state.cached.take().map(|c| {
            let mut models = c.models;
            if models_are_unknown {
                removed_tier = models.iter().any(|m| {
                    m.speed_levels
                        .contains(&fleet_core::SessionSpeed::Ultrafast)
                });
                clear_ultrafast(&mut models);
            }
            models
        });
        // A failure keeps model names but removes unconfirmed ultrafast.
        let changed = removed_tier
            || models
                .as_ref()
                .is_some_and(|new| previous.as_ref().unwrap_or(&Vec::new()) != new);
        let models = models.or(previous).unwrap_or_default();
        state.cached = Some(Cached {
            until: Instant::now() + ttl,
            models,
        });
        self.answered = true;
        drop(state);
        if changed {
            let callback = self.inner.changed.lock().clone();
            if let Some(callback) = callback {
                callback();
            }
        }
    }
}

impl Drop for Flight {
    fn drop(&mut self) {
        let mut state = self.inner.state.lock();
        if state.generation != self.generation {
            return;
        }
        if !self.answered {
            // Panicked or cancelled before an answer: a failure.
            let mut models = state.cached.take().map(|c| c.models).unwrap_or_default();
            clear_ultrafast(&mut models);
            state.cached = Some(Cached {
                until: Instant::now() + RETRY_AFTER,
                models,
            });
        }
        state.refreshing = false;
        drop(state);
        self.inner.refreshed.notify_waiters();
    }
}

/// Stale model names are useful; stale account entitlements cannot grant a tier.
fn clear_ultrafast(models: &mut [ModelInfo]) {
    for model in models {
        model
            .speed_levels
            .retain(|speed| *speed != fleet_core::SessionSpeed::Ultrafast);
    }
}

/// Every page of `model/list`, through `page`, as picker entries (hidden
/// models left out).
pub(crate) async fn read_all<F, Fut, E>(mut page: F) -> Result<Vec<ModelInfo>, E>
where
    F: FnMut(Option<String>) -> Fut,
    Fut: std::future::Future<Output = Result<ModelListResponse, E>>,
{
    let mut out = Vec::new();
    let mut cursor = None;
    for _ in 0..MAX_PAGES {
        let response = page(cursor.take()).await?;
        out.extend(response.data.iter().filter_map(to_info));
        match response.next_cursor {
            Some(next) if !next.is_empty() => cursor = Some(next),
            _ => break,
        }
    }
    Ok(out)
}

fn to_info(view: &ModelView) -> Option<ModelInfo> {
    let id = if view.model.is_empty() {
        &view.id
    } else {
        &view.model
    };
    if view.hidden || id.is_empty() {
        return None;
    }
    let name = if view.display_name.is_empty() {
        id
    } else {
        &view.display_name
    };
    let mut model = ModelInfo::new(id.as_str(), name.as_str())
        .describe(view.description.as_str())
        .with_efforts(
            view.supported_reasoning_efforts
                .iter()
                .map(|e| e.reasoning_effort.as_str())
                .filter(|e| !e.is_empty()),
        );
    model.default_effort = view
        .default_reasoning_effort
        .as_deref()
        .filter(|e| !e.is_empty())
        .map(Into::into);
    model.is_default = view.is_default;
    model.speed_levels = vec![
        fleet_core::SessionSpeed::Normal,
        fleet_core::SessionSpeed::Fast,
    ];
    let tiers = view
        .service_tiers
        .as_ref()
        .or(view.additional_speed_tiers.as_ref());
    if tiers
        .and_then(serde_json::Value::as_array)
        .is_some_and(|tiers| {
            tiers.iter().any(|tier| {
                tier.as_str()
                    .or_else(|| tier.get("id").and_then(serde_json::Value::as_str))
                    .is_some_and(|id| id.trim().eq_ignore_ascii_case("ultrafast"))
            })
        })
    {
        model.speed_levels.push(fleet_core::SessionSpeed::Ultrafast);
    }
    Some(model)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use serde_json::json;

    use super::*;

    /// Shaped like codex-cli 0.164.0's `model/list` result (scrubbed).
    fn page(value: serde_json::Value) -> ModelListResponse {
        serde_json::from_value(value).unwrap()
    }

    #[tokio::test]
    async fn pages_become_picker_entries_without_hidden_models() {
        let first = page(json!({
            "data": [
                {"id": "m-a", "model": "m-a", "displayName": "Model A", "description": "Fast",
                 "hidden": false, "isDefault": true, "defaultReasoningEffort": "medium",
                 "supportedReasoningEfforts": [
                     {"reasoningEffort": "low", "description": "Fastest"},
                     {"reasoningEffort": "medium", "description": "Balanced"}]},
                {"id": "m-h", "model": "m-h", "displayName": "Hidden", "description": "",
                 "hidden": true, "isDefault": false, "defaultReasoningEffort": "low",
                 "supportedReasoningEfforts": []}
            ],
            "nextCursor": "c1"
        }));
        let second = page(json!({
            "data": [{"id": "m-b", "model": "m-b", "displayName": "", "description": "",
                      "hidden": false, "isDefault": false, "defaultReasoningEffort": "high",
                      "supportedReasoningEfforts": []}],
            "nextCursor": null
        }));
        let pages = Mutex::new(vec![second, first]);
        let seen: Mutex<Vec<Option<String>>> = Mutex::new(Vec::new());
        let models = read_all(|cursor| {
            seen.lock().push(cursor);
            let next = pages.lock().pop().ok_or("no more pages");
            async move { next }
        })
        .await
        .unwrap();
        assert_eq!(*seen.lock(), [None, Some("c1".to_owned())]);
        let ids: Vec<&str> = models.iter().map(|m| m.id.as_str()).collect();
        assert_eq!(ids, ["m-a", "m-b"]);
        assert!(models[0].is_default);
        assert_eq!(models[0].efforts, ["low", "medium"]);
        assert_eq!(models[0].default_effort.as_deref(), Some("medium"));
        assert_eq!(models[0].name, "Model A");
        // A model without a display name shows its id.
        assert_eq!(models[1].name, "m-b");
    }

    /// A fetch that answers `name` and counts itself in `calls`.
    fn ok(
        calls: &Arc<AtomicUsize>,
        name: &'static str,
    ) -> impl FnOnce() -> std::future::Ready<Result<Vec<ModelInfo>, String>> + Send + 'static {
        let calls = Arc::clone(calls);
        move || {
            calls.fetch_add(1, Ordering::SeqCst);
            std::future::ready(Ok(vec![ModelInfo::new(name, name)]))
        }
    }

    /// Lets the spawned refresh task run to its end.
    async fn settle() {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_first_call_waits_and_an_answer_is_reused_until_it_expires() {
        let catalog = ModelCatalog::default();
        let calls = Arc::new(AtomicUsize::new(0));
        let first = catalog.get(ok(&calls, "one")).await;
        assert_eq!(first[0].id, "one");
        // Within the TTL: no second fetch.
        tokio::time::advance(TTL / 2).await;
        assert_eq!(catalog.get(ok(&calls, "two")).await[0].id, "one");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn an_expired_answer_is_served_stale_while_a_refresh_runs_behind_it() {
        let catalog = ModelCatalog::default();
        let calls = Arc::new(AtomicUsize::new(0));
        catalog.get(ok(&calls, "one")).await;
        tokio::time::advance(TTL + Duration::from_secs(1)).await;

        // The refresh never finishes on its own: the caller must not wait.
        let (release, gate) = tokio::sync::oneshot::channel::<()>();
        let slow_calls = Arc::clone(&calls);
        let slow = move || async move {
            slow_calls.fetch_add(1, Ordering::SeqCst);
            let _ = gate.await;
            Ok::<_, String>(vec![ModelInfo::new("two", "two")])
        };
        let started = Instant::now();
        let stale = catalog.get(slow).await;
        assert_eq!(stale[0].id, "one", "the old list answers at once");
        assert_eq!(started.elapsed(), Duration::ZERO, "nothing was waited for");

        // Single flight: callers while it runs start nothing and wait for
        // nothing.
        for _ in 0..5 {
            assert_eq!(catalog.get(ok(&calls, "other")).await[0].id, "one");
        }
        settle().await;
        assert_eq!(calls.load(Ordering::SeqCst), 2, "one refresh, not six");

        release.send(()).unwrap();
        settle().await;
        assert_eq!(catalog.get(ok(&calls, "three")).await[0].id, "two");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_failing_refresh_keeps_the_old_list_and_is_not_retried_at_once() {
        let catalog = ModelCatalog::default();
        let calls = Arc::new(AtomicUsize::new(0));
        catalog.get(ok(&calls, "one")).await;
        tokio::time::advance(TTL + Duration::from_secs(1)).await;
        let failing = || async { Err::<Vec<ModelInfo>, _>("codex is not installed") };
        assert_eq!(catalog.get(failing).await[0].id, "one");
        settle().await;
        // Inside the failure window the old list answers and nothing starts.
        assert_eq!(catalog.get(ok(&calls, "two")).await[0].id, "one");
        settle().await;
        assert_eq!(calls.load(Ordering::SeqCst), 1, "the failure window held");
        tokio::time::advance(RETRY_AFTER + Duration::from_secs(1)).await;
        assert_eq!(catalog.get(ok(&calls, "three")).await[0].id, "one");
        settle().await;
        assert_eq!(catalog.get(ok(&calls, "four")).await[0].id, "three");
    }

    #[tokio::test(start_paused = true)]
    async fn only_a_refresh_that_changes_the_list_is_reported() {
        let catalog = ModelCatalog::default();
        let reported = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&reported);
        catalog.on_change(Arc::new(move || {
            counter.fetch_add(1, Ordering::SeqCst);
        }));
        let calls = Arc::new(AtomicUsize::new(0));
        catalog.get(ok(&calls, "one")).await;
        assert_eq!(reported.load(Ordering::SeqCst), 1, "the first list");
        // The same list again: nothing to report.
        tokio::time::advance(TTL + Duration::from_secs(1)).await;
        catalog.get(ok(&calls, "one")).await;
        settle().await;
        assert_eq!(reported.load(Ordering::SeqCst), 1);
        // A failure keeps the list: nothing either.
        tokio::time::advance(TTL + Duration::from_secs(1)).await;
        let failing = || async { Err::<Vec<ModelInfo>, _>("codex is not installed") };
        catalog.get(failing).await;
        settle().await;
        assert_eq!(reported.load(Ordering::SeqCst), 1);
        // A different list is.
        tokio::time::advance(RETRY_AFTER + Duration::from_secs(1)).await;
        catalog.get(ok(&calls, "two")).await;
        settle().await;
        assert_eq!(reported.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_first_failure_is_an_empty_list() {
        let catalog = ModelCatalog::default();
        let models = catalog
            .get(|| async { Err::<Vec<ModelInfo>, _>("no binary") })
            .await;
        assert!(models.is_empty(), "{models:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn the_first_call_gives_up_waiting_after_the_refresh_timeout() {
        let catalog = ModelCatalog::default();
        let started = Instant::now();
        let models = catalog
            .get(|| async {
                std::future::pending::<()>().await;
                Ok::<Vec<ModelInfo>, String>(Vec::new())
            })
            .await;
        assert!(models.is_empty(), "{models:?}");
        assert!(started.elapsed() <= REFRESH_TIMEOUT + Duration::from_secs(1));
    }

    #[tokio::test(start_paused = true)]
    async fn a_panicking_fetch_does_not_wedge_the_catalog() {
        let catalog = ModelCatalog::default();
        let calls = Arc::new(AtomicUsize::new(0));
        let boom = || async {
            panic!("fetch exploded");
            #[expect(unreachable_code, reason = "gives the future its output type")]
            Ok::<Vec<ModelInfo>, String>(Vec::new())
        };
        let first = catalog.get(boom).await;
        assert!(first.is_empty(), "{first:?}");
        tokio::time::advance(RETRY_AFTER + Duration::from_secs(1)).await;
        catalog.get(ok(&calls, "after")).await;
        settle().await;
        assert_eq!(catalog.get(ok(&calls, "again")).await[0].id, "after");
    }
}

#[cfg(test)]
mod speed_tests {
    use super::*;
    use fleet_core::SessionSpeed::Ultrafast;

    fn entitled(id: &str) -> ModelInfo {
        let mut model = ModelInfo::new(id, id);
        model.speed_levels.push(Ultrafast);
        model
    }

    #[tokio::test(start_paused = true)]
    async fn expired_and_failed_catalogs_do_not_keep_ultrafast_entitlement() {
        let catalog = ModelCatalog::default();
        let changes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = Arc::clone(&changes);
        catalog.on_change(Arc::new(move || {
            counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }));
        let first = catalog
            .get(|| async { Ok::<_, String>(vec![entitled("m")]) })
            .await;
        assert!(first[0].speed_levels.contains(&Ultrafast));
        tokio::time::advance(TTL + Duration::from_secs(1)).await;
        let stale = catalog
            .get(|| async { Err::<Vec<ModelInfo>, _>("offline") })
            .await;
        assert!(!stale[0].speed_levels.contains(&Ultrafast));
        assert_eq!(
            changes.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "pickers must hear that the cached tier expired even if revalidation fails"
        );
        tokio::task::yield_now().await;
        let failed = catalog
            .get(|| async { Ok::<_, String>(vec![entitled("m")]) })
            .await;
        assert!(!failed[0].speed_levels.contains(&Ultrafast));
        tokio::time::advance(RETRY_AFTER + Duration::from_secs(1)).await;
        let refreshed = catalog
            .get_fresh(|| async { Ok::<_, String>(vec![entitled("m")]) })
            .await;
        assert!(refreshed[0].speed_levels.contains(&Ultrafast));
    }

    #[tokio::test(start_paused = true)]
    async fn an_old_account_lookup_cannot_republish_after_invalidation() {
        let catalog = ModelCatalog::default();
        let (started, ready) = tokio::sync::oneshot::channel();
        let (release, held) = tokio::sync::oneshot::channel();
        let old = catalog.clone();
        let old_read = tokio::spawn(async move {
            old.get(|| async move {
                let _ = started.send(());
                let _ = held.await;
                Ok::<_, String>(vec![entitled("old-account")])
            })
            .await
        });
        ready.await.unwrap();
        catalog.invalidate();
        let current = catalog
            .get(|| async { Ok::<_, String>(vec![ModelInfo::new("new-account", "New")]) })
            .await;
        assert_eq!(current[0].id, "new-account");
        release.send(()).unwrap();
        old_read.await.unwrap();
        tokio::task::yield_now().await;
        let final_read = catalog
            .get(|| async { Err::<Vec<ModelInfo>, _>("must stay cached") })
            .await;
        assert_eq!(final_read[0].id, "new-account");
        assert!(!final_read[0].speed_levels.contains(&Ultrafast));
    }
}
