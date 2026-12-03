//! GitHub's response headers are the source of truth for quota. A later
//! response in the same reset window replaces the prior snapshot; stale-window
//! answers are ignored, matching Canopy's ledger at `github-broker/quota.ts:67-96`.

use http::HeaderMap;

use fleet_core::Timestamp;

/// GitHub's core REST bucket or GraphQL point bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Resource {
    Core,
    Graphql,
}

impl Resource {
    pub(crate) const fn index(self) -> usize {
        match self {
            Self::Core => 0,
            Self::Graphql => 1,
        }
    }

    pub(crate) fn from_header(value: &str) -> Self {
        if value.eq_ignore_ascii_case("graphql") {
            Self::Graphql
        } else {
            Self::Core
        }
    }

    pub(crate) const fn header_name(self) -> &'static str {
        match self {
            Self::Core => "core",
            Self::Graphql => "graphql",
        }
    }
}

/// Current broker view of a single GitHub quota bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ResourceQuota {
    pub limit: Option<u64>,
    pub remaining: Option<u64>,
    pub reset: Option<Timestamp>,
    pub paused_until: Option<Timestamp>,
}

/// Quota state for both supported API resources.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct QuotaView {
    pub core: ResourceQuota,
    pub graphql: ResourceQuota,
}

/// Suggested polling cadence based on the remaining percentage of a bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Pace {
    Normal,
    Slow,
    Slower,
    Stopped { until: Timestamp },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Snapshot {
    pub(crate) resource: Resource,
    pub(crate) limit: Option<u64>,
    pub(crate) remaining: Option<u64>,
    pub(crate) reset: Timestamp,
}

/// Fixed-size, credential-generation-scoped ledger. It only remembers the two
/// header buckets the broker exposes, so request observation stays O(1).
#[derive(Debug, Default)]
pub(crate) struct Ledger {
    snapshots: [Option<Snapshot>; 2],
}

impl Ledger {
    pub(crate) fn observe(
        &mut self,
        headers: &HeaderMap,
        request_resource: Resource,
        now: Timestamp,
    ) -> Option<Snapshot> {
        let resource = headers
            .get("x-ratelimit-resource")
            .and_then(|value| value.to_str().ok())
            .map_or(request_resource, Resource::from_header);
        let limit = header_u64(headers, "x-ratelimit-limit");
        let remaining = header_u64(headers, "x-ratelimit-remaining")?;
        let reset_seconds = header_u64(headers, "x-ratelimit-reset")?;
        let reset_ms = reset_seconds.saturating_mul(1000).min(i64::MAX as u64);
        let snapshot = Snapshot {
            resource,
            limit,
            remaining: Some(remaining),
            reset: Timestamp(i64::try_from(reset_ms).unwrap_or(i64::MAX)),
        };
        self.observe_snapshot(snapshot, now)
    }

    /// Observe the GraphQL `rateLimit` object, whose reset comes from its
    /// RFC3339 `resetAt` field and whose `limit` may be absent from a query.
    pub(crate) fn observe_snapshot(
        &mut self,
        snapshot: Snapshot,
        now: Timestamp,
    ) -> Option<Snapshot> {
        if snapshot.reset <= now {
            return None;
        }

        let slot = &mut self.snapshots[snapshot.resource.index()];
        if slot.is_some_and(|old| old.reset > snapshot.reset) {
            return None;
        }
        let snapshot = if let Some(old) = *slot {
            Snapshot {
                limit: snapshot.limit.or(old.limit),
                ..snapshot
            }
        } else {
            snapshot
        };
        *slot = Some(snapshot);
        Some(snapshot)
    }

    pub(crate) fn current(&mut self, resource: Resource, now: Timestamp) -> Option<Snapshot> {
        let slot = &mut self.snapshots[resource.index()];
        if slot.is_some_and(|snapshot| snapshot.reset <= now) {
            *slot = None;
        }
        *slot
    }

    pub(crate) fn view(
        &mut self,
        now: Timestamp,
        core_pause: Option<Timestamp>,
        graphql_pause: Option<Timestamp>,
    ) -> QuotaView {
        let core = self.current(Resource::Core, now).map_or_else(
            || ResourceQuota {
                paused_until: future(core_pause, now),
                ..ResourceQuota::default()
            },
            |snapshot| ResourceQuota {
                limit: snapshot.limit,
                remaining: snapshot.remaining,
                reset: Some(snapshot.reset),
                paused_until: future(core_pause, now),
            },
        );
        let graphql = self.current(Resource::Graphql, now).map_or_else(
            || ResourceQuota {
                paused_until: future(graphql_pause, now),
                ..ResourceQuota::default()
            },
            |snapshot| ResourceQuota {
                limit: snapshot.limit,
                remaining: snapshot.remaining,
                reset: Some(snapshot.reset),
                paused_until: future(graphql_pause, now),
            },
        );
        QuotaView { core, graphql }
    }

    pub(crate) fn clear(&mut self) {
        self.snapshots = [None, None];
    }
}

fn future(until: Option<Timestamp>, now: Timestamp) -> Option<Timestamp> {
    until.filter(|timestamp| *timestamp > now)
}

fn header_u64(headers: &HeaderMap, name: &'static str) -> Option<u64> {
    headers.get(name)?.to_str().ok()?.parse().ok()
}

pub(crate) fn pace_for(quota: ResourceQuota, lane: super::Lane, now: Timestamp) -> Pace {
    if let Some(until) = future(quota.paused_until, now) {
        return Pace::Stopped { until };
    }
    if quota.remaining == Some(0)
        && let Some(until) = quota.reset
    {
        return Pace::Stopped { until };
    }
    let (Some(limit), Some(remaining), Some(reset)) = (quota.limit, quota.remaining, quota.reset)
    else {
        return Pace::Normal;
    };
    if limit == 0 {
        return Pace::Normal;
    }
    if remaining == 0 {
        return Pace::Stopped { until: reset };
    }

    let remaining = u128::from(remaining);
    let limit = u128::from(limit);
    if remaining * 2 > limit {
        Pace::Normal
    } else if remaining * 4 >= limit {
        Pace::Slow
    } else if remaining * 10 >= limit {
        Pace::Slower
    } else if matches!(lane, super::Lane::Background) {
        Pace::Stopped { until: reset }
    } else {
        Pace::Slower
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quota_pace_tiers_preserve_positive_interactive_work() {
        let now = Timestamp(10_000);
        let reset = Timestamp(20_000);
        let cases = [
            (51, Pace::Normal, Pace::Normal),
            (50, Pace::Slow, Pace::Slow),
            (25, Pace::Slow, Pace::Slow),
            (24, Pace::Slower, Pace::Slower),
            (10, Pace::Slower, Pace::Slower),
            (5, Pace::Stopped { until: reset }, Pace::Slower),
            (
                0,
                Pace::Stopped { until: reset },
                Pace::Stopped { until: reset },
            ),
        ];

        for (remaining, background, interactive) in cases {
            let quota = ResourceQuota {
                limit: Some(100),
                remaining: Some(remaining),
                reset: Some(reset),
                paused_until: None,
            };
            assert_eq!(
                pace_for(quota, super::super::Lane::Background, now),
                background
            );
            assert_eq!(
                pace_for(quota, super::super::Lane::Interactive, now),
                interactive
            );
        }
    }
}
