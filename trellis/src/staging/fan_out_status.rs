//! The pending 1-1 JOIN fan-out markers (`join1_fan_out`) `status` reports:
//! how many wait, and the age of the oldest source change they hold back,
//! which the `trellis_ring_oldest_undrained_age_seconds` gauge also covers. A marker is work the drain has yet to
//! do on a target, which the ring's own undrained age doesn't show.
//!
//! The age reads the markers' `src_changed`, the earliest source change each
//! one's remaining rows don't reflect yet, which a marker written again keeps.
//! A marker staged by a build or a re-derive has none and counts without
//! aging.

use std::time::Duration;

use tokio_postgres::GenericClient;

/// Pending fan-out markers, in all or in one transform.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct PendingFanOut {
    /// How many markers are pending.
    pub count: u64,
    /// The age of the earliest source change they hold back: how long the
    /// target rows behind them have been stale. `None` when no pending marker
    /// knows its source change's time (one a build or a re-derive staged).
    pub oldest_age: Option<Duration>,
}

/// The age of the earliest source change the markers hold back, in seconds
/// (null when none has a source-change time), as an aggregate.
pub(crate) const OLDEST_AGE_SQL: &str = "extract(epoch from now() - min(src_changed))::float8";

/// A [`PendingFanOut`] from a count and [`OLDEST_AGE_SQL`]; `None` when none
/// are pending.
fn from_aggregate(count: i64, age: Option<f64>) -> Option<PendingFanOut> {
    (count > 0).then(|| PendingFanOut {
        count: count as u64,
        oldest_age: age.map(|age| Duration::from_secs_f64(age.max(0.0))),
    })
}

/// The pending markers of every transform, `None` when none are pending.
pub(crate) async fn all(
    client: &impl GenericClient,
) -> Result<Option<PendingFanOut>, tokio_postgres::Error> {
    let row = client
        .query_one(
            &format!("select count(*), {OLDEST_AGE_SQL} from join1_fan_out"),
            &[],
        )
        .await?;
    Ok(from_aggregate(row.get(0), row.get(1)))
}

/// The pending markers of transform `transform_id`.
pub(crate) async fn for_transform(
    client: &impl GenericClient,
    transform_id: i64,
) -> Result<Option<PendingFanOut>, tokio_postgres::Error> {
    let row = client
        .query_one(
            &format!(
                "select count(*), {OLDEST_AGE_SQL} from join1_fan_out where transform_id = $1"
            ),
            &[&transform_id],
        )
        .await?;
    Ok(from_aggregate(row.get(0), row.get(1)))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Markers count per transform and overall, aged from the earliest source
    /// change they hold back; one without a source-change time counts but
    /// doesn't age.
    #[tokio::test]
    async fn markers_report_their_count_and_the_oldest_age() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let conn = db.pool.get().await.expect("connection");
        assert_eq!(all(&**conn).await.expect("read"), None);

        conn.batch_execute(
            "insert into source_table_versions (source_table, version) values ('public.s', 1); \
             insert into transform_definitions \
             (target_table, source_table, source_version, definition_text, status) \
             values ('public.t1', 'public.s', 1, 'TRANSFORM t1 FROM s SELECT a AS a', 'live'), \
                    ('public.t2', 'public.s', 1, 'TRANSFORM t2 FROM s SELECT a AS a', 'live')",
        )
        .await
        .expect("two definitions");
        let ids: Vec<i64> = conn
            .query("select id from transform_definitions order by id", &[])
            .await
            .expect("ids")
            .iter()
            .map(|r| r.get(0))
            .collect();
        conn.batch_execute(&format!(
            "insert into join1_fan_out (transform_id, join_key, seg_seq, src_changed) values \
               ({a}, '{{1}}', 1, now() - interval '10 minutes'), \
               ({a}, '{{2}}', 1, now() - interval '1 minute'), \
               ({a}, '{{3}}', 1, null), \
               ({b}, '{{1}}', 1, now() - interval '2 minutes'), \
               ({b}, '{{2}}', 1, null)",
            a = ids[0],
            b = ids[1],
        ))
        .await
        .expect("markers");

        let overall = all(&**conn).await.expect("read").expect("pending");
        assert_eq!(overall.count, 5);
        assert!(overall.oldest_age.expect("aged") >= Duration::from_secs(600));
        let second = for_transform(&**conn, ids[1])
            .await
            .expect("read")
            .expect("pending");
        assert_eq!(second.count, 2);
        let age = second.oldest_age.expect("aged");
        assert!(age >= Duration::from_secs(120) && age < Duration::from_secs(600));
        assert_eq!(for_transform(&**conn, 0).await.expect("read"), None);

        conn.batch_execute(&format!(
            "update join1_fan_out set src_changed = null where transform_id = {}",
            ids[1]
        ))
        .await
        .expect("unknown times");
        let unknown = for_transform(&**conn, ids[1])
            .await
            .expect("read")
            .expect("pending");
        assert_eq!((unknown.count, unknown.oldest_age), (2, None));
    }
}
