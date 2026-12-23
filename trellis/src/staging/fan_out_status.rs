//! The pending 1-1 JOIN fan-out markers (`join1_fan_out`) `status` and the
//! `trellis_join1_fan_out_*` gauges report: how many wait and how long the
//! oldest has. A marker is work the drain has yet to do on a target, which
//! the ring's own undrained age doesn't show.

use std::time::Duration;

use tokio_postgres::GenericClient;

/// Pending fan-out markers, in all or in one transform.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct PendingFanOut {
    /// How many markers are pending.
    pub count: u64,
    /// How long the oldest has waited since it was first written.
    pub oldest_age: Duration,
}

/// The aggregate columns every read selects: the count and the oldest age in
/// seconds (null when none).
pub(crate) const AGGREGATE_SQL: &str =
    "count(*), extract(epoch from now() - min(created_at))::float8";

/// A [`PendingFanOut`] from [`AGGREGATE_SQL`]'s columns; `None` when none
/// are pending.
pub(crate) fn from_aggregate(count: i64, age: Option<f64>) -> Option<PendingFanOut> {
    (count > 0).then(|| PendingFanOut {
        count: count as u64,
        oldest_age: Duration::from_secs_f64(age.unwrap_or(0.0).max(0.0)),
    })
}

/// The pending markers of every transform, `None` when none are pending.
pub(crate) async fn all(
    client: &impl GenericClient,
) -> Result<Option<PendingFanOut>, tokio_postgres::Error> {
    let row = client
        .query_one(&format!("select {AGGREGATE_SQL} from join1_fan_out"), &[])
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
            &format!("select {AGGREGATE_SQL} from join1_fan_out where transform_id = $1"),
            &[&transform_id],
        )
        .await?;
    Ok(from_aggregate(row.get(0), row.get(1)))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Markers count per transform and overall, each aged from its first
    /// write, and a marker written again keeps its first time.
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
            "insert into join1_fan_out (transform_id, join_key, seg_seq, created_at) values \
               ({a}, '{{1}}', 1, now() - interval '10 minutes'), \
               ({a}, '{{2}}', 1, now() - interval '1 minute'), \
               ({b}, '{{1}}', 1, now() - interval '2 minutes')",
            a = ids[0],
            b = ids[1],
        ))
        .await
        .expect("markers");

        let overall = all(&**conn).await.expect("read").expect("pending");
        assert_eq!(overall.count, 3);
        assert!(overall.oldest_age >= Duration::from_secs(600));
        let second = for_transform(&**conn, ids[1])
            .await
            .expect("read")
            .expect("pending");
        assert_eq!(second.count, 1);
        assert!(
            second.oldest_age >= Duration::from_secs(120)
                && second.oldest_age < Duration::from_secs(600)
        );
        assert_eq!(for_transform(&**conn, 0).await.expect("read"), None);
    }
}
