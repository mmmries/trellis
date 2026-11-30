//! Taking an instance over from a release before the claim (ADR-0023, rule
//! 11; ADR-0024, rule 1).
//!
//! A release before the claim checks no owner, so the fence can't stop it.
//! It does stand by below the catalog floor, so a claim that finds one as
//! the owner yields it through the floor first:
//!
//! 1. It commits the floor raised to [`FIRST_CLAIM_RELEASE`]. The old
//!    release's processes stand by at their next pass, and its calls refuse.
//! 2. It waits until no live registry row of another version is anything but
//!    standby and the staging-worker lock is free ([`Holdouts`]). A release
//!    before the claim writes no standby row, so this is its rows' registry
//!    TTL. It also waits until no drain or build claim (`seg_claims`, a
//!    `backfill_chunks` claim) has been refreshed within [`CLAIM_QUIET`]: an
//!    old drain paging a large share runs one transaction per page and checks
//!    for standby only between shares, so its pages would otherwise go on
//!    committing after the claim. A dead process's claims go quiet and don't
//!    hold the wait; the takeover reclaims nothing.
//! 3. It then waits for every transaction that held a lock on a relation of
//!    the instance schema at that moment to end: an old drain page or build
//!    chunk started before its process stood by would otherwise commit after
//!    the claim. `CREATE INDEX CONCURRENTLY` waits the same way, by virtual
//!    transaction id, and `pg_locks` needs no superuser.
//!
//! Only then does the claim take the handover lock exclusive, migrate and
//! record its owner (`crate::migrate`). An explicit `migrate` waits within
//! [`BUDGET`], separate from its call budget, and fails with
//! [`crate::Error::TakeoverTimeout`] past it, leaving only the raised floor.
//! A retry doesn't wait the registry TTL again (the old rows have aged out)
//! and converges on any finite old transaction. A background process waits
//! with no budget.

use std::fmt;
use std::time::Duration;

use tokio_postgres::GenericClient;

use crate::handover::OtherProcess;
use crate::pool::quote_ident;

/// The first release with the claim: a takeover from an owner before it
/// raises the catalog floor to it.
pub(crate) const FIRST_CLAIM_RELEASE: &str = "0.4.0";

/// The migration that brought the owner fence (`V23__owner_fence`). Every
/// release with the claim carries it and no release before does, so a
/// migrated catalog without it was last attached by a release before the
/// claim. Read from the history rather than the owner's version string: a
/// development build still carries the previous release's version.
const OWNER_FENCE_MIGRATION: i32 = 23;

/// How long an explicit `migrate` waits for a release before the claim to
/// yield: the registry TTL, then the longest lock wait an old transaction can
/// be in (`lock_timeout`).
pub(crate) const BUDGET: Duration =
    Duration::from_secs(crate::handover::LIVE_TTL.as_secs() + crate::locks::LOCK_TIMEOUT.as_secs());

/// How recently a claim must have been refreshed to hold a takeover. A
/// release before the claim refreshes drain and build-chunk claims every
/// heartbeat interval (5 s by default), which it accepts up to half its
/// reclaim TTL: 15 s at the default TTL (30 s). The window covers that with
/// a margin and stays below the TTL, so a dead process's claims go quiet
/// within it. The old release records neither setting in the catalog.
pub(crate) const CLAIM_QUIET: Duration = Duration::from_secs(20);

/// How often the wait reads `pg_locks` and the registry again.
const POLL: Duration = Duration::from_millis(250);

/// Whether `schema`'s catalog was last attached by a release before the
/// claim: it has been migrated, has a catalog floor (0.2.0 on: a release
/// before it refuses the catalog by its marker), and its history lacks
/// [`OWNER_FENCE_MIGRATION`].
pub(crate) async fn predates_claim(
    client: &impl GenericClient,
    schema: &str,
) -> Result<bool, tokio_postgres::Error> {
    let history = format!("{}.refinery_schema_history", quote_ident(schema));
    let floor = format!("{}.catalog_floor", quote_ident(schema));
    let present = client
        .query_one(
            "select to_regclass($1) is not null, to_regclass($2) is not null",
            &[&history, &floor],
        )
        .await?;
    if !(present.get::<_, bool>(0) && present.get::<_, bool>(1)) {
        return Ok(false);
    }
    let fenced: bool = client
        .query_one(
            &format!("select exists (select 1 from {history} where version = $1)"),
            &[&OWNER_FENCE_MIGRATION],
        )
        .await?
        .get(0);
    Ok(!fenced)
}

/// Commits `schema`'s catalog floor raised to [`FIRST_CLAIM_RELEASE`], to the
/// greater of the two as a migration raises it. Returns whether it moved.
pub(crate) async fn raise_floor(
    client: &impl GenericClient,
    schema: &str,
) -> Result<bool, tokio_postgres::Error> {
    let raised = client
        .execute(
            &format!(
                "update {}.catalog_floor set version = $1 \
                 where string_to_array(version, '.')::int[] < string_to_array($1, '.')::int[]",
                quote_ident(schema)
            ),
            &[&FIRST_CLAIM_RELEASE],
        )
        .await?;
    Ok(raised > 0)
}

/// What a takeover still waits on.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Holdouts {
    /// Live registry rows of another version that don't stand by.
    pub(crate) processes: Vec<OtherProcess>,
    /// A session holds the staging-worker lock that no registry row of this
    /// version names.
    pub(crate) staging_lock: bool,
    /// Drain and build claims refreshed within [`CLAIM_QUIET`]: work an old
    /// process started before it stood by and is still doing.
    pub(crate) claims: usize,
    /// Transactions in flight from before the old release stood by.
    pub(crate) in_flight: usize,
}

impl Holdouts {
    /// Nothing left to wait for.
    pub(crate) fn clear(&self) -> bool {
        self.processes.is_empty() && !self.staging_lock && self.claims == 0 && self.in_flight == 0
    }
}

impl fmt::Display for Holdouts {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut parts = Vec::new();
        if !self.processes.is_empty() {
            let live: Vec<String> = self
                .processes
                .iter()
                .map(|p| match &p.version {
                    Some(version) => format!("worker {} at {version}", p.worker_id),
                    None => format!("worker {}", p.worker_id),
                })
                .collect();
            parts.push(format!("live: {}", live.join(", ")));
        }
        if self.staging_lock {
            parts.push("the staging-worker lock is held".to_string());
        }
        if self.claims > 0 {
            parts.push(format!(
                "{} drain or build claim{} refreshed in the last {} s",
                self.claims,
                if self.claims == 1 { "" } else { "s" },
                CLAIM_QUIET.as_secs()
            ));
        }
        if self.in_flight > 0 {
            parts.push(format!(
                "{} transaction{} on Trellis's tables still in flight",
                self.in_flight,
                if self.in_flight == 1 { "" } else { "s" }
            ));
        }
        if parts.is_empty() {
            return write!(f, "nothing");
        }
        write!(f, "{}", parts.join("; "))
    }
}

/// The processes that keep a takeover by `own_version` waiting (step 2 of
/// the module doc): live registry rows of another version not standing by,
/// and the staging-worker lock held by a session no row of `own_version`
/// names. Read through `to_jsonb`, so a registry from before 0.2.0's columns
/// reads every row as another version's.
pub(crate) async fn processes_holding_out(
    client: &impl GenericClient,
    schema: &str,
    own_version: &str,
) -> Result<Holdouts, tokio_postgres::Error> {
    let registry = format!("{}.worker_registry", quote_ident(schema));
    let exists: bool = client
        .query_one("select to_regclass($1) is not null", &[&registry])
        .await?
        .get(0);
    let key = crate::staging::session::producer_singleton_lock_key(schema);
    if !exists {
        let staging_lock = client
            .query_one(
                &format!("select exists ({})", staging_lock_sql("false")),
                &[&key],
            )
            .await?
            .get(0);
        return Ok(Holdouts {
            staging_lock,
            ..Holdouts::default()
        });
    }
    let processes = client
        .query(
            &format!(
                "select w.worker_id, j->>'version' from {registry} w \
                 cross join lateral to_jsonb(w) j \
                 where (j->>'version') is distinct from $1 \
                   and not coalesce((j->>'standby')::boolean, false) \
                   and w.last_seen > now() - (interval '1 second' * $2) \
                 order by w.worker_id"
            ),
            &[&own_version, &crate::handover::LIVE_TTL.as_secs_f64()],
        )
        .await?
        .iter()
        .map(|row| OtherProcess {
            worker_id: row.get(0),
            version: row.get(1),
        })
        .collect();
    let own_row = format!(
        "exists (select 1 from {registry} w cross join lateral to_jsonb(w) j \
         where (j->>'staging_pid')::int4 = l.pid and j->>'version' = $2)"
    );
    let staging_lock = client
        .query_one(
            &format!("select exists ({})", staging_lock_sql(&own_row)),
            &[&key, &own_version],
        )
        .await?
        .get(0);
    Ok(Holdouts {
        processes,
        staging_lock,
        ..Holdouts::default()
    })
}

/// How many drain claims (`seg_claims`) and build-chunk claims
/// (`backfill_chunks`) of `schema` were refreshed within [`CLAIM_QUIET`]
/// (step 2 of the module doc). Every one is another release's: before the
/// claim, this release's processes don't work the instance.
pub(crate) async fn claims_held(
    client: &impl GenericClient,
    schema: &str,
) -> Result<usize, tokio_postgres::Error> {
    let segs = format!("{}.seg_claims", quote_ident(schema));
    let chunks = format!("{}.backfill_chunks", quote_ident(schema));
    let present = client
        .query_one(
            "select to_regclass($1) is not null, to_regclass($2) is not null",
            &[&segs, &chunks],
        )
        .await?;
    let mut held = 0;
    let quiet = CLAIM_QUIET.as_secs_f64();
    if present.get::<_, bool>(0) {
        let n: i64 = client
            .query_one(
                &format!(
                    "select count(*) from {segs} \
                     where claimed_at > clock_timestamp() - (interval '1 second' * $1)"
                ),
                &[&quiet],
            )
            .await?
            .get(0);
        held += n as usize;
    }
    if present.get::<_, bool>(1) {
        let n: i64 = client
            .query_one(
                &format!(
                    "select count(*) from {chunks} \
                     where claimed_by is not null and not done \
                       and claimed_at > clock_timestamp() - (interval '1 second' * $1)"
                ),
                &[&quiet],
            )
            .await?
            .get(0);
        held += n as usize;
    }
    Ok(held)
}

/// The sessions holding the staging-worker lock (`$1`) in this database,
/// but for those where `own` holds.
fn staging_lock_sql(own: &str) -> String {
    format!(
        "select 1 from pg_catalog.pg_locks l \
         where l.locktype = 'advisory' and l.granted and l.objsubid = 1 \
           and l.database = (select oid from pg_catalog.pg_database \
                             where datname = current_database()) \
           and ((l.classid::int8 << 32) | l.objid::int8) = $1 \
           and not {own}"
    )
}

/// The virtual transactions of other sessions holding a lock on a relation of
/// `schema` now (step 3 of the module doc). Prepared transactions are left
/// out: Trellis never prepares one.
pub(crate) async fn transactions_in_flight(
    client: &impl GenericClient,
    schema: &str,
) -> Result<Vec<String>, tokio_postgres::Error> {
    Ok(client
        .query_one(
            "select coalesce(array_agg(distinct l.virtualtransaction), '{}') \
             from pg_catalog.pg_locks l \
             join pg_catalog.pg_class c on c.oid = l.relation \
             join pg_catalog.pg_namespace n on n.oid = c.relnamespace \
             where n.nspname = $1 and l.pid is not null and l.pid <> pg_backend_pid() \
               and l.database = (select oid from pg_catalog.pg_database \
                                 where datname = current_database())",
            &[&schema],
        )
        .await?
        .get(0))
}

/// How many of `transactions` haven't ended: each holds its own virtual
/// transaction id's lock until it does.
pub(crate) async fn still_running(
    client: &impl GenericClient,
    transactions: &[String],
) -> Result<usize, tokio_postgres::Error> {
    if transactions.is_empty() {
        return Ok(0);
    }
    let running: i64 = client
        .query_one(
            "select count(distinct virtualxid) from pg_catalog.pg_locks \
             where locktype = 'virtualxid' and virtualxid = any($1)",
            &[&transactions],
        )
        .await?
        .get(0);
    Ok(running as usize)
}

/// Waits, on `client`, until a release before the claim has yielded
/// `schema`'s instance to `own_version`: steps 2 and 3 of the module doc.
/// The floor must already be raised. Gives up with what it still waits on
/// once `give_up` says so, before each poll.
pub(crate) async fn wait_for_yield(
    client: &impl GenericClient,
    schema: &str,
    own_version: &str,
    give_up: impl Fn() -> bool,
) -> Result<Result<(), Holdouts>, tokio_postgres::Error> {
    loop {
        let mut holdouts = processes_holding_out(client, schema, own_version).await?;
        if holdouts.processes.is_empty() {
            holdouts.claims = claims_held(client, schema).await?;
        }
        if holdouts.clear() {
            break;
        }
        if give_up() {
            return Ok(Err(holdouts));
        }
        tokio::time::sleep(POLL).await;
    }
    let before = transactions_in_flight(client, schema).await?;
    loop {
        let in_flight = still_running(client, &before).await?;
        if in_flight == 0 {
            return Ok(Ok(()));
        }
        if give_up() {
            return Ok(Err(Holdouts {
                in_flight,
                ..Holdouts::default()
            }));
        }
        tokio::time::sleep(POLL).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_budget_is_the_registry_ttl_plus_lock_timeout() {
        assert_eq!(BUDGET, Duration::from_secs(60));
    }

    #[test]
    fn the_first_claim_release_is_at_or_below_this_binarys_floor() {
        use crate::release_version::ReleaseVersion;
        let first = ReleaseVersion::parse(FIRST_CLAIM_RELEASE).expect("a release");
        let floor = ReleaseVersion::parse(crate::catalog_floor::CATALOG_FLOOR).expect("a release");
        assert!(
            first <= floor,
            "a takeover never raises the floor past what this binary's migrations leave"
        );
    }

    #[test]
    fn holdouts_clear_only_with_nothing_left() {
        assert!(Holdouts::default().clear());
        let process = Holdouts {
            processes: vec![OtherProcess {
                worker_id: "w".to_string(),
                version: Some("0.3.1".to_string()),
            }],
            ..Holdouts::default()
        };
        assert!(!process.clear());
        assert!(
            !Holdouts {
                staging_lock: true,
                ..Holdouts::default()
            }
            .clear()
        );
        assert!(
            !Holdouts {
                in_flight: 1,
                ..Holdouts::default()
            }
            .clear()
        );
        assert_eq!(process.to_string(), "live: worker w at 0.3.1");
        assert!(
            !Holdouts {
                claims: 1,
                ..Holdouts::default()
            }
            .clear()
        );
        assert_eq!(
            Holdouts {
                claims: 1,
                ..Holdouts::default()
            }
            .to_string(),
            "1 drain or build claim refreshed in the last 20 s"
        );
        assert_eq!(
            Holdouts {
                staging_lock: true,
                in_flight: 2,
                ..Holdouts::default()
            }
            .to_string(),
            "the staging-worker lock is held; 2 transactions on Trellis's tables still in flight"
        );
    }
}
