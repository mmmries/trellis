//! Version handover (`docs/decisions/0023-version-handover.md`): the instance
//! belongs to the Trellis version that last claimed it, and no other version
//! stages, drains or changes its state.
//!
//! The catalog records the owner (`trellis_instance.attached_version`), when
//! it claimed and whether the claim was an explicit rollback. Every write
//! transaction is fenced on the owner (`crate::fence`). Every background
//! process registers in `worker_registry` with its version and heartbeats
//! there; the registry says who is alive, for the grace period of rule 6.
//!
//! Who claims is a precedence stack ([`decide`]): an explicit `migrate`
//! claims at once (`crate::migrate`); a background process newer than the
//! owner claims by itself unless the owner was set by an explicit rollback;
//! and any standing-by background process claims once the owner's version
//! has been silent for the grace period. Every other process stands by.
//!
//! [`decide`] is pure, so every rule is tested without a database;
//! [`observe`] reads its input in one place.

use std::fmt;
use std::time::{Duration, SystemTime};

use tokio_postgres::GenericClient;

use crate::error_code::ErrorId;
use crate::pool::quote_ident;

/// This build's version: the crate version, compared as an exact string
/// (ADR-0023, rule 5).
pub(crate) const BINARY_VERSION: &str = env!("CARGO_PKG_VERSION");

/// How long a registry row counts as live after its last heartbeat: the
/// reclaim TTL, the same window `has_live_drain_workers` reads.
pub(crate) const LIVE_TTL: Duration = crate::staging::DEFAULT_RECLAIM_TTL;

/// The namespace the per-instance handover lock key is derived from (see
/// [`handover_lock_key`]).
const HANDOVER_LOCK_NAMESPACE: u64 = 0x7472_6c73_6876_6572;

/// The handover lock. A claim (`migrate`, or a background process's claim)
/// takes it exclusive while it checks, runs migrations and records the
/// owner; nothing else does. Every fenced write transaction (`crate::fence`)
/// and every background process's pass take it shared, so a claim waits for
/// the writes in flight and none of another version commits after it. Per
/// instance, like the staging lock. The key is part of the cross-version
/// protocol and never changes.
pub fn handover_lock_key(schema: &str) -> i64 {
    (crate::staging::session::fnv1a_64(schema) ^ HANDOVER_LOCK_NAMESPACE) as i64
}

/// The start of the comment on the instance schema that carries `rollback`'s
/// version hold (ADR-0023, rule 4), followed by the version that ran it. A
/// comment on the schema survives the wipe and an earlier release's rebuild,
/// which create the schema only if it is missing and never comment on it.
pub(crate) const ROLLBACK_HOLD_PREFIX: &str = "trellis rollback hold: ";

/// The schema comment that holds the instance for a `rollback` by `version`.
pub(crate) fn rollback_hold_comment(version: &str) -> String {
    format!("{ROLLBACK_HOLD_PREFIX}{version}")
}

/// The version whose `rollback` left `comment`, when `comment` (the instance
/// schema's) is a version hold.
pub(crate) fn rollback_hold_of(comment: Option<&str>) -> Option<String> {
    comment
        .and_then(|comment| comment.strip_prefix(ROLLBACK_HOLD_PREFIX))
        .map(str::to_string)
}

/// Whether a hold left by a `rollback` of `hold` stops a background process
/// of `own_version` from creating, migrating or claiming the instance by
/// itself: it is at or above `hold`. Only an older release claims past it.
/// A version that doesn't parse is held, either side.
pub(crate) fn held_back(own_version: &str, hold: &str) -> bool {
    let parse = crate::release_version::ReleaseVersion::parse;
    match (parse(own_version), parse(hold)) {
        (Some(own), Some(hold)) => own >= hold,
        _ => true,
    }
}

/// The version hold on `schema`'s instance, if `rollback` left one.
pub(crate) async fn rollback_hold(
    client: &impl GenericClient,
    schema: &str,
) -> Result<Option<String>, tokio_postgres::Error> {
    let row = client
        .query_one(
            "select (select d.description from pg_catalog.pg_namespace n \
                       join pg_catalog.pg_description d on d.objoid = n.oid \
                        and d.classoid = 'pg_catalog.pg_namespace'::regclass \
                        and d.objsubid = 0 \
                      where n.nspname = $1)",
            &[&schema],
        )
        .await?;
    Ok(rollback_hold_of(row.get::<_, Option<&str>>(0)))
}

/// Clears `schema`'s version hold, if it has one: an explicit `migrate`
/// takes the instance whatever holds it (ADR-0023, rule 4). Returns the
/// version whose hold it cleared.
pub(crate) async fn clear_rollback_hold(
    client: &impl GenericClient,
    schema: &str,
) -> Result<Option<String>, tokio_postgres::Error> {
    let hold = rollback_hold(client, schema).await?;
    if hold.is_some() {
        client
            .batch_execute(&format!(
                "comment on schema {} is null",
                quote_ident(schema)
            ))
            .await?;
    }
    Ok(hold)
}

/// What [`decide`] decides from: the owner as the catalog records it, and
/// whether its version is alive.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Observed {
    /// The owner's version: `None` on a schema no version has claimed.
    pub(crate) owner: Option<String>,
    /// The owner was set by an explicit rollback (rule 4).
    pub(crate) by_rollback: bool,
    /// The live registry rows of the owner's version.
    pub(crate) owner_processes: Vec<OtherProcess>,
    /// How long the owner's version has been silent: since the later of its
    /// last heartbeat and its claim, by the database's clock. `None` when
    /// neither is recorded (an owner recorded before the claim time was).
    pub(crate) silent_for: Option<Duration>,
    /// Some migration this binary carries hasn't run on the instance.
    pub(crate) migrations_pending: bool,
    /// A schema dump's restore queue waits (`crate::dump`).
    pub(crate) restore_queued: bool,
    /// The version whose `rollback` left a version hold on the instance
    /// schema ([`ROLLBACK_HOLD_PREFIX`]), until an explicit `migrate`
    /// clears it.
    pub(crate) rollback_hold: Option<String>,
    /// The instance has a registry to register in (it has been migrated).
    /// Not read by [`decide`].
    pub(crate) registry_exists: bool,
    /// The database's clock at the read, which [`NotOwner::claims_at`] is
    /// told by. Not read by [`decide`].
    pub(crate) observed_at: SystemTime,
}

impl Observed {
    /// Whether a binary of `version` owns the instance.
    pub(crate) fn owned_by(&self, version: &str) -> bool {
        self.owner.as_deref() == Some(version)
    }

    /// The version hold that stops a background process of `version` from
    /// claiming by itself, if one does ([`held_back`]).
    pub(crate) fn hold_on(&self, version: &str) -> Option<&str> {
        self.rollback_hold
            .as_deref()
            .filter(|hold| held_back(version, hold))
    }

    /// Why a binary of `version` that doesn't own the instance stands by and
    /// refuses, with `grace` the grace period it claims after.
    pub(crate) fn not_owner(&self, version: &str, grace: Duration) -> NotOwner {
        NotOwner {
            this_version: version.to_string(),
            owner: self.owner.clone(),
            by_rollback: self.by_rollback,
            processes: self.owner_processes.clone(),
            claims_at: claims_in(version, self, grace).map(|wait| {
                // A grace period past what the clock holds claims when the
                // clock's range ends, rather than overflowing it.
                self.observed_at
                    .checked_add(wait)
                    .unwrap_or_else(|| SystemTime::UNIX_EPOCH + FAR_FUTURE)
            }),
            rollback_hold: self.hold_on(version).map(Box::from),
        }
    }
}

/// About 34,800 years past the epoch: in every platform's `SystemTime`
/// range, and past any grace period that runs out.
const FAR_FUTURE: Duration = Duration::from_secs(1 << 40);

/// How long until a background process of `own_version`, which doesn't own
/// the instance, claims it by itself (rules 5 and 6): zero when its next
/// pass claims, the rest of the grace period while the owner's version is
/// silent, and `None` while no rule lets it claim. [`decide`] claims exactly
/// where this is zero. A version hold that holds this version back
/// ([`Observed::hold_on`]) makes it `None`.
pub(crate) fn claims_in(
    own_version: &str,
    observed: &Observed,
    grace: Duration,
) -> Option<Duration> {
    if observed.hold_on(own_version).is_some() {
        return None;
    }
    let Some(owner) = observed.owner.as_deref() else {
        return Some(Duration::ZERO);
    };
    if newer(own_version, owner) && !observed.by_rollback {
        return Some(Duration::ZERO);
    }
    if !observed.owner_processes.is_empty() {
        return None;
    }
    Some(
        observed
            .silent_for
            .map_or(Duration::ZERO, |silent| grace.saturating_sub(silent)),
    )
}

/// What a background process does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Verdict {
    /// This binary owns the instance: it stages, drains and builds.
    Work,
    /// This binary claims the instance: its `migrate` decides again under
    /// the handover lock taken exclusive, runs the takeover work and records
    /// it as owner.
    Claim(Claim),
    /// It waits, and asks again next standby poll.
    StandBy(StandBy),
}

/// Why a background process claims.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Claim {
    /// No version has claimed the instance.
    Unclaimed,
    /// This binary's version owns the instance, but its migrations or a
    /// queued restore haven't run.
    Pending,
    /// Rule 5: this binary is newer than the owner, and the owner wasn't set
    /// by an explicit rollback.
    Newer,
    /// Rule 6: the owner's version has been silent for the grace period.
    Silent,
}

/// Why a background process stands by.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StandBy {
    /// Another version owns the instance, and no rule lets this one claim
    /// yet.
    NotOwner(NotOwner),
    /// Its claim's `migrate` refused: it tries again next standby poll.
    CannotClaim(MigrationsPending),
    /// This binary is below the catalog floor (ADR-0024): it can't read the
    /// catalog, so it waits for the floor to come down, which in practice
    /// means a release at or above the floor replaces it. Decided before
    /// [`decide`] runs, by `crate::migrate::below_catalog_floor`.
    BelowCatalogFloor(crate::catalog_floor::BelowCatalogFloor),
}

/// ADR-0023's claim rules for a background process of `own_version`, at or
/// above the catalog floor, over what [`observe`] read: rules 5 and 6, with
/// `grace` the grace period. Rule 3, an explicit `migrate`, claims without
/// asking.
///
/// Rule 4's version hold comes first: while a `rollback` of a version at or
/// below this one holds the instance, a process that would create, migrate
/// or claim it (every [`Verdict::Claim`], rules 5 and 6 included) stands by
/// instead. Every claim a background process makes is decided here, and
/// decided again under the handover lock (`crate::migrate::claim_as_worker`).
pub(crate) fn decide(own_version: &str, observed: &Observed, grace: Duration) -> Verdict {
    match decide_unheld(own_version, observed, grace) {
        Verdict::Claim(_) if observed.hold_on(own_version).is_some() => {
            Verdict::StandBy(StandBy::NotOwner(observed.not_owner(own_version, grace)))
        }
        verdict => verdict,
    }
}

/// [`decide`] without the version hold.
fn decide_unheld(own_version: &str, observed: &Observed, grace: Duration) -> Verdict {
    let Some(owner) = observed.owner.as_deref() else {
        return Verdict::Claim(Claim::Unclaimed);
    };
    if owner == own_version {
        return if observed.migrations_pending || observed.restore_queued {
            Verdict::Claim(Claim::Pending)
        } else {
            Verdict::Work
        };
    }
    if newer(own_version, owner) && !observed.by_rollback {
        return Verdict::Claim(Claim::Newer);
    }
    let silent = observed.owner_processes.is_empty()
        && observed.silent_for.is_none_or(|silent| silent >= grace);
    if silent {
        return Verdict::Claim(Claim::Silent);
    }
    Verdict::StandBy(StandBy::NotOwner(observed.not_owner(own_version, grace)))
}

/// Whether release `a` is newer than release `b` by semver precedence. A
/// version that doesn't parse is never newer.
pub(crate) fn newer(a: &str, b: &str) -> bool {
    match (
        crate::release_version::ReleaseVersion::parse(a),
        crate::release_version::ReleaseVersion::parse(b),
    ) {
        (Some(a), Some(b)) => a > b,
        _ => false,
    }
}

/// Another Trellis version owns the instance, so this binary changes nothing
/// (ADR-0023, version handover): its background processes stage, drain and
/// build nothing, and its state-changing calls refuse, until this version
/// claims the instance. Carried by the refusal of a state-changing call
/// ([`crate::ErrorCode::VersionHandover`]) and by
/// [`crate::DefinitionStatus::version_handover`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct NotOwner {
    /// This binary's version.
    pub this_version: String,
    /// The version that owns the instance: `None` while no version has
    /// claimed it.
    pub owner: Option<String>,
    /// The owner was set by an explicit rollback (a `migrate` of an older
    /// version): a newer background process doesn't claim the instance by
    /// itself until an explicit `migrate` (ADR-0023, rule 4).
    pub by_rollback: bool,
    /// The owner's live processes, each by worker id with its version.
    pub processes: Vec<OtherProcess>,
    /// When a background process of this version claims the instance by
    /// itself, by the database's clock: at its next standby poll when this
    /// version is newer than the owner and no rollback set it, or once the
    /// owner's version has been silent for the grace period (rules 5 and 6).
    /// `None` while the owner's version is live and no rule lets this one
    /// claim, or a version hold stops it: only this version's `migrate`
    /// claims it then.
    pub claims_at: Option<SystemTime>,
    /// The version that ran `rollback` on the instance, while the hold it
    /// left stops this version's background processes from creating,
    /// migrating or claiming the instance by themselves (this version is at
    /// or above it). Any explicit `migrate` clears it (ADR-0023, rule 4).
    /// Boxed, so [`crate::TrellisError`] stays small.
    pub rollback_hold: Option<Box<str>>,
}

/// One live process of another version (see [`NotOwner`]).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct OtherProcess {
    /// Its `worker_registry` id (`trellis-<host>-<pid>-<random>`).
    pub worker_id: String,
    /// Its binary's version, or `None` for a release before 0.2.0.
    pub version: Option<String>,
}

impl NotOwner {
    /// The code of the error variant that carries this: one condition, one
    /// code. Written as a `match` arm, the form `error_code::assigned`'s
    /// test reads.
    #[allow(clippy::match_single_binding)]
    pub(crate) fn error_id(&self) -> ErrorId {
        match self {
            NotOwner { .. } => ErrorId(220),
        }
    }
}

impl fmt::Display for NotOwner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let this = &self.this_version;
        if let (None, Some(hold)) = (&self.owner, &self.rollback_hold) {
            return write!(
                f,
                "version {hold} ran `rollback` on this instance, and its hold stops background \
                 processes of version {hold} or later from creating, migrating or claiming it by \
                 themselves, so this binary (version {this}) changes nothing and its background \
                 processes stand by. Run `migrate` with the release you are rolling back to; or, \
                 to take the instance back and clear the hold, run `migrate` with this version"
            );
        }
        let Some(owner) = &self.owner else {
            return write!(
                f,
                "no Trellis version has claimed this instance, so this binary (version {this}) \
                 changes nothing until it claims it: a background process of this version \
                 claims it at its next standby poll, or run `migrate` with this version"
            );
        };
        write!(
            f,
            "this binary (version {this}) doesn't own this Trellis instance: version {owner} owns it"
        )?;
        if self.by_rollback {
            write!(f, ", set by an explicit rollback")?;
        }
        if !self.processes.is_empty() {
            let live: Vec<String> = self
                .processes
                .iter()
                .map(|p| format!("worker {}", p.worker_id))
                .collect();
            write!(f, " (live: {})", live.join(", "))?;
        }
        write!(
            f,
            ". This version's changes refuse, and its background processes stand by, until it \
             owns the instance. "
        )?;
        let remaining = self.claims_at.map(|at| {
            at.duration_since(SystemTime::now())
                .unwrap_or(Duration::ZERO)
        });
        if let Some(hold) = &self.rollback_hold {
            return write!(
                f,
                "Version {hold} ran `rollback`, and its hold stops background processes of \
                 version {hold} or later from claiming the instance by themselves: run `migrate` \
                 with this version to take it and clear the hold"
            );
        }
        match remaining {
            Some(wait) if !wait.is_zero() => write!(
                f,
                "Version {owner} has no live process, so a background process of this version \
                 claims the instance by itself in about {}, once the grace period runs out; to \
                 claim it now, run `migrate` with this version",
                about(wait)
            ),
            Some(_) => write!(
                f,
                "A background process of this version claims the instance by itself at its next \
                 standby poll; to claim it now, run `migrate` with this version"
            ),
            None if self.by_rollback => write!(
                f,
                "An explicit rollback holds the instance for version {owner}: this version's \
                 background processes don't claim it while version {owner} is live. To roll \
                 forward, run `migrate` with this version"
            ),
            None => write!(
                f,
                "Version {owner} is live, so this version claims the instance only by its \
                 `migrate`: run `migrate` with this version to claim it"
            ),
        }
    }
}

/// `wait`, rounded up to the second, as "4 min 12 s" or "12 s".
fn about(wait: Duration) -> String {
    let seconds = wait.as_secs() + u64::from(wait.subsec_nanos() > 0);
    match (seconds / 60, seconds % 60) {
        (0, s) => format!("{s} s"),
        (m, 0) => format!("{m} min"),
        (m, s) => format!("{m} min {s} s"),
    }
}

impl std::error::Error for NotOwner {}

/// This binary's migrations haven't run on the instance yet (ADR-0023,
/// rule 3). A `migrate` of this version runs them, and so does a background
/// process of this version when it claims; this says which are pending and,
/// when this handle's background process tried and was refused, why. Carried by [`crate::DefinitionStatus::migrations_pending`],
/// and by the `version_handover` refusal of a read that can't read the
/// catalog until they run.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct MigrationsPending {
    /// This binary's version.
    pub this_version: String,
    /// The pending migrations, by name (`V9__worker_versions`), oldest first:
    /// none when only the takeover work is.
    pub migrations: Vec<String>,
    /// Why this handle's background process couldn't run them at its last
    /// try: `None` while it hasn't tried (another version owns the instance,
    /// or the handle runs no background work).
    pub cannot_run: Option<String>,
}

impl fmt::Display for MigrationsPending {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.migrations.is_empty() {
            write!(f, "this binary's takeover work hasn't run on this instance")?;
        } else {
            let names = self.migrations.join(", ");
            write!(
                f,
                "this binary's migrations haven't run on this instance ({names})"
            )?;
        }
        write!(f, "; this binary is version {}", self.this_version)?;
        match &self.cannot_run {
            Some(reason) => write!(
                f,
                "; this process's claim failed, so it stands by and tries again next \
                 standby poll: {reason}"
            ),
            None => write!(
                f,
                "; run migrate with this version, or a background process of this version \
                 runs them when it claims the instance"
            ),
        }
    }
}

impl std::error::Error for MigrationsPending {}

/// Reads [`decide`]'s input for `schema`'s instance on `client`. Works on a
/// schema at any migration, or none: the marker and the registry are read
/// through `to_jsonb`, so a column a migration hasn't added yet reads as
/// unset. `with_pending` reads whether this binary's migrations are pending
/// and a restore queued (a background process and a worker's claim need it;
/// a call doesn't, and reads `false`).
///
/// The silence is the database's clock, plus the engine clock's step in a
/// test build (`crate::clock::wall_skew_seconds`), so a test steps the grace
/// period by without waiting it out.
pub(crate) async fn observe(
    client: &impl GenericClient,
    schema: &str,
    with_pending: bool,
) -> Result<Observed, tokio_postgres::Error> {
    let migrations_pending = if with_pending {
        crate::migrate::migrations_pending(client, schema).await?
    } else {
        false
    };
    let marker = format!("{}.trellis_instance", quote_ident(schema));
    let registry = format!("{}.worker_registry", quote_ident(schema));
    let restore_queue = format!("{}.{}", quote_ident(schema), crate::dump::RESTORE_QUEUE);
    let present = client
        .query_one(
            "select to_regclass($1) is not null, to_regclass($2) is not null, \
                    to_regclass($3) is not null, now(), \
                    (select d.description from pg_catalog.pg_namespace n \
                       join pg_catalog.pg_description d on d.objoid = n.oid \
                        and d.classoid = 'pg_catalog.pg_namespace'::regclass \
                        and d.objsubid = 0 \
                      where n.nspname = $4)",
            &[&marker, &registry, &restore_queue, &schema],
        )
        .await?;
    let (has_marker, registry_exists) = (present.get::<_, bool>(0), present.get::<_, bool>(1));
    let restore_queued = with_pending && present.get::<_, bool>(2);
    let mut observed = Observed {
        owner: None,
        by_rollback: false,
        owner_processes: Vec::new(),
        silent_for: None,
        migrations_pending,
        restore_queued,
        rollback_hold: rollback_hold_of(present.get::<_, Option<&str>>(4)),
        registry_exists,
        observed_at: present.get(3),
    };
    if !has_marker {
        return Ok(observed);
    }
    // The owner's last heartbeat: its version's newest registry row, or the
    // one a clean shutdown recorded on the marker (`owner_seen_at`).
    let registry_seen = if registry_exists {
        format!(
            "(select max(w.last_seen) from {registry} w \
              where to_jsonb(w)->>'version' = j->>'attached_version')"
        )
    } else {
        "null::timestamptz".to_string()
    };
    let Some(row) = client
        .query_opt(
            &format!(
                "select j->>'attached_version', \
                        coalesce((j->>'claimed_by_rollback')::boolean, false), \
                        extract(epoch from now() - greatest( \
                            (j->>'claimed_at')::timestamptz, \
                            (j->>'owner_seen_at')::timestamptz, \
                            {registry_seen}))::float8 \
                 from {marker} m, lateral to_jsonb(m) j limit 1"
            ),
            &[],
        )
        .await?
    else {
        return Ok(observed);
    };
    observed.owner = row.get(0);
    observed.by_rollback = row.get(1);
    observed.silent_for = row.get::<_, Option<f64>>(2).map(|seconds| {
        let skewed = seconds + crate::clock::wall_skew_seconds() as f64;
        Duration::from_secs_f64(skewed.max(0.0))
    });
    if let (Some(owner), true) = (&observed.owner, registry_exists) {
        observed.owner_processes = client
            .query(
                &format!(
                    "select w.worker_id from {registry} w \
                     where to_jsonb(w)->>'version' = $1 \
                       and w.last_seen > now() - (interval '1 second' * $2) \
                     order by w.worker_id"
                ),
                &[owner, &LIVE_TTL.as_secs_f64()],
            )
            .await?
            .iter()
            .map(|row| OtherProcess {
                worker_id: row.get(0),
                version: Some(owner.clone()),
            })
            .collect();
    }
    Ok(observed)
}

/// What [`release_other_versions`] freed, by kind.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Released {
    pub segment_claims: u64,
    pub drainers: u64,
    pub chunk_claims: u64,
    pub self_check_jobs: u64,
}

impl Released {
    pub(crate) fn any(&self) -> bool {
        *self != Released::default()
    }
}

/// Part of a claim's takeover work, in its transaction: frees every lease
/// that a process of a version other than `version` holds, so the owner's
/// processes take the work at once, not after the reclaim TTL. A holder's
/// own release would be fenced out (rule 8 of ADR-0023), and a killed holder
/// never releases. Freeing is safe here: the claim holds the handover lock
/// exclusive, so every fenced transaction has ended, and none of another
/// version commits after it.
///
/// A lease's holder is `{worker_id}-…`. Freed is every lease not held by a
/// registered process of `version`, which takes in a killed holder whose
/// registry row is gone: segment claims (`seg_claims`), the drainer rows
/// that size claim shares, build and backfill chunk claims (a chunk held
/// across its definition's resume is deleted, as the TTL sweep does) and
/// running `self_check` jobs, which queue again with their progress.
///
/// Kept: the registry rows (rule 9: a process that stands by keeps writing
/// its own, and they tell the owner who else is live), the bucket cursors and
/// drain holdups, which describe committed work and not who does it, and the
/// staging-worker lock, a session lock its holder drops when it stands by and
/// Postgres drops with a killed holder's session.
pub(crate) async fn release_other_versions(
    client: &impl GenericClient,
    version: &str,
) -> Result<Released, tokio_postgres::Error> {
    let other = |holder: &str| {
        format!(
            "not exists (select 1 from worker_registry w \
             where w.version = $1 and starts_with({holder}, w.worker_id || '-'))"
        )
    };
    let segment_claims = client
        .execute(
            &format!("delete from seg_claims c where {}", other("c.claimed_by")),
            &[&version],
        )
        .await?;
    let drainers = client
        .execute(
            &format!("delete from drainers r where {}", other("r.drainer_id")),
            &[&version],
        )
        .await?;
    let chunk_claims: i64 = client
        .query_one(
            &format!(
                "with held as ( \
                     select bc.id, {stale} as stale from backfill_chunks bc \
                     join transform_definitions d on d.id = bc.definition_id \
                     where bc.claimed_by is not null and not bc.done and {held} \
                     for update of bc for share of d), \
                 freed as ( \
                     update backfill_chunks set claimed_by = null, claimed_at = null \
                     where id in (select id from held where not stale) returning 1), \
                 discarded as ( \
                     delete from backfill_chunks \
                     where id in (select id from held where stale) returning 1) \
                 select (select count(*) from freed) + (select count(*) from discarded)",
                stale = crate::defs::chunk_queue::STALE,
                held = other("bc.claimed_by"),
            ),
            &[&version],
        )
        .await?
        .get(0);
    let self_check_jobs = client
        .execute(
            &format!(
                "update self_check_jobs j \
                 set state = 'queued', claimed_by = null, claimed_at = null \
                 where j.state = 'running' and {}",
                other("j.claimed_by")
            ),
            &[&version],
        )
        .await?;
    Ok(Released {
        segment_claims,
        drainers,
        chunk_claims: chunk_claims as u64,
        self_check_jobs,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const OWN: &str = "0.5.0";
    const GRACE: Duration = Duration::from_secs(600);

    fn owned_by(owner: &str) -> Observed {
        Observed {
            owner: Some(owner.to_string()),
            by_rollback: false,
            owner_processes: Vec::new(),
            silent_for: Some(Duration::ZERO),
            migrations_pending: false,
            restore_queued: false,
            rollback_hold: None,
            registry_exists: true,
            observed_at: SystemTime::now(),
        }
    }

    fn held_by(mut observed: Observed, version: &str) -> Observed {
        observed.rollback_hold = Some(version.to_string());
        observed
    }

    /// Rule 4's version hold: a process at or above the version that ran
    /// `rollback` doesn't create, migrate or claim the instance by itself,
    /// by any rule; an older one decides as if there were none. The owner's
    /// own processes keep working.
    #[test]
    fn a_rollback_hold_stops_every_claim_at_or_above_its_version() {
        let mut unclaimed = owned_by(OWN);
        unclaimed.owner = None;
        unclaimed.silent_for = None;
        let mut pending = owned_by(OWN);
        pending.migrations_pending = true;
        let claims = [
            unclaimed,
            pending,
            owned_by("0.4.0"),
            silent_for(owned_by("9.0.0"), 601),
        ];
        for observed in claims {
            assert!(
                matches!(decide(OWN, &observed, GRACE), Verdict::Claim(_)),
                "{observed:?}"
            );
            for hold in ["0.5.0", "0.4.0", "0.5.0-rc.1", "not a version"] {
                let held = held_by(observed.clone(), hold);
                let verdict = decide(OWN, &held, GRACE);
                let Verdict::StandBy(StandBy::NotOwner(seen)) = &verdict else {
                    panic!("{hold}: {verdict:?}");
                };
                assert_eq!(seen.rollback_hold.as_deref(), Some(hold));
                assert_eq!(seen.claims_at, None, "held: no claim by itself");
                assert_eq!(claims_in(OWN, &held, GRACE), None);
            }
            let newer_hold = held_by(observed.clone(), "0.6.0");
            assert_eq!(
                decide(OWN, &newer_hold, GRACE),
                decide(OWN, &observed, GRACE),
                "an older process claims past a newer release's hold"
            );
            assert_eq!(
                newer_hold.not_owner(OWN, GRACE).rollback_hold,
                None,
                "and isn't told about it"
            );
        }
        assert_eq!(
            decide(OWN, &held_by(live(owned_by(OWN)), OWN), GRACE),
            Verdict::Work
        );
    }

    /// The hold is a comment on the instance schema; any other comment is
    /// none.
    #[test]
    fn the_hold_round_trips_through_its_comment() {
        let comment = rollback_hold_comment("0.5.0");
        assert_eq!(rollback_hold_of(Some(&comment)).as_deref(), Some("0.5.0"));
        assert_eq!(rollback_hold_of(Some("the app's notes")), None);
        assert_eq!(rollback_hold_of(None), None);
    }

    /// The message of a process the hold stops names the version that ran
    /// `rollback` and both ways out.
    #[test]
    fn the_held_message_names_the_hold_and_the_remedies() {
        let mut unclaimed = held_by(owned_by(OWN), "0.5.0");
        unclaimed.owner = None;
        let text = unclaimed.not_owner(OWN, GRACE).to_string();
        assert!(text.contains("version 0.5.0 ran `rollback`"), "{text}");
        assert!(text.contains("release you are rolling back to"), "{text}");
        assert!(text.contains("clear the hold"), "{text}");
        let text = held_by(owned_by("0.4.0"), "0.5.0")
            .not_owner(OWN, GRACE)
            .to_string();
        assert!(text.contains("version 0.4.0 owns it"), "{text}");
        assert!(text.contains("Version 0.5.0 ran `rollback`"), "{text}");
    }

    fn live(mut observed: Observed) -> Observed {
        let owner = observed.owner.clone();
        observed.owner_processes = vec![OtherProcess {
            worker_id: "w".to_string(),
            version: owner,
        }];
        observed
    }

    fn silent_for(mut observed: Observed, seconds: u64) -> Observed {
        observed.silent_for = Some(Duration::from_secs(seconds));
        observed
    }

    fn sticky(mut observed: Observed) -> Observed {
        observed.by_rollback = true;
        observed
    }

    fn stands_by(verdict: &Verdict) -> bool {
        matches!(verdict, Verdict::StandBy(StandBy::NotOwner(_)))
    }

    /// The owner's own processes work; with its migrations or a restore
    /// pending, they claim, so `migrate` runs them first.
    #[test]
    fn the_owner_works_and_claims_only_for_pending_work() {
        assert_eq!(decide(OWN, &live(owned_by(OWN)), GRACE), Verdict::Work);
        let mut pending = owned_by(OWN);
        pending.migrations_pending = true;
        assert_eq!(decide(OWN, &pending, GRACE), Verdict::Claim(Claim::Pending));
        let mut restore = owned_by(OWN);
        restore.restore_queued = true;
        assert_eq!(decide(OWN, &restore, GRACE), Verdict::Claim(Claim::Pending));
    }

    /// A schema no version has claimed is claimed by the first process.
    #[test]
    fn an_unclaimed_instance_is_claimed() {
        let mut none = owned_by(OWN);
        none.owner = None;
        none.silent_for = None;
        assert_eq!(decide(OWN, &none, GRACE), Verdict::Claim(Claim::Unclaimed));
    }

    /// Rule 5: a newer process claims at once, live owner or not.
    #[test]
    fn a_newer_process_claims_at_once() {
        for owner in ["0.4.0", "0.4.9", "0.5.0-rc.1"] {
            assert_eq!(
                decide(OWN, &live(owned_by(owner)), GRACE),
                Verdict::Claim(Claim::Newer),
                "{owner}"
            );
        }
    }

    /// Rule 4: behind an explicit rollback a newer process stands by while
    /// the owner is live, and before the grace period runs out.
    #[test]
    fn a_newer_process_stands_by_behind_an_explicit_rollback() {
        assert!(stands_by(&decide(
            OWN,
            &live(sticky(owned_by("0.4.0"))),
            GRACE
        )));
        let quiet_but_recent = silent_for(sticky(owned_by("0.4.0")), 599);
        assert!(stands_by(&decide(OWN, &quiet_but_recent, GRACE)));
    }

    /// An older process never claims by rule 5.
    #[test]
    fn an_older_process_stands_by_beside_a_live_owner() {
        let verdict = decide(OWN, &live(owned_by("0.6.0")), GRACE);
        let Verdict::StandBy(StandBy::NotOwner(seen)) = verdict else {
            panic!("{verdict:?}");
        };
        assert_eq!(seen.owner.as_deref(), Some("0.6.0"));
        assert_eq!(seen.this_version, OWN);
        assert_eq!(seen.processes.len(), 1);
    }

    /// Rule 6: once the owner's version is silent for the grace period, an
    /// older process claims, and so does a newer one behind an explicit
    /// rollback; not a second before, and never while a row of the owner's
    /// version is live, however long ago the claim was.
    #[test]
    fn a_silent_owner_is_claimed_after_the_grace_period() {
        for owner in [owned_by("0.6.0"), sticky(owned_by("0.4.0"))] {
            assert!(stands_by(&decide(
                OWN,
                &silent_for(owner.clone(), 599),
                GRACE
            )));
            assert_eq!(
                decide(OWN, &silent_for(owner.clone(), 600), GRACE),
                Verdict::Claim(Claim::Silent)
            );
            assert!(stands_by(&decide(
                OWN,
                &live(silent_for(owner, 6_000)),
                GRACE
            )));
        }
    }

    /// An owner with no recorded claim time or heartbeat counts as silent.
    #[test]
    fn an_owner_with_no_time_recorded_is_silent() {
        let mut unknown = owned_by("0.6.0");
        unknown.silent_for = None;
        assert_eq!(decide(OWN, &unknown, GRACE), Verdict::Claim(Claim::Silent));
    }

    /// Rule 9: any difference in the string is another version; one that
    /// doesn't parse is never newer, so only rule 6 lets this one claim.
    #[test]
    fn the_match_is_exact() {
        for owner in ["0.5", " 0.5.0", "0.5.0+build", "nonsense"] {
            assert!(
                stands_by(&decide(OWN, &live(owned_by(owner)), GRACE)),
                "{owner:?}"
            );
        }
    }

    fn message(observed: &Observed) -> String {
        observed.not_owner(OWN, GRACE).to_string()
    }

    fn assert_says(text: &str, needles: &[&str], absent: &[&str]) {
        for needle in needles {
            assert!(text.contains(needle), "{needle:?} missing from {text}");
        }
        for needle in absent {
            assert!(!text.contains(needle), "{needle:?} in {text}");
        }
    }

    /// No message keeps the old handover's wording: the instance waits for
    /// no process to stop, and for no fixed 30 seconds.
    const OLD_WORDING: &[&str] = &["stop the other", "30 seconds", "is live on"];

    /// Behind a live owner (rule 2, the first state): names this version,
    /// the owner and its workers, and the one remedy, this version's
    /// `migrate`. Nothing claims by itself.
    #[test]
    fn behind_a_live_owner_the_remedy_is_migrate() {
        let observed = live(owned_by("0.6.0"));
        let seen = observed.not_owner(OWN, GRACE);
        assert_eq!(seen.claims_at, None);
        assert!(!seen.by_rollback);
        assert_says(
            &message(&observed),
            &[
                "this binary (version 0.5.0) doesn't own this Trellis instance",
                "version 0.6.0 owns it",
                "live: worker w",
                "This version's changes refuse",
                "run `migrate` with this version to claim it",
            ],
            &[OLD_WORDING, &["by itself", "rollback"]].concat(),
        );
    }

    /// Behind a sticky rollback (the second state): names the rollback and
    /// the remedy, this version's `migrate`.
    #[test]
    fn behind_a_rollback_names_it_and_migrate() {
        let observed = live(sticky(owned_by("0.4.0")));
        let seen = observed.not_owner(OWN, GRACE);
        assert_eq!(seen.claims_at, None);
        assert!(seen.by_rollback);
        assert_says(
            &message(&observed),
            &[
                "version 0.4.0 owns it, set by an explicit rollback",
                "An explicit rollback holds the instance for version 0.4.0",
                "run `migrate` with this version",
            ],
            &[OLD_WORDING, &["by itself in"]].concat(),
        );
    }

    /// Waiting out the grace period (the third state): names when a
    /// background process of this version claims by itself, the rollback
    /// too when one set the owner.
    #[test]
    fn waiting_out_the_grace_period_names_when_it_claims() {
        for owner in [owned_by("0.6.0"), sticky(owned_by("0.4.0"))] {
            let observed = silent_for(owner, 348);
            let seen = observed.not_owner(OWN, GRACE);
            assert_eq!(
                seen.claims_at,
                Some(observed.observed_at + Duration::from_secs(252))
            );
            assert_says(
                &message(&observed),
                &[
                    "has no live process",
                    "claims the instance by itself in about 4 min",
                    "once the grace period runs out",
                    "to claim it now, run `migrate` with this version",
                ],
                OLD_WORDING,
            );
        }
    }

    /// A grace period too long for the clock to hold (`trellis run
    /// --claim-grace-period` takes any whole number of seconds) names a claim
    /// time far off rather than overflowing the clock.
    #[test]
    fn a_grace_period_past_the_clocks_range_does_not_overflow() {
        let observed = silent_for(owned_by("0.6.0"), 348);
        let seen = observed.not_owner(OWN, Duration::from_secs(u64::MAX));
        assert_eq!(seen.claims_at, Some(SystemTime::UNIX_EPOCH + FAR_FUTURE));
        assert_says(
            &seen.to_string(),
            &["claims the instance by itself in about"],
            OLD_WORDING,
        );
    }

    /// A newer process with no rollback in its way claims at its next pass,
    /// so its refusal says nothing needs doing; so does an unclaimed
    /// instance's.
    #[test]
    fn a_newer_version_claims_by_itself() {
        let observed = live(owned_by("0.4.0"));
        let seen = observed.not_owner(OWN, GRACE);
        assert_eq!(seen.claims_at, Some(observed.observed_at));
        assert_says(
            &message(&observed),
            &["claims the instance by itself at its next standby poll"],
            OLD_WORDING,
        );
        let mut none = owned_by(OWN);
        none.owner = None;
        assert_says(
            &message(&none),
            &[
                "no Trellis version has claimed this instance",
                "next standby poll",
            ],
            OLD_WORDING,
        );
    }

    /// [`claims_in`] is zero exactly where [`decide`] claims, for a process
    /// that doesn't own the instance.
    #[test]
    fn claims_in_agrees_with_decide() {
        for owner in ["0.4.0", "0.6.0", "nonsense"] {
            for rollback in [false, true] {
                for live_owner in [false, true] {
                    for silent in [None, Some(0), Some(599), Some(600), Some(6_000)] {
                        let mut observed = owned_by(owner);
                        observed.by_rollback = rollback;
                        observed.silent_for = silent.map(Duration::from_secs);
                        if live_owner {
                            observed = live(observed);
                        }
                        let claims = matches!(decide(OWN, &observed, GRACE), Verdict::Claim(_));
                        assert_eq!(
                            claims_in(OWN, &observed, GRACE) == Some(Duration::ZERO),
                            claims,
                            "{observed:?}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn about_rounds_up_to_the_second() {
        assert_eq!(about(Duration::from_millis(1)), "1 s");
        assert_eq!(about(Duration::from_secs(59)), "59 s");
        assert_eq!(about(Duration::from_secs(120)), "2 min");
        assert_eq!(about(Duration::from_secs(252)), "4 min 12 s");
    }
}
