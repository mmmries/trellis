//! Every error a case may log: why it is expected, and a line it stands for.
//!
//! An entry names its SQLSTATE, or the event's module and message, and which
//! sessions log it. Widen one only with a sample that needs it: a loose entry
//! hides the next bug behind a known one. An error only one tier provokes goes
//! in that tier's list, not in [`COMMON`].

use super::engine::EngineEvent;
use super::server::{DEADLOCK, ServerError, SessionKind};
use Rule::{Deadlock, Engine, Server};
use Why::{Expected, Pending};

/// One expected error.
#[derive(Debug)]
pub struct Allowed {
    pub why: Why,
    pub rule: Rule,
    /// A line the rule covers, as the log check prints it.
    pub sample: &'static str,
}

/// Why an error may appear.
#[derive(Debug)]
pub enum Why {
    /// Correct behaviour, or the harness's own doing.
    Expected(&'static str),
    /// Looks like a product bug, listed only so that the suite stays usable
    /// until it is fixed. Starts with the issue's number.
    Pending(&'static str),
}

/// What an entry covers. `*` in a pattern stands for any text.
///
/// An engine event that quotes a database error may match any such error: the
/// server logs it too, and the case is checked against that line.
#[derive(Debug)]
pub enum Rule {
    Server {
        sqlstate: &'static str,
        /// The sessions that may log it.
        sessions: &'static [SessionKind],
        /// `{name}` in it stands for a table or column of the case's own
        /// ([`is_case_name`]).
        message: &'static str,
        /// The report's `CONTEXT`, when that is what tells it apart.
        context: &'static str,
        /// Its `STATEMENT`, likewise.
        statement: &'static str,
    },
    /// A deadlock: the victim alone logs it, so the rule is on every session
    /// of the cycle, and one the log doesn't identify is never covered.
    Deadlock { between: &'static [SessionKind] },
    /// An engine event of `WARN` or `ERROR`.
    Engine {
        /// The module that logs it.
        target: &'static str,
        message: &'static str,
        /// Every other field, as `name=value`, by name.
        fields: &'static str,
    },
}

impl Allowed {
    pub fn covers_server(&self, error: &ServerError) -> bool {
        match &self.rule {
            Rule::Server {
                sqlstate,
                sessions,
                message,
                context,
                statement,
            } => {
                error.sqlstate == *sqlstate
                    && error.sqlstate != DEADLOCK
                    && sessions.contains(&error.session.kind())
                    && matches_named(message, &error.message)
                    && matches(context, &error.context)
                    && matches(statement, &error.statement)
            }
            Rule::Deadlock { between } => {
                error.sqlstate == DEADLOCK
                    && !error.deadlocked.is_empty()
                    && error
                        .deadlocked
                        .iter()
                        .all(|s| s.as_ref().is_some_and(|s| between.contains(&s.kind())))
            }
            Rule::Engine { .. } => false,
        }
    }

    pub fn covers_engine(&self, event: &EngineEvent) -> bool {
        match &self.rule {
            Rule::Engine {
                target,
                message,
                fields,
            } => {
                matches(target, &event.target)
                    && matches(message, &event.message)
                    && matches(fields, &event.fields)
            }
            Rule::Server { .. } | Rule::Deadlock { .. } => false,
        }
    }
}

/// Whether `text` is `pattern`, `*` standing for any text.
fn matches(pattern: &str, text: &str) -> bool {
    let mut parts = pattern.split('*');
    let first = parts.next().unwrap_or_default();
    let Some(mut rest) = text.strip_prefix(first) else {
        return false;
    };
    let mut parts = parts.peekable();
    if parts.peek().is_none() {
        return rest.is_empty();
    }
    while let Some(part) = parts.next() {
        if parts.peek().is_none() {
            return rest.ends_with(part);
        }
        let Some(at) = rest.find(part) else {
            return false;
        };
        rest = &rest[at + part.len()..];
    }
    true
}

/// [`matches`], with the word at `{name}` a name of the case's own.
fn matches_named(pattern: &str, text: &str) -> bool {
    let Some((before, after)) = pattern.split_once("{name}") else {
        return matches(pattern, text);
    };
    text.strip_prefix(before).is_some_and(|rest| {
        let (name, rest) = rest.split_at(rest.find(' ').unwrap_or(rest.len()));
        is_case_name(name) && matches(after, rest)
    })
}

/// Whether `name`, bare or after an alias, is one the generators give a table
/// or a column: `t0`, `t0_p1`, `C1`, `c6_`, `ja`, `x`, or the `C1_away` a rename
/// makes of it. No word in one is longer than two letters, where Trellis's own
/// tables and columns have one that is, or start with `_`, or are an `id`.
fn is_case_name(name: &str) -> bool {
    let name = name.trim_matches('"').rsplit('.').next().unwrap_or(name);
    let name = name.strip_suffix("_away").unwrap_or(name);
    let short = |word: &str| {
        let number = word.trim_start_matches(|c: char| c.is_ascii_alphabetic());
        word.len() - number.len() <= 2 && number.bytes().all(|b| b.is_ascii_digit())
    };
    name.starts_with(|c: char| c.is_ascii_alphabetic())
        && name != "id"
        && name.split('_').all(short)
}

const ENGINE: &[SessionKind] = &[SessionKind::Engine, SessionKind::Build];
const BUILD: &[SessionKind] = &[SessionKind::Build];
const APP: &[SessionKind] = &[SessionKind::App];
const HARNESS: &[SessionKind] = &[SessionKind::Harness];
const BACKGROUND: &[SessionKind] = &[SessionKind::Background];
const EVERYONE: &[SessionKind] = &[
    SessionKind::Engine,
    SessionKind::Build,
    SessionKind::App,
    SessionKind::Harness,
];

/// Expected in every tier.
pub const COMMON: &[Allowed] = &[
    refused_op(
        "23505",
        "duplicate key value violates unique constraint \"*\"",
        r#"2027-01-01 10:54:18.780 PST [763415] backend=client backend db=trellis_test_763183-2 user=app_owner app=app state=23505 ERROR:  duplicate key value violates unique constraint "t0_pkey"
DETAIL:  Key (c0)=(1) already exists.
STATEMENT:  insert into "t0" ("c0", "C1") values ($1::text::bigint, $2::text::numeric)"#,
    ),
    refused_op(
        "23514",
        "no partition of relation \"*\" found for row",
        r#"2027-01-01 11:25:23.607 PST [1396404] backend=client backend db=trellis_test_1391234-9 user=app_owner app=app state=23514 ERROR:  no partition of relation "t0" found for row
DETAIL:  Partition key of the failing row contains (c6_) = (1).
STATEMENT:  insert into "t0" ("c0", "c6_") values ($1::text::bigint, $2::text::bigint)"#,
    ),
    refused_op(
        "23514",
        "new row for relation \"*\" violates partition constraint",
        r#"2027-01-01 10:54:22.825 PST [763834] backend=client backend db=trellis_test_763183-5 user=app_owner app=app state=23514 ERROR:  new row for relation "t0_p1" violates partition constraint
DETAIL:  Failing row contains (1, null, 96.00, f, t, null, 0).
STATEMENT:  update "t0_p1" set "c6_"=$1::text::bigint where "c0"=$2::text::bigint"#,
    ),
    // `DETACH ... CONCURRENTLY` leaves the old bound as a `CHECK`.
    refused_op(
        "23514",
        "new row for relation \"*\" violates check constraint \"*\"",
        r#"2027-01-01 11:26:43.088 PST [1500378] backend=client backend db=d-1 user=app_owner app=app state=23514 ERROR:  new row for relation "t0_p2" violates check constraint "t0_p2_c6__check"
DETAIL:  Failing row contains (1, 2).
STATEMENT:  insert into t0_p2 values (1,2)"#,
    ),
    refused_op(
        "23514",
        "partition constraint of relation \"*\" is violated by some row",
        r#"2027-01-01 11:26:43.086 PST [1500378] backend=client backend db=d-1 user=app_owner app=app state=23514 ERROR:  partition constraint of relation "t0_p2" is violated by some row
STATEMENT:  alter table t0 attach partition t0_p2 for values from (20) to (30)"#,
    ),
    refused_op(
        "23514",
        "updated partition constraint for default partition \"*\" would be violated by some row",
        r#"2027-01-01 11:26:43.078 PST [1500378] backend=client backend db=d-1 user=app_owner app=app state=23514 ERROR:  updated partition constraint for default partition "t0_d" would be violated by some row
STATEMENT:  create table t0_p1 partition of t0 for values from (10) to (20)"#,
    ),
    Allowed {
        why: Expected(
            "the application's own SERIALIZABLE or REPEATABLE READ transactions, which the \
             harness runs again; capture writes inside them, so it can be where one fails",
        ),
        rule: Server {
            sqlstate: "40001",
            sessions: APP,
            message: "could not serialize access due to *",
            context: "*",
            statement: "*",
        },
        sample: r#"2027-01-01 10:59:49.694 PST [789206] backend=client backend db=trellis_test_786295-20 user=app_owner app=app state=40001 ERROR:  could not serialize access due to read/write dependencies among transactions
DETAIL:  Reason code: Canceled on identification as a pivot, during write.
HINT:  The transaction might succeed if retried.
STATEMENT:  delete from "mm" where "id"=$1::text::bigint"#,
    },
    Allowed {
        why: Expected(
            "two of the application's own transactions, which the harness runs again. No \
             session of Trellis may be in the cycle",
        ),
        rule: Deadlock { between: APP },
        sample: r#"2027-01-01 11:19:48.602 PST [1103923] backend=client backend db=trellis_test_1103810-2 user=app_owner app=[unknown] state=00000 LOG:  connection authorized: user=app_owner database=trellis_test_1103810-2 application_name=app
2027-01-01 11:19:48.604 PST [1103925] backend=client backend db=trellis_test_1103810-2 user=app_owner app=[unknown] state=00000 LOG:  connection authorized: user=app_owner database=trellis_test_1103810-2 application_name=app
2027-01-01 11:19:49.689 PST [1103925] backend=client backend db=trellis_test_1103810-2 user=app_owner app=app state=40P01 ERROR:  deadlock detected
DETAIL:  Process 1103925 waits for ShareLock on transaction 779; blocked by process 1103923.
	Process 1103923 waits for ShareLock on transaction 780; blocked by process 1103925.
	Process 1103925: select from t where k = 1 for update
	Process 1103923: select from t where k = 2 for update; commit
HINT:  See server log for query details.
CONTEXT:  while locking tuple (0,1) in relation "t"
STATEMENT:  select from t where k = 1 for update"#,
    },
    Allowed {
        why: Expected(
            "retiring a ring slot skips one a writer still holds, and tries again next pass; \
             the harness's own retirer does the same",
        ),
        rule: Server {
            sqlstate: "55P03",
            sessions: &[SessionKind::Engine, SessionKind::Harness],
            message: "could not obtain lock on relation \"seg_*\"",
            context: "",
            statement: "lock table seg_* in access exclusive mode nowait",
        },
        sample: r#"2027-01-01 10:59:24.411 PST [787012] backend=client backend db=trellis_test_786295-7 user=trellis_runner app=trellis state=55P03 ERROR:  could not obtain lock on relation "seg_1"
STATEMENT:  lock table seg_1 in access exclusive mode nowait"#,
    },
    Allowed {
        why: Expected(
            "collecting a target's dead rows skips a hidden table something has locked, and \
             tries again next pass",
        ),
        rule: Server {
            sqlstate: "55P03",
            sessions: ENGINE,
            message: "could not obtain lock on relation \"*\"",
            context: "",
            statement: "lock table * in row exclusive mode nowait; set local enable_seqscan = off; \
                        set local enable_bitmapscan = off",
        },
        sample: r#"2027-01-01 11:09:06.683 PST [809543] backend=client backend db=trellis_test_809365-2 user=trellis_runner app=trellis state=55P03 ERROR:  could not obtain lock on relation "trellis.join1_2_m"
STATEMENT:  lock table trellis.join1_2_m in row exclusive mode nowait; set local enable_seqscan = off; set local enable_bitmapscan = off"#,
    },
    Allowed {
        why: Expected("and one whose definition was dropped since it listed them"),
        rule: Server {
            sqlstate: "42P01",
            sessions: ENGINE,
            message: "relation \"*\" does not exist",
            context: "",
            statement: "lock table * in row exclusive mode nowait; set local enable_seqscan = off; \
                        set local enable_bitmapscan = off",
        },
        sample: r#"2027-01-02 00:23:44.614 PST [933657] backend=client backend db=trellis_test_895435-4 user=postgres app=trellis state=42P01 ERROR:  relation "trellis.agg_10" does not exist
STATEMENT:  lock table trellis.agg_10 in row exclusive mode nowait; set local enable_seqscan = off; set local enable_bitmapscan = off"#,
    },
    Allowed {
        why: Expected("and it skips a definition an edit has locked"),
        rule: Server {
            sqlstate: "55P03",
            sessions: ENGINE,
            message: "could not obtain lock on row in relation \"transform_definitions\"",
            context: "",
            statement: "select 1 from transform_definitions where id = $1* for key share nowait",
        },
        sample: r#"2027-01-01 10:56:19.411 PST [787012] backend=client backend db=trellis_test_786295-7 user=trellis_runner app=trellis state=55P03 ERROR:  could not obtain lock on row in relation "transform_definitions"
STATEMENT:  select 1 from transform_definitions where id = $1 and status <> 'backfilling' and build is null for key share nowait"#,
    },
    Allowed {
        why: Expected(
            "capture's DDL waits for a source's lock in short attempts, so that writers don't \
             queue behind it",
        ),
        rule: Server {
            sqlstate: "55P03",
            sessions: ENGINE,
            message: "canceling statement due to lock timeout",
            context: "",
            statement: "lock table * in share row exclusive mode",
        },
        sample: r#"2027-01-01 11:27:56.302 PST [1581962] backend=client backend db=trellis_test_1420364-31 user=trellis_runner app=trellis state=55P03 ERROR:  canceling statement due to lock timeout
STATEMENT:  lock table "public"."mm" in share row exclusive mode"#,
    },
    Allowed {
        why: Expected("removing capture waits the same way, and for readers too"),
        rule: Server {
            sqlstate: "55P03",
            sessions: ENGINE,
            message: "canceling statement due to lock timeout",
            context: "",
            statement: "lock table * in access exclusive mode",
        },
        sample: r#"2027-01-02 00:26:57.800 PST [1159759] backend=client backend db=d-1 user=trellis_runner app=trellis state=55P03 ERROR:  canceling statement due to lock timeout
STATEMENT:  lock table "public"."mm" in access exclusive mode"#,
    },
    Allowed {
        why: Expected("and once an attempt holds the table, it waits for nothing else longer"),
        rule: Server {
            sqlstate: "55P03",
            sessions: ENGINE,
            message: "canceling statement due to lock timeout",
            context: "while deleting tuple * in relation \"capture_baselines\"",
            statement: "delete from capture_baselines where table_name = $1",
        },
        sample: r#"2027-01-02 07:19:01.661 PST [1150117] backend=client backend db=trellis_test_1144958-3 user=trellis_runner app=trellis state=55P03 ERROR:  canceling statement due to lock timeout
CONTEXT:  while deleting tuple (0,1) in relation "capture_baselines"
STATEMENT:  delete from capture_baselines where table_name = $1"#,
    },
    Allowed {
        why: Expected(
            "an operator's pause of a column reaches the columns that read it; a column that \
             pauses by itself says so on a line of its own",
        ),
        rule: Engine {
            target: "trellis::staging::quarantine",
            message: "column paused via cascade from an upstream pause",
            fields: "column=* transform=* upstream_column=* upstream_transform=*",
        },
        sample: "WARN trellis::staging::quarantine: column paused via cascade from an upstream \
                 pause {column=total transform=t3_r0 upstream_column=C4 upstream_transform=t3_r0}",
    },
    partition_read(
        "55P03",
        "canceling statement due to lock timeout",
        PARTITION_TREE,
        r#"2027-01-02 00:23:24.885 PST [914739] backend=client backend db=trellis_test_895436-7 user=trellis_runner app=trellis state=55P03 ERROR:  canceling statement due to lock timeout
STATEMENT:  with recursive t(oid, parent) as ( select 1) select t.oid::bigint, t.parent::bigint, pg_catalog.pg_get_expr(c.relpartbound, c.oid), p.partstrat::text from t"#,
    ),
    partition_read(
        "55P03",
        "canceling statement due to lock timeout",
        PARTITION_CONSTRAINTS,
        r#"2027-01-02 00:26:22.351 PST [1111129] backend=client backend db=d-1 user=trellis_runner app=trellis state=55P03 ERROR:  canceling statement due to lock timeout
STATEMENT:  select o::bigint, pg_get_partition_constraintdef(o) from unnest($1::bigint[]::oid[]) as o"#,
    ),
    partition_read(
        "XX000",
        "could not find tuple for parent of relation *",
        PARTITION_CONSTRAINTS,
        r#"2027-01-02 00:26:22.810 PST [1111128] backend=client backend db=d-1 user=trellis_runner app=trellis state=XX000 ERROR:  could not find tuple for parent of relation 16387
STATEMENT:  select o::bigint, pg_get_partition_constraintdef(o) from unnest($1::bigint[]::oid[]) as o"#,
    ),
    partition_read(
        "XX000",
        "could not open relation with OID *",
        PARTITION_CONSTRAINTS,
        r#"2027-01-02 00:26:24.635 PST [1111937] backend=client backend db=d-1 user=trellis_runner app=trellis state=XX000 ERROR:  could not open relation with OID 16390
STATEMENT:  select o::bigint, pg_get_partition_constraintdef(o) from unnest($1::bigint[]::oid[]) as o"#,
    ),
    Allowed {
        why: Expected("what the engine says of such a read that ran out of time"),
        rule: Engine {
            target: "trellis::capture::complement",
            message: "the partition sweep is blocked behind a lock on the tree; retrying next pass",
            fields: "table=*",
        },
        sample: "WARN trellis::capture::complement: the partition sweep is blocked behind a lock \
                 on the tree; retrying next pass {table=public.t0}",
    },
    Allowed {
        why: Expected(
            "and of a partition dropped while it read the tree, for which `pg_get_expr` returns \
             no bound; the next pass reads again",
        ),
        rule: Engine {
            target: "trellis::capture::complement",
            message: "the partition sweep can't read a bound: node * has no bound",
            fields: "table=*",
        },
        sample: "WARN trellis::capture::complement: the partition sweep can't read a bound: node \
                 17682 has no bound {table=public.t0}",
    },
    Allowed {
        why: Expected(
            "a build chunk gives up after a second rather than queue in front of a drain, and \
             runs again",
        ),
        rule: Server {
            sqlstate: "55P03",
            sessions: BUILD,
            message: "canceling statement due to lock timeout*",
            context: "*",
            statement: "*",
        },
        sample: r#"2027-01-02 00:33:41.118 PST [1561201] backend=client backend db=trellis_test_1316005-9 user=trellis_runner app=trellis build chunk state=55P03 ERROR:  canceling statement due to lock timeout
CONTEXT:  while locking tuple (0,13) in relation "join1_1_j"
STATEMENT:  select 1 from "trellis"."join1_1_j" j where j.ctid = any($1) order by j.position for update of j"#,
    },
    Allowed {
        why: Expected("what the engine says of it: no attempt is charged"),
        rule: Engine {
            target: "trellis::defs::chunk_queue",
            message: "backfill chunk failed; retrying it after a backoff",
            fields: "*charged=false *db error: ERROR: canceling statement due to lock timeout \
                     *failure=transient *",
        },
        sample: "WARN trellis::defs::chunk_queue: backfill chunk failed; retrying it after a \
                 backoff {attempt=1 charged=false chunk=the re-derive build's plan chunk_id=4 \
                 definition_id=1 error=re-derive build step failed: T0162: apply database error: \
                 db error: ERROR: canceling statement due to lock timeout (another transaction \
                 held a lock this statement needed; retry once that transaction ends) \
                 failure=transient max_charged=5 next_attempt_in_secs=1.0}",
    },
    Allowed {
        why: Expected(
            "a 1-1 `JOIN`'s fan-out gives up on a row a page or a build holds after the same second",
        ),
        rule: Server {
            sqlstate: "55P03",
            sessions: &[SessionKind::Engine],
            message: "canceling statement due to lock timeout",
            context: "while * tuple * in relation \"join1_*\"",
            statement: "*",
        },
        sample: r#"2027-01-02 00:33:41.118 PST [1561201] backend=client backend db=trellis_test_1316005-9 user=trellis_runner app=trellis state=55P03 ERROR:  canceling statement due to lock timeout
CONTEXT:  while locking tuple (0,7) in relation "join1_1_m"
STATEMENT:  select 1 from "trellis"."join1_1_m" m where m."k" = any($1) order by m."k" for update"#,
    },
    Allowed {
        why: Expected(
            "a 1-1 `JOIN`'s build page that read a row before its lock finds the row's join key \
             changed, and is planned again",
        ),
        rule: Engine {
            target: "trellis::defs::chunk_queue",
            message: "backfill chunk failed; retrying it after a backoff",
            fields: "*charged=false *error=re-derive build step failed: T0167: a join key of '*' \
                     moved between the page's unlocked read and its locks; retry the transaction \
                     failure=transient *",
        },
        sample: "WARN trellis::defs::chunk_queue: backfill chunk failed; retrying it after a \
                 backoff {attempt=1 charged=false chunk=the re-derive build's plan chunk_id=10 \
                 definition_id=2 error=re-derive build step failed: T0167: a join key of \
                 'public.j0_s0' moved between the page's unlocked read and its locks; retry the \
                 transaction failure=transient max_charged=5 next_attempt_in_secs=1.0}",
    },
    lost_chunk(
        "backfill chunk failed after its claim was reclaimed; its new holder retries it",
        "WARN trellis::defs::chunk_queue: backfill chunk failed after its claim was reclaimed; \
         its new holder retries it {chunk=the re-derive build's plan chunk_id=7 definition_id=1 \
         error=re-derive build step failed: T0167: a join key of 'trellis_targets.j0' moved \
         between the page's unlocked read and its locks; retry the transaction \
         failure=transient}",
    ),
    lost_chunk(
        "backfill chunk failed after its definition was frozen or resumed; discarded it",
        "WARN trellis::defs::chunk_queue: backfill chunk failed after its definition was frozen \
         or resumed; discarded it {chunk=the re-derive build's plan chunk_id=7 definition_id=1 \
         error=re-derive build step failed: T0167: a join key of 'public.j0' moved between the \
         page's unlocked read and its locks; retry the transaction failure=transient}",
    ),
    Allowed {
        why: Expected(
            "a build tries a cheaper statement first, which raises this on a value it can't \
             take; the general statement then runs",
        ),
        rule: Server {
            sqlstate: "22P02",
            sessions: BUILD,
            message: "invalid input syntax for type bigint: \"trellis: a value off its reference \
                      scale *\"",
            context: "",
            statement: "create temp table *",
        },
        sample: r#"2027-01-01 11:17:43.248 PST [1014577] backend=client backend db=trellis_test_995611-2 user=trellis_runner app=trellis build chunk state=22P02 ERROR:  invalid input syntax for type bigint: "trellis: a value off its reference scale 1"
STATEMENT:  create temp table "trellis_join_gm_3_9f031f40dbffb235" on commit drop as select 1"#,
    },
    Allowed {
        why: Expected(
            "the harness drops its connections and its engine client at the end of a case \
             without waiting for them, so a statement can lose its client",
        ),
        rule: Server {
            sqlstate: "08006",
            sessions: &[
                SessionKind::Engine,
                SessionKind::Build,
                SessionKind::Harness,
            ],
            message: "connection to client lost",
            context: "*",
            statement: "*",
        },
        sample: r#"2027-01-01 10:59:44.295 PST [789106] backend=client backend db=trellis_test_786295-18 user=trellis_runner app=trellis state=08006 FATAL:  connection to client lost"#,
    },
    Allowed {
        why: Expected(
            "the harness waits for the ring in slices, and a slice's end cancels its read; a \
             wait that runs out fails the case itself",
        ),
        rule: Server {
            sqlstate: "57014",
            sessions: HARNESS,
            message: "canceling statement due to statement timeout",
            context: "",
            statement: "select set_config('statement_timeout', *",
        },
        sample: r#"2027-01-01 11:32:32.380 PST [1840869] backend=client backend db=trellis_test_1839657-2 user=trellis_runner app=[unknown] state=57014 ERROR:  canceling statement due to statement timeout
STATEMENT:  select set_config('statement_timeout', case when kept between 1 and 643 then kept::text else '643' end, true) from (select 1) as in_force; select exists (select 1 from seg_0)"#,
    },
    Allowed {
        why: Expected(
            "a slice that ends just as its read does is reported after it, with no statement",
        ),
        rule: Server {
            sqlstate: "57014",
            sessions: HARNESS,
            message: "canceling statement due to statement timeout",
            context: "",
            statement: "",
        },
        sample: r#"2027-01-02 00:28:41.232 PST [1300130] backend=client backend db=trellis_test_1207111-13 user=trellis_runner app=[unknown] state=57014 ERROR:  canceling statement due to statement timeout"#,
    },
    Allowed {
        why: Expected("autovacuum gives way to a statement that wants its table's lock"),
        rule: Server {
            sqlstate: "57014",
            sessions: BACKGROUND,
            message: "canceling autovacuum task",
            context: "*automatic *",
            statement: "",
        },
        sample: r#"2027-01-01 11:20:36.294 PST [1114671] backend=autovacuum worker db= user= app= state=57014 ERROR:  canceling autovacuum task
CONTEXT:  while scanning block 3 of relation "public.t"
	automatic vacuum of table "postgres.public.t""#,
    },
    Allowed {
        why: Expected("dropping a database, or a restart, ends its autovacuum"),
        rule: Server {
            sqlstate: "57P01",
            sessions: BACKGROUND,
            message: "terminating autovacuum process due to administrator command",
            context: "*",
            statement: "",
        },
        sample: r#"2027-01-01 11:10:52.168 PST [817407] backend=autovacuum worker db= user= app= state=57P01 FATAL:  terminating autovacuum process due to administrator command
CONTEXT:  while vacuuming block 76 of relation "pg_catalog.pg_attribute""#,
    },
    Allowed {
        why: Expected("and it may have been sent to one that is gone by the time it starts"),
        rule: Server {
            sqlstate: "3D000",
            sessions: BACKGROUND,
            message: "database * does not exist",
            context: "",
            statement: "",
        },
        sample: r#"2027-01-02 08:40:30.832 PST [3397198] backend=autovacuum worker db= user= app= state=3D000 FATAL:  database 43060 does not exist"#,
    },
];

/// A pass's read of a partition tree's bounds, which `ALTER` and `DROP` of a
/// leaf block or change under it: it waits 250 ms, and the next pass reads
/// again.
const fn partition_read(
    sqlstate: &'static str,
    message: &'static str,
    statement: &'static str,
    sample: &'static str,
) -> Allowed {
    Allowed {
        why: Expected("the application's DDL on a partition has it locked, or has just dropped it"),
        rule: Server {
            sqlstate,
            sessions: ENGINE,
            message,
            context: "",
            statement,
        },
        sample,
    }
}

const PARTITION_TREE: &str =
    "with recursive t(oid, parent*pg_catalog.pg_get_expr(c.relpartbound, c.oid)*";
const PARTITION_CONSTRAINTS: &str =
    "select o::bigint, pg_get_partition_constraintdef(o) from unnest($1::bigint[]::oid[]) as o";

/// A build chunk whose work is another's by the time it fails, as when its
/// worker stalls past its claim. Only with a failure that a retry gets past.
const fn lost_chunk(message: &'static str, sample: &'static str) -> Allowed {
    Allowed {
        why: Expected("the chunk is no longer this worker's, and neither is its retry"),
        rule: Engine {
            target: "trellis::defs::chunk_queue",
            message,
            fields: "*failure=transient",
        },
        sample,
    }
}

/// A statement the program draws for Postgres to refuse. The refusal has no
/// `CONTEXT`: one raised inside capture isn't the statement's own.
const fn refused_op(
    sqlstate: &'static str,
    message: &'static str,
    sample: &'static str,
) -> Allowed {
    Allowed {
        why: Expected("the harness checks each op's outcome against the model's"),
        rule: Server {
            sqlstate,
            sessions: APP,
            message,
            context: "",
            statement: "*",
        },
        sample,
    }
}

/// The noise tier's DDL on a table nothing reads. The harness ignores its
/// outcome.
pub const NOISE: &[Allowed] = &[
    Allowed {
        why: Expected("the noise writes or drops a column it may have dropped, or never added"),
        rule: Server {
            sqlstate: "42703",
            sessions: APP,
            message: "column \"*\" of relation \"noise_untracked\" does not exist*",
            context: "",
            statement: "* \"noise_untracked\" *",
        },
        sample: r#"2027-01-01 11:24:16.161 PST [1356654] backend=client backend db=trellis_test_1347684-5 user=app_owner app=app state=42703 ERROR:  column "total" of relation "noise_untracked" does not exist at character 30
STATEMENT:  update "noise_untracked" set "total" = 'c' where "c0" = 5"#,
    },
    Allowed {
        why: Expected("the noise adds a column it may have added before"),
        rule: Server {
            sqlstate: "42701",
            sessions: APP,
            message: "column \"*\" of relation \"noise_untracked\" already exists",
            context: "",
            statement: "alter table \"noise_untracked\" add column \"*\" *",
        },
        sample: r#"2027-01-01 11:11:06.147 PST [819772] backend=client backend db=trellis_test_818086-8 user=app_owner app=app state=42701 ERROR:  column "c0" of relation "noise_untracked" already exists
STATEMENT:  alter table "noise_untracked" add column "c0" numeric"#,
    },
];

/// The server restarts of the operator tier and the restored copy.
pub const SERVER_RESTARTS: &[Allowed] = &[
    Allowed {
        why: Expected("the restart ends every session, whatever it is running"),
        rule: Server {
            sqlstate: "57P01",
            sessions: EVERYONE,
            message: "terminating connection due to administrator command",
            context: "*",
            statement: "*",
        },
        sample: r#"2027-01-01 10:55:13.912 PST [769433] backend=client backend db=trellis_test_769116-3 user=trellis_runner app=trellis build chunk state=57P01 FATAL:  terminating connection due to administrator command"#,
    },
    Allowed {
        why: Expected("everyone reconnects while the server is down; its name isn't known yet"),
        rule: Server {
            sqlstate: "57P03",
            sessions: EVERYONE,
            message: "the database system is *",
            context: "",
            statement: "",
        },
        sample: r#"2027-01-01 10:55:13.913 PST [769433] backend=client backend db=trellis_test_769116-3 user=trellis_runner app=[unknown] state=57P03 FATAL:  the database system is shutting down"#,
    },
    Allowed {
        why: Expected("the wake listener's session ended with the server; it opens another"),
        rule: Engine {
            target: "trellis::client",
            message: "wake listener's LISTEN connection closed; polling until it reopens",
            fields: "retry_in=*",
        },
        sample: "WARN trellis::client: wake listener's LISTEN connection closed; polling until it \
                 reopens {retry_in=250ms}",
    },
    lost_connection(
        "*: connection closed*",
        "WARN trellis::client: maintenance step failed; retrying {error=T0190: staging ring \
         database error: connection closed failures=1 step=seal}",
    ),
    lost_connection(
        "*: error connecting to server*",
        "WARN trellis::client: wake listener could not open its LISTEN connection; polling until \
         it does {error=T0225: postgres connection error: error connecting to server \
         retry_in=250ms}",
    ),
    lost_connection(
        "*: error communicating with the server*",
        "WARN trellis::client: maintenance step failed; retrying {error=T0224: failed to acquire \
         a connection: Error occurred while creating a new object: error communicating with the \
         server failures=1 step=join_fan_out}",
    ),
    lost_connection(
        "*: db error: FATAL: terminating connection due to administrator command*",
        "WARN trellis::client: maintenance step failed; retrying {error=T0198: capture DDL or \
         catalog read failed: db error: FATAL: terminating connection due to administrator command \
         failures=1 step=reconcile_source_tables}",
    ),
    lost_connection(
        "*: db error: FATAL: the database system is *",
        "WARN trellis::client: maintenance step failed; retrying {error=T0224: failed to acquire \
         a connection: Error occurred while creating a new object: db error: FATAL: the database \
         system is shutting down failures=1 step=self_check}",
    ),
    Allowed {
        why: Expected("the same, from an event that puts the error in its message"),
        rule: Engine {
            target: "trellis::capture::reconcile",
            message: "*; retrying next pass: T0198: capture DDL or catalog read failed: *",
            fields: "",
        },
        sample: "WARN trellis::capture::reconcile: the enum labels the definitions read could not \
                 be compared; retrying next pass: T0198: capture DDL or catalog read failed: db \
                 error: FATAL: terminating connection due to administrator command {}",
    },
];

/// An engine event whose `error` says that the server went away.
const fn lost_connection(fields: &'static str, sample: &'static str) -> Allowed {
    Allowed {
        why: Expected("what the engine was doing when the server went away; it tries again"),
        rule: Engine {
            target: "trellis::*",
            message: "*",
            fields,
        },
        sample,
    }
}

/// The operator tier's hold on every target.
pub const LOCK_TARGETS: &[Allowed] = &[Allowed {
    why: Expected("the operator's `LOCK` tries again while a drain holds one of the targets"),
    rule: Server {
        sqlstate: "55P03",
        sessions: HARNESS,
        message: "could not obtain lock on relation \"*\"",
        context: "",
        statement: "begin; lock table * in access exclusive mode nowait",
    },
    sample: r#"2027-01-02 00:26:22.400 PST [1111440] backend=client backend db=d-1 user=postgres app=[unknown] state=55P03 ERROR:  could not obtain lock on relation "trellis_targets.t1"
STATEMENT:  begin; lock table "trellis_targets"."t1", "trellis_targets"."t2" in access exclusive mode nowait"#,
}];

/// The `SIGKILL` of a real engine process.
pub const CRASH: &[Allowed] = &[Allowed {
    why: Expected("the test's own hook parks the drain for the kill"),
    rule: Engine {
        target: "trellis::staging::apply",
        message: "TRELLIS_TEST_PAUSE_TRIGGER fired: pausing Phase 3 indefinitely before commit \
                  (test-only hook)",
        fields: "trigger_path=*",
    },
    sample: "WARN trellis::staging::apply: TRELLIS_TEST_PAUSE_TRIGGER fired: pausing Phase 3 \
             indefinitely before commit (test-only hook) {trigger_path=/tmp/pause}",
}];

/// The source DDL tier. Its judge checks that a definition whose source the
/// oracle can't read any more is paused, and why.
pub const SOURCE_DDL: &[Allowed] = &[
    Allowed {
        why: Expected("the oracle reads a table whose column the tier dropped"),
        rule: Server {
            sqlstate: "42703",
            sessions: HARNESS,
            message: "column {name} does not exist at character *",
            context: "",
            statement: "select *",
        },
        sample: r#"2027-01-01 11:09:47.933 PST [812936] backend=client backend db=trellis_test_809365-17 user=trellis_runner app=[unknown] state=42703 ERROR:  column ja.x does not exist at character 9
STATEMENT:  select ("ja"."x") from "public"."ja" join "public"."jb" on "ja"."k" = "jb"."k""#,
    },
    Allowed {
        why: Expected("a page or a build that met the tier's rename or drop before the pass did"),
        rule: Server {
            sqlstate: "42P01",
            sessions: ENGINE,
            message: "relation {name} does not exist*",
            context: "",
            statement: "*",
        },
        sample: r#"2027-01-02 08:29:00.464 PST [2262302] backend=client backend db=trellis_test_2123808-225 user=trellis_runner app=trellis state=42P01 ERROR:  relation "public.t0" does not exist
STATEMENT:  select a.attname::text, pg_catalog.format_type(a.atttypid, a.atttypmod) from pg_catalog.pg_attribute a where a.attrelid = $1::text::regclass"#,
    },
    Allowed {
        why: Expected("the oracle reads a table that the tier dropped"),
        rule: Server {
            sqlstate: "42P01",
            sessions: HARNESS,
            message: "relation \"*\" does not exist at character *",
            context: "",
            statement: "select *",
        },
        sample: r#"2027-01-01 11:40:40.184 PST [2500714] backend=client backend db=trellis_test_2478954-13 user=trellis_runner app=[unknown] state=42P01 ERROR:  relation "public.t1" does not exist at character 21
STATEMENT:  select ("c_8") from "public"."t1""#,
    },
    definition_paused(
        "WARN trellis::staging::quarantine: definition paused: the table public.t0 no longer \
         exists at that name {table=public.t0 transform_id=1}",
    ),
    Allowed {
        why: Expected(
            "a `RESUME` that waits for its upstream is refused once the upstream is live, and \
             the judge checks with which code",
        ),
        rule: Engine {
            target: "trellis::staging::quarantine",
            message: "a requested resume ended: the resume was refused: define would refuse the \
                      definition as the schema stands now: T0*",
            fields: "transform_id=*",
        },
        sample: "WARN trellis::staging::quarantine: a requested resume ended: the resume was \
                 refused: define would refuse the definition as the schema stands now: T0062: \
                 definition failed validation: ON joins on ja.t (numeric(16,2)). Fix that and \
                 resume it again, or drop the definition and define it again {transform_id=2}",
    },
    Allowed {
        why: Expected("the tier rewrites a column's values with DDL, which fires no trigger"),
        rule: Engine {
            target: "trellis::capture::baseline",
            message: "a DDL changed what a read column holds without firing a capture trigger; \
                      rebuilding the table's readers",
            fields: "cause=* columns=* readers=* table=*",
        },
        sample: "WARN trellis::capture::baseline: a DDL changed what a read column holds without \
                 firing a capture trigger; rebuilding the table's readers {cause=column_changed \
                 columns=[\"C1\"] readers=[\"trellis_targets.t3\"] table=public.t0}",
    },
    Allowed {
        why: Expected("the tier drops a source table with changes still staged"),
        rule: Engine {
            target: "trellis::staging::apply",
            message: "source table no longer exists; purging its staged rows and retrying \
                      without it",
            fields: "seg_seq=* source_table=*",
        },
        sample: "WARN trellis::staging::apply: source table no longer exists; purging its staged \
                 rows and retrying without it {seg_seq=3 source_table=public.t0}",
    },
    Allowed {
        why: Expected("the tier drops a primary key"),
        rule: Engine {
            target: "trellis::capture::reconcile",
            message: "capture of a source table failed; retrying next pass",
            fields: "error=T0113: table * has no primary key, so it can't be captured table=*",
        },
        sample: "WARN trellis::capture::reconcile: capture of a source table failed; retrying \
                 next pass {error=T0113: table public.t0 has no primary key, so it can't be \
                 captured table=public.t0}",
    },
    Allowed {
        why: Expected("everything that reads a table without a usable key is paused already"),
        rule: Engine {
            target: "trellis::staging::apply",
            message: "every definition reading this table is frozen and its key can't be used; \
                      skipping its changes",
            fields: "error=T01* src_table=*",
        },
        sample: "WARN trellis::staging::apply: every definition reading this table is frozen and \
                 its key can't be used; skipping its changes {error=T0121: source table \
                 'public.jb' has primary key id (numeric) src_table=public.jb}",
    },
    unusable_key(
        "error=T0113: source table * has no primary key. *",
        "ERROR trellis::staging::apply: halting failure; paused every definition it reaches \
         until resumed, and retrying the page without them {error=T0113: source table \
         'public.t2' has no primary key. Name the key Trellis keys it by with KEY (column, ...) \
         directly after the table paused=[\"t5\"] seg_seq=2}",
    ),
    unusable_key(
        "error=T0118: table * has no valid primary key or unique index over the key Trellis \
         recorded for it *",
        "ERROR trellis::staging::apply: halting failure; paused every definition it reaches \
         until resumed, and retrying the page without them {error=T0118: table 'public.t2' has \
         no valid primary key or unique index over the key Trellis recorded for it (C14), and \
         Trellis doesn't key its rows by another one paused=[\"t5\"] seg_seq=2}",
    ),
    unusable_key(
        "error=T0121: source table * has primary key *",
        "ERROR trellis::staging::apply: halting failure; paused every definition it reaches \
         until resumed, and retrying the page without them {error=T0121: source table \
         'public.jb' has primary key id (numeric) paused=[\"j0\"] seg_seq=2}",
    ),
    old_text(
        "with raw as (select x::jsonb as r from unnest($1::text[]) as u(x))*",
        r#"2027-01-01 23:17:04.896 PST [599998] backend=client backend db=trellis_test_596884-16 user=trellis_runner app=trellis state=22P02 ERROR:  invalid input syntax for type integer: "24.00"
STATEMENT:  with raw as (select x::jsonb as r from unnest($1::text[]) as u(x))"#,
    ),
    old_text(
        "insert into * from unnest($1::text[], $2::text[]::jsonb[]) as v(__p0, *",
        r#"2027-01-01 23:18:37.071 PST [676653] backend=client backend db=trellis_test_596884-238 user=trellis_runner app=trellis state=22P02 ERROR:  invalid input syntax for type integer: "20.00"
STATEMENT:  insert into "public"."t1" ("c0", "total") select v.__p0::bigint, (s."C1" + s."c_2") from unnest($1::text[], $2::text[]::jsonb[]) as v(__p0, __img)"#,
    ),
    old_text(
        "select * from unnest(array[$1::text]::text[]::jsonb[]) as v(*",
        r#"2027-01-01 23:18:37.089 PST [676653] backend=client backend db=trellis_test_596884-238 user=trellis_runner app=trellis state=22P02 ERROR:  invalid input syntax for type integer: "20.00"
STATEMENT:  select (((s."C1" + s."c_2"))::numeric)::text from unnest(array[$1::text]::text[]::jsonb[]) as v(__img)"#,
    ),
    Allowed {
        why: Expected("the tier takes a read column's name away until a later pass or event"),
        rule: Server {
            sqlstate: "42703",
            sessions: ENGINE,
            message: "column {name} does not exist at character *",
            context: "",
            statement: "*",
        },
        sample: r#"2027-01-01 23:18:39.015 PST [675425] backend=client backend db=trellis_test_596884-234 user=trellis_runner app=trellis state=42703 ERROR:  column s.C1 does not exist at character 87
HINT:  Perhaps you meant to reference the column "s.C4".
STATEMENT:  insert into "public"."t1" ("c0", "total") select v.__p0::bigint, (s."C1" + s."c_2")"#,
    },
    Allowed {
        why: Expected("a drain that met the tier's DDL before the pass did"),
        rule: Engine {
            target: "trellis::client",
            message: "drain failed; released its claims to retry",
            fields: "*class=Isolate *error=T0162: apply database error: db error: ERROR: * \
                     segments=*",
        },
        sample: "WARN trellis::client: drain failed; released its claims to retry {buckets=1:[0] \
                 claimant=trellis-forge-1-2-app-0 class=Isolate collapsed=0 error=T0162: apply \
                 database error: db error: ERROR: invalid input syntax for type integer: \
                 \"24.00\" segments=[1]}",
    },
    Allowed {
        why: Expected("that drain charges the keys it fails on"),
        rule: Engine {
            target: "trellis::staging::apply",
            message: "isolation pinned the failure on key(s) still below the death threshold; \
                      charged one death each and surfacing the original failure",
            fields: "charged=* error=T0162: apply database error: db error: ERROR: * seg_seq=* \
                     threshold=*",
        },
        sample: "WARN trellis::staging::apply: isolation pinned the failure on key(s) still \
                 below the death threshold; charged one death each and surfacing the original \
                 failure {charged=t1: public.t0 key=3 (1/5 deaths), t2: public.t0 key=3 (1/5 \
                 deaths) error=T0162: apply database error: db error: ERROR: column t.C1 does \
                 not exist HINT: Perhaps you meant to reference the column \"t.C4\". seg_seq=3 \
                 threshold=5}",
    },
    Allowed {
        why: Expected("the change fails in every definition that reads the column"),
        rule: Engine {
            target: "trellis::staging::quarantine",
            message: "a key fails alone, but not in any one definition's apply; charging nothing",
            fields: "error=T0162: apply database error: db error: ERROR: * key=* seg_seq=* \
                     src_table=*",
        },
        sample: "WARN trellis::staging::quarantine: a key fails alone, but not in any one \
                 definition's apply; charging nothing {error=T0162: apply database error: db \
                 error: ERROR: invalid input syntax for type integer: \"20.00\" key=2 \
                 seg_seq=2 src_table=public.t0}",
    },
    Allowed {
        why: Expected("the isolation of that drain leaves the keys it found out"),
        rule: Engine {
            target: "trellis::staging::apply",
            message: "batch leaves already-poisoned keys out of the definitions they're poisoned \
                      for, parking this batch's own contribution for each",
            fields: "parked=*",
        },
        sample: "WARN trellis::staging::apply: batch leaves already-poisoned keys out of the \
                 definitions they're poisoned for, parking this batch's own contribution for each \
                 {parked=1}",
    },
    Allowed {
        why: Expected("a build started while the column's name was away"),
        rule: Engine {
            target: "trellis::defs::chunk_queue",
            message: "backfill chunk failed; retrying it after a backoff",
            fields: "*error=re-derive build step failed: T0162: apply database error: db error: \
                     ERROR: column * does not exist*failure=unnarrowable *",
        },
        sample: "WARN trellis::defs::chunk_queue: backfill chunk failed; retrying it after a \
                 backoff {attempt=1 charged=true chunk=the re-derive build's plan chunk_id=7 \
                 definition_id=1 error=re-derive build step failed: T0162: apply database error: \
                 db error: ERROR: column t.t does not exist failure=unnarrowable max_charged=5 \
                 next_attempt_in_secs=1.0}",
    },
    Allowed {
        why: Pending(OLD_IMAGES_FAIL_A_REBUILD),
        rule: Server {
            sqlstate: "22P02",
            sessions: BUILD,
            message: "invalid input syntax for type *: \"*\"",
            context: "",
            statement: "select distinct __trellis_ring::text from *",
        },
        sample: r#"2027-01-01 23:17:05.991 PST [600153] backend=client backend db=trellis_test_596884-16 user=trellis_runner app=trellis build chunk state=22P02 ERROR:  invalid input syntax for type integer: "24.00"
STATEMENT:  select distinct __trellis_ring::text from (select s."c6_"::numeric as "c6_" from (select i.img as __i from "trellis".seg_0 r"#,
    },
    Allowed {
        why: Pending(OLD_IMAGES_FAIL_A_REBUILD),
        rule: Engine {
            target: "trellis::defs::chunk_queue",
            message: "backfill chunk failed; retrying it after a backoff",
            fields: "*chunk=the re-derive build's plan *error=re-derive build step failed: \
                     T0162: apply database error: db error: ERROR: invalid input syntax for type \
                     *failure=data *",
        },
        sample: "WARN trellis::defs::chunk_queue: backfill chunk failed; retrying it after a \
                 backoff {attempt=1 charged=true chunk=the re-derive build's plan chunk_id=3 \
                 definition_id=2 error=re-derive build step failed: T0162: apply database error: \
                 db error: ERROR: invalid input syntax for type bigint: \"0.00\" failure=data \
                 max_charged=5 next_attempt_in_secs=1.0}",
    },
];

/// An aggregate's rebuild, or the build its `RESUME` starts, casts the images
/// the ring holds from before a retype to the new type.
const OLD_IMAGES_FAIL_A_REBUILD: &str = "#2588: each failure is charged, so an open transaction that keeps those images in the ring for \
     some 12 seconds pauses a definition that is still valid";

/// A drain that reads a change captured before the tier retyped a column: the
/// image holds the old type's text, until the pass pauses or rebuilds what
/// reads it.
const fn old_text(statement: &'static str, sample: &'static str) -> Allowed {
    Allowed {
        why: Expected("a change captured before a retype holds the old type's text"),
        rule: Server {
            sqlstate: "22P02",
            sessions: ENGINE,
            message: "invalid input syntax for type *: \"*\"",
            context: "",
            statement,
        },
        sample,
    }
}

/// A drain pausing what reads a table whose key the tier changed, when it
/// gets there before the capture pass does.
const fn unusable_key(fields: &'static str, sample: &'static str) -> Allowed {
    Allowed {
        why: Expected("the tier drops a key, or gives one a type that can't be one"),
        rule: Engine {
            target: "trellis::staging::apply",
            message: HALTED,
            fields,
        },
        sample,
    }
}

/// A definition paused with its reason, in a tier whose judge checks which
/// definitions are paused and why.
const fn definition_paused(sample: &'static str) -> Allowed {
    Allowed {
        why: Expected("the tier's DDL pauses definitions, and the judge checks each one's reason"),
        rule: Engine {
            target: "trellis::*",
            message: "definition paused: *",
            fields: "table=* transform_id=*",
        },
        sample,
    }
}

/// What a drain logs when it pauses the definitions a failure reaches.
const HALTED: &str = "halting failure; paused every definition it reaches until resumed, and \
                      retrying the page without them";

/// The privileges tier: what the engine may no longer read or write, and the
/// halts that follow. The judge checks which definitions are paused and why.
pub const PRIVILEGES: &[Allowed] = &[
    Allowed {
        why: Expected("the tier revokes a privilege or gives a table to another owner"),
        rule: Server {
            sqlstate: "42501",
            sessions: ENGINE,
            message: "permission denied for table {name}",
            context: "",
            statement: "*",
        },
        sample: r#"2027-01-01 11:08:53.604 PST [808513] backend=client backend db=trellis_test_807756-4 user=trellis_runner app=trellis state=42501 ERROR:  permission denied for table t1
STATEMENT:  delete from "trellis_targets"."t1" as t returning t."c0"::text"#,
    },
    Allowed {
        why: Expected("the tier revokes `USAGE` on the schema of the sources"),
        rule: Server {
            sqlstate: "42501",
            sessions: ENGINE,
            message: "permission denied for schema public*",
            context: "",
            statement: "*",
        },
        sample: r#"2027-01-02 00:31:07.433 PST [1404100] backend=client backend db=d-1 user=trellis_runner app=trellis state=42501 ERROR:  permission denied for schema public at character 20
STATEMENT:  select s.ctid from "public"."t0" as s"#,
    },
    Allowed {
        why: Expected("the tier's own trigger on a target writes a table Trellis may not"),
        rule: Server {
            sqlstate: "42501",
            sessions: ENGINE,
            message: "permission denied for table gen_refused",
            context: "*PL/pgSQL function public.gen_refused_write() *",
            statement: "*",
        },
        sample: r#"2027-01-02 00:28:12.101 PST [1290110] backend=client backend db=trellis_test_1207111-2 user=trellis_runner app=trellis state=42501 ERROR:  permission denied for table gen_refused
CONTEXT:  SQL statement "INSERT INTO public.gen_refused VALUES (1)"
	PL/pgSQL function public.gen_refused_write() line 1 at SQL statement
STATEMENT:  insert into "public"."t1" ("c0", "total") select 1, 2"#,
    },
    Allowed {
        why: Expected("the tier turns on row-level security"),
        rule: Server {
            sqlstate: "42501",
            sessions: ENGINE,
            message: "query would be affected by row-level security policy for table {name}",
            context: "",
            statement: "*",
        },
        sample: r#"2027-01-01 11:08:58.951 PST [808812] backend=client backend db=trellis_test_807756-6 user=trellis_runner app=trellis state=42501 ERROR:  query would be affected by row-level security policy for table "t1"
HINT:  To disable the policy for the table's owner, use ALTER TABLE NO FORCE ROW LEVEL SECURITY.
STATEMENT:  with sg as (select 1) select 1"#,
    },
    definition_paused(
        "WARN trellis::staging::schema_change: definition paused: row-level security on \
         public.t1 applies to role trellis_runner {table=public.t1 transform_id=1}",
    ),
    Allowed {
        why: Expected("a drain refused a table pauses what reads or writes it"),
        rule: Engine {
            target: "trellis::staging::apply",
            message: HALTED,
            fields: "error=T0162: apply database error: db error: ERROR: * paused=* seg_seq=*",
        },
        sample: "ERROR trellis::staging::apply: halting failure; paused every definition it \
                 reaches until resumed, and retrying the page without them {error=T0162: apply \
                 database error: db error: ERROR: permission denied for table t1 \
                 paused=[\"t1\"] seg_seq=4}",
    },
    Allowed {
        why: Expected("so does one refused the schema while it reads the target's columns"),
        rule: Engine {
            target: "trellis::staging::apply",
            message: HALTED,
            fields: "error=T0123: target-table DDL database error: db error: ERROR: permission \
                     denied for schema public paused=* seg_seq=*",
        },
        sample: "ERROR trellis::staging::apply: halting failure; paused every definition it \
                 reaches until resumed, and retrying the page without them {error=T0123: \
                 target-table DDL database error: db error: ERROR: permission denied for schema \
                 public paused=[\"t1\", \"t2\"] seg_seq=4}",
    },
    Allowed {
        why: Expected("a build is refused its source, and retries until it is paused"),
        rule: Engine {
            target: "trellis::defs::chunk_queue",
            message: "backfill chunk failed; retrying it after a backoff",
            fields: "attempt=* error=*: db error: ERROR: permission denied for * failure=*",
        },
        sample: "WARN trellis::defs::chunk_queue: backfill chunk failed; retrying it after a \
                 backoff {attempt=1 charged=true chunk=the re-derive build's plan chunk_id=2 \
                 definition_id=2 error=re-derive build step failed: T0159: calculated-field alias \
                 substitution error: direct backfill database error: db error: ERROR: permission \
                 denied for table t0 failure=unnarrowable max_charged=5 next_attempt_in_secs=1.0}",
    },
    Allowed {
        why: Expected(
            "a target's trigger is refused a table no definition names, so there is nothing to \
             pause; the page is held up until the trigger goes",
        ),
        rule: Engine {
            target: "trellis::client",
            message: "drain failed; released its claims to retry",
            fields: "*class=Halting * error=T0162: apply database error: db error: ERROR: \
                     permission denied for * segments=*",
        },
        sample: "WARN trellis::client: drain failed; released its claims to retry {buckets=4:[0] \
                 claimant=trellis-forge-185227-cddba548f36e05c1-app-0 class=Halting collapsed=0 \
                 error=T0162: apply database error: db error: ERROR: permission denied for table \
                 gen_refused segments=[4]}",
    },
    Allowed {
        why: Expected("the tier revokes a schema's `USAGE`"),
        rule: Engine {
            target: "trellis::staging::halt",
            message: "the staging pass halted every definition reading or writing a table in a \
                      schema its role lacks USAGE on; paused them until resumed, and leaving \
                      those tables out",
            fields: "paused=* refused=*",
        },
        sample: "ERROR trellis::staging::halt: the staging pass halted every definition reading \
                 or writing a table in a schema its role lacks USAGE on; paused them until \
                 resumed, and leaving those tables out {paused=[\"t1\", \"t2\"] \
                 refused={\"public.t0\", \"public.t1\", \"public.t2\"}}",
    },
    Allowed {
        why: Expected("so does a refused read of a source"),
        rule: Engine {
            target: "trellis::staging::schema_change",
            message: "definition halted: a capture re-read was refused",
            fields: "target=*",
        },
        sample: "WARN trellis::staging::schema_change: definition halted: a capture re-read was \
                 refused {target=t1}",
    },
    Allowed {
        why: Expected("nothing is left to apply those changes to"),
        rule: Engine {
            target: "trellis::staging::apply",
            message: "every definition reading this table is frozen, and the drain was refused a \
                      read or write; skipping its changes",
            fields: "src_table=*",
        },
        sample: "WARN trellis::staging::apply: every definition reading this table is frozen, and \
                 the drain was refused a read or write; skipping its changes \
                 {src_table=public.t0}",
    },
];

/// The held-key tier: fields that divide by zero, and the isolation table's
/// four ways to fail ([`crate::generate::isolation::FailKind`]).
pub const HELD_KEYS: &[Allowed] = &[
    Allowed {
        why: Expected(
            "a drawn row's field divides by zero, in the engine and where the oracle reads the \
             row by itself",
        ),
        rule: Server {
            sqlstate: "22012",
            sessions: &[
                SessionKind::Engine,
                SessionKind::Build,
                SessionKind::Harness,
            ],
            message: "division by zero",
            context: "",
            // `held_keys::raising_shape`.
            statement: "*/ (* - *)*",
        },
        sample: r#"2027-01-01 10:57:01.501 PST [779021] backend=client backend db=trellis_test_778633-2 user=trellis_runner app=trellis state=22012 ERROR:  division by zero
STATEMENT:  select (((s."C1" / (s."c_2" - 1::integer)))::numeric)::text from unnest(array[$1::text]::text[]::jsonb[]) as v(__img)"#,
    },
    Allowed {
        why: Expected("FailKind::FloatSum"),
        rule: Server {
            sqlstate: "22003",
            sessions: ENGINE,
            message: "\"*\" is out of range for type double precision",
            context: "",
            statement: "*\"iso_g\"*",
        },
        sample: r#"2027-01-01 10:57:01.501 PST [779021] backend=client backend db=trellis_test_778633-2 user=trellis_runner app=trellis state=22003 ERROR:  "200000000.0" is out of range for type double precision
STATEMENT:  insert into "public"."iso_d" ("iso_g", "s") select 1, 2"#,
    },
    Allowed {
        why: Expected("FailKind::IntervalInfinities"),
        rule: Server {
            sqlstate: "22008",
            sessions: ENGINE,
            message: "interval out of range",
            context: "",
            statement: "*\"iso_g\"*",
        },
        sample: r#"2027-01-01 10:57:01.501 PST [779021] backend=client backend db=trellis_test_778633-2 user=trellis_runner app=trellis state=22008 ERROR:  interval out of range
STATEMENT:  insert into "public"."iso_d" ("iso_g", "s") select 1, 2"#,
    },
    Allowed {
        why: Expected("FailKind::UniqueTarget"),
        rule: Server {
            sqlstate: "23505",
            sessions: ENGINE,
            message: "duplicate key value violates unique constraint \"iso_d_n_unique\"",
            context: "",
            statement: "*\"iso_d\"*",
        },
        sample: r#"2027-01-01 10:57:01.501 PST [779021] backend=client backend db=trellis_test_778633-2 user=trellis_runner app=trellis state=23505 ERROR:  duplicate key value violates unique constraint "iso_d_n_unique"
DETAIL:  Key (n)=(7) already exists.
STATEMENT:  insert into "public"."iso_d" ("id", "n") select 1, 7"#,
    },
    Allowed {
        why: Expected("FailKind::TriggerTarget"),
        rule: Server {
            sqlstate: "P0001",
            sessions: ENGINE,
            message: "iso_d refuses a second row of n = *",
            context: "PL/pgSQL function public.iso_d_refuse() *",
            statement: "*\"iso_d\"*",
        },
        sample: r#"2027-01-01 10:57:01.501 PST [779021] backend=client backend db=trellis_test_778633-2 user=trellis_runner app=trellis state=P0001 ERROR:  iso_d refuses a second row of n = 7
CONTEXT:  PL/pgSQL function public.iso_d_refuse() line 1 at RAISE
STATEMENT:  insert into "public"."iso_d" ("id", "n") select 1, 7"#,
    },
    Allowed {
        why: Expected("the key that fails is charged on its way to being held"),
        rule: Engine {
            target: "trellis::staging::apply",
            message: "isolation pinned the failure on key(s) still below the death threshold; \
                      charged one death each and surfacing the original failure",
            fields: "charged=* error=T0162: apply database error: db error: ERROR: division by \
                     zero seg_seq=* threshold=*",
        },
        sample: "WARN trellis::staging::apply: isolation pinned the failure on key(s) still below \
                 the death threshold; charged one death each and surfacing the original failure \
                 {charged=t0: public.t0 key=1 (1/3 deaths) error=T0162: apply database error: db \
                 error: ERROR: division by zero seg_seq=1 threshold=3}",
    },
    Allowed {
        why: Expected("the failed drain that charged it"),
        rule: Engine {
            target: "trellis::client",
            message: "drain failed; released its claims to retry",
            fields: "*class=Isolate*error=T0162: apply database error: db error: ERROR: division \
                     by zero segments=*",
        },
        sample: "WARN trellis::client: drain failed; released its claims to retry {buckets=1:[7] \
                 claimant=trellis-forge-1-2-app-0 class=Isolate collapsed=1 error=T0162: apply \
                 database error: db error: ERROR: division by zero segments=[1]}",
    },
    Allowed {
        why: Expected("the key is held for the definition that fails on it"),
        rule: Engine {
            target: "trellis::staging::quarantine",
            message: "evicting a key to the poison table for one definition; it crossed the \
                      row-level death threshold, and every other definition reading it keeps \
                      applying it",
            fields: "*last_error=T0162: apply database error: db error: ERROR: division by zero *",
        },
        sample: "WARN trellis::staging::quarantine: evicting a key to the poison table for one \
                 definition; it crossed the row-level death threshold, and every other definition \
                 reading it keeps applying it {key=1 last_error=T0162: apply database error: db \
                 error: ERROR: division by zero src_table=public.t0 transform=t0}",
    },
    Allowed {
        why: Expected("a 1-1 `JOIN` holds the row by itself, in a page or in a fan-out"),
        rule: Engine {
            target: "trellis::staging::join_one_to_one::held",
            message: "holding a row of a 1-1 JOIN's FROM table in quarantine: a field fails on *",
            fields: "*last_error=T0162: apply database error: db error: ERROR: division by zero*",
        },
        sample: "WARN trellis::staging::join_one_to_one::held: holding a row of a 1-1 JOIN's FROM \
                 table in quarantine: a field fails on the row its change writes; the page \
                 applies every other change {key=3 last_error=T0162: apply database error: db \
                 error: ERROR: division by zero src_table=public.ja transform=public.j0}",
    },
    Allowed {
        why: Expected("the page that holds it is applied again without it"),
        rule: Engine {
            target: "trellis::staging::apply",
            message: "isolated a key and poisoned it for the definition it fails in; retrying \
                      without it there",
            fields: "evicted=* seg_seq=*",
        },
        sample: "WARN trellis::staging::apply: isolated a key and poisoned it for the definition \
                 it fails in; retrying without it there {evicted=1 seg_seq=1}",
    },
    Allowed {
        why: Expected("later changes to a held key wait with it"),
        rule: Engine {
            target: "trellis::staging::apply",
            message: "batch leaves already-poisoned keys out of the definitions they're poisoned \
                      for, parking this batch's own contribution for each",
            fields: "parked=*",
        },
        sample: "WARN trellis::staging::apply: batch leaves already-poisoned keys out of the \
                 definitions they're poisoned for, parking this batch's own contribution for each \
                 {parked=1}",
    },
    Allowed {
        why: Expected("enough held keys pause the definition, and the judge wants that"),
        rule: Engine {
            target: "trellis::staging::quarantine",
            message: "whole-transform fuse tripped; quarantining",
            fields: "poisoned_count=* transform=*",
        },
        sample: "WARN trellis::staging::quarantine: whole-transform fuse tripped; quarantining \
                 {poisoned_count=5 transform=t1}",
    },
    Allowed {
        why: Expected("so do enough held rows of a `JOIN`'s field, for that field"),
        rule: Engine {
            target: "trellis::staging::quarantine",
            message: "column fuse tripped; pausing it and cascading the pause to its dependents",
            fields: "column=* last_error=division by zero transform=*",
        },
        sample: "WARN trellis::staging::quarantine: column fuse tripped; pausing it and cascading \
                 the pause to its dependents {column=raised last_error=division by zero \
                 transform=j0}",
    },
    Allowed {
        why: Expected("a build meets the same row"),
        rule: Engine {
            target: "trellis::defs::chunk_queue",
            message: "backfill chunk failure narrowed to one key; quarantined the key, and the \
                      build goes on without it",
            fields: "*error=re-derive build step failed: T0162: apply database error: db error: \
                     ERROR: division by zero failure=data *",
        },
        sample: "WARN trellis::defs::chunk_queue: backfill chunk failure narrowed to one key; \
                 quarantined the key, and the build goes on without it {attempt=1 chunk=key 3 \
                 chunk_id=4 definition_id=2 error=re-derive build step failed: T0162: apply \
                 database error: db error: ERROR: division by zero failure=data \
                 fuse_tripped=false key=3 next_attempt_in_secs=1.0}",
    },
    Allowed {
        why: Expected("the isolation pair: it pauses iso_d, and nothing else"),
        rule: Engine {
            target: "trellis::staging::apply",
            message: "a definition's share of the page fails alone though no key does; paused it \
                      until resumed, and retrying the page without it",
            fields: "*paused=[\"iso_d\"] seg_seq=*",
        },
        sample: "ERROR trellis::staging::apply: a definition's share of the page fails alone \
                 though no key does; paused it until resumed, and retrying the page without it \
                 {error=T0162: apply database error: db error: ERROR: interval out of range \
                 paused=[\"iso_d\"] seg_seq=7}",
    },
];

/// The `JOIN` tiers.
pub const JOINS: &[Allowed] = &[
    Allowed {
        why: Expected(
            "the harness's audit of a 1-1 `JOIN`'s hidden tables skips a read it can't lock \
             them for in time",
        ),
        rule: Server {
            sqlstate: "55P03",
            sessions: HARNESS,
            message: "canceling statement due to lock timeout",
            context: "",
            statement: HIDDEN_TABLES_AUDIT,
        },
        sample: r#"2027-01-01 11:24:52.956 PST [1375727] backend=client backend db=trellis_test_1105735-14 user=trellis_runner app=[unknown] state=55P03 ERROR:  canceling statement due to lock timeout
STATEMENT:  set local lock_timeout = '200ms'; lock table seg_0, seg_1, seg_2, seg_3, "public"."ja", "public"."jb", "trellis"."join1_1_r", "trellis"."join1_1_m", "trellis"."join1_1_j", "trellis_targets"."j0" in access share mode"#,
    },
    Allowed {
        why: Expected("and one of a definition whose resume has dropped them to build them again"),
        rule: Server {
            sqlstate: "42P01",
            sessions: HARNESS,
            message: "relation \"*\" does not exist",
            context: "",
            statement: HIDDEN_TABLES_AUDIT,
        },
        sample: r#"2027-01-01 11:21:09.682 PST [1129514] backend=client backend db=trellis_test_1105735-4 user=trellis_runner app=[unknown] state=42P01 ERROR:  relation "trellis.join1_2_r" does not exist
STATEMENT:  set local lock_timeout = '200ms'; lock table seg_0, seg_1, seg_2, seg_3, "public"."ja", "public"."jb", "trellis"."join1_2_r", "trellis"."join1_2_m", "trellis"."join1_2_j", "public"."j0_s0" in access share mode"#,
    },
];

/// [`crate::invariant`]'s lock on everything it reads.
const HIDDEN_TABLES_AUDIT: &str =
    "set local lock_timeout = '200ms'; lock table seg_0, * in access share mode";

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log_check::server::parse;

    const LISTS: [(&str, &[Allowed]); 9] = [
        ("COMMON", COMMON),
        ("NOISE", NOISE),
        ("SERVER_RESTARTS", SERVER_RESTARTS),
        ("LOCK_TARGETS", LOCK_TARGETS),
        ("CRASH", CRASH),
        ("SOURCE_DDL", SOURCE_DDL),
        ("PRIVILEGES", PRIVILEGES),
        ("HELD_KEYS", HELD_KEYS),
        ("JOINS", JOINS),
    ];

    /// What the sample of `entry` is: a server error or an engine event.
    fn covers(rule: &Allowed, sample: &str) -> bool {
        if let Some(event) = EngineEvent::parse(sample) {
            return rule.covers_engine(&event);
        }
        let [error] = &parse(sample)[..] else {
            panic!("not one error: {sample}");
        };
        rule.covers_server(error)
    }

    /// An entry that covers another's sample is wider than it needs to be.
    #[test]
    fn a_sample_is_covered_by_its_own_entry_alone() {
        for (list, entries) in LISTS {
            for (i, entry) in entries.iter().enumerate() {
                assert!(covers(entry, entry.sample), "{list}: {entry:?}");
                let others = entries.iter().enumerate().filter(|(j, _)| *j != i);
                let common = COMMON.iter().filter(|_| list != "COMMON");
                for other in others.map(|(_, other)| other).chain(common) {
                    assert!(
                        !covers(other, entry.sample),
                        "{other:?} covers the sample of {entry:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn an_entry_says_why_and_a_pending_one_names_its_issue() {
        for (_, entries) in LISTS {
            for entry in entries {
                match entry.why {
                    Why::Expected(reason) => assert!(!reason.is_empty(), "{entry:?}"),
                    Why::Pending(issue) => assert!(issue.starts_with('#'), "{entry:?}"),
                }
            }
        }
    }

    /// The same line from a session of `app`.
    fn from_session(sample: &str, from: &str, app: &str) -> String {
        sample
            .replace(&format!(" app={from} "), &format!(" app={app} "))
            .replace(
                &format!("application_name={from}"),
                &format!("application_name={app}"),
            )
    }

    /// What the application or the harness may log fails a case when a
    /// session of Trellis logs it.
    #[test]
    fn an_application_error_is_not_allowed_of_trellis() {
        let allowed = |line: &str| COMMON.iter().any(|entry| covers(entry, line));
        let app: Vec<&str> = COMMON
            .iter()
            .map(|entry| entry.sample)
            .filter(|sample| sample.contains(" app=app "))
            .collect();
        assert_eq!(app.len(), 8);
        for sample in app {
            assert!(allowed(sample));
            for name in ["trellis", "trellis build chunk", "[unknown]"] {
                assert!(!allowed(&from_session(sample, "app", name)), "{sample}");
            }
        }
    }

    /// One session of a deadlock is enough, the victim or not, and so is one
    /// the log doesn't identify.
    #[test]
    fn a_deadlock_is_allowed_between_application_sessions_alone() {
        let entry = COMMON
            .iter()
            .find(|entry| matches!(entry.rule, Rule::Deadlock { .. }))
            .expect("the application's own deadlocks");
        let lines: Vec<&str> = entry.sample.split_inclusive('\n').collect();
        for survivor in ["trellis", "trellis build chunk", "[unknown]"] {
            let connected = from_session(lines[0], "app", survivor);
            let sample = [&[connected.as_str()], &lines[1..]].concat().concat();
            assert!(!covers(entry, &sample), "{survivor}");
        }
        assert!(!covers(entry, &lines[1..].concat()), "an unknown session");
    }

    /// No tier may allow one with Trellis in it: a harness statement that
    /// could close a cycle with a drain must not wait for its locks instead.
    #[test]
    fn no_entry_allows_a_deadlock_with_trellis() {
        for entry in LISTS.iter().flat_map(|(_, entries)| *entries) {
            if let Rule::Deadlock { between } = entry.rule {
                assert_eq!(between, APP, "{entry:?}");
            }
        }
    }

    /// Every lock wait of a build chunk is bounded; an engine session's is
    /// only where an entry names the statement.
    #[test]
    fn only_a_build_chunk_may_give_up_on_any_lock() {
        let allowed = |app: &str| {
            let line = format!(
                "2027-01-02 00:33:41 PST [1] backend=client backend db=d-1 user=u app={app} \
                 state=55P03 ERROR:  canceling statement due to lock timeout\n\
                 STATEMENT:  delete from \"t1\""
            );
            COMMON.iter().any(|entry| covers(entry, &line))
        };
        assert!(allowed("trellis build chunk"));
        assert!(!allowed("trellis"));
    }

    /// Trellis's own tables and columns aren't a case's.
    #[test]
    fn a_case_name_is_one_a_generator_gives() {
        for name in [
            "t0",
            "ja",
            "s.C1",
            "t.c_2",
            "c6_",
            "x",
            "\"t1\"",
            "t0_p1",
            "j0_s0",
            "t.C1_away",
            "t0_away",
        ] {
            assert!(is_case_name(name), "{name}");
        }
        for name in [
            "seg_0",
            "agg_10",
            "d.id",
            "r.seg_seq",
            "v.__p0",
            "n.nspname",
            "join1_2_r",
            "segments_away",
            "_away",
            "__img",
            "",
        ] {
            assert!(!is_case_name(name), "{name}");
        }
    }

    /// A constraint capture hits inside an application's statement is a bug
    /// in Trellis, and its context says so.
    #[test]
    fn an_error_inside_capture_is_not_the_applications() {
        let sample = COMMON[0].sample.replace(
            "STATEMENT:",
            "CONTEXT:  PL/pgSQL function trellis.capture_insert() line 3 at SQL statement\n\
             STATEMENT:",
        );
        assert!(!COMMON.iter().any(|entry| covers(entry, &sample)));
    }

    #[test]
    fn a_star_stands_for_any_text() {
        for (pattern, text, covered) in [
            ("", "", true),
            ("", "a", false),
            ("*", "", true),
            ("a b", "a b", true),
            ("a b", "a b c", false),
            ("a *", "a b", true),
            ("* c", "a b c", true),
            ("a * c", "a b c", true),
            ("a * c", "a c", false),
            ("a*b*c", "a b b c", true),
            ("a*b*c", "a c b", false),
        ] {
            assert_eq!(matches(pattern, text), covered, "{pattern:?} on {text:?}");
        }
    }
}
