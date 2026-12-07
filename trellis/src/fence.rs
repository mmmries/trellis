//! The write fence (ADR-0023): every transaction Trellis opens is a
//! [`Transaction`], begun here, and the task it runs in decides whether and
//! how it is fenced.
//!
//! - **A background process** ([`in_background`]): each write transaction
//!   sends one call of the instance's `trellis_fence` function first. It
//!   takes the handover lock shared, then reads the owner (`trellis_instance.
//!   attached_version`), and raises when the owner isn't this binary's
//!   version. A claim holds the handover lock exclusive, so it waits for the
//!   writes in flight, and none of another version commits after it. The
//!   same message reads the catalog floor under that lock, and the commit
//!   refuses when this binary is below it (ADR-0024, rule 2): a claim
//!   stopped after a floor-raising migration has released the lock with the
//!   old owner still recorded.
//! - **A state-changing call** (`crate::locks::in_state_changing_call`): each
//!   write transaction runs the call's fence (`crate::locks::fence_call_txn`)
//!   first.
//! - **A claim** ([`claiming`]): `migrate`'s own work, which holds the
//!   handover lock exclusive and has just recorded this binary as owner. A
//!   shared fence there would wait on the claim itself.
//! - **Anything else** (a read-only handle, a test's own pool use): unfenced.
//!
//! A read-only transaction ([`TransactionBuilder::read_only`]) is never
//! fenced: it writes nothing. A transaction that writes the registry of a
//! process that may stand by is begun unfenced on purpose ([`begin_exempt`]).
//!
//! **The fence is pipelined.** Its call is queued on the connection and not
//! awaited, so the transaction's first statement goes out behind it in the
//! same flight. When it raises, the server aborts the transaction, every
//! statement behind it fails with `25P02`, and a `COMMIT` would be answered
//! `ROLLBACK` with no error. So [`Transaction::commit`] awaits the fence's
//! answer first and returns its refusal (SQLSTATE
//! [`crate::locks::CALL_FENCE_REFUSED_SQLSTATE`]). A floor refusal is
//! decided in Rust, from the floor the fence's message read, and raised on
//! the server with that SQLSTATE before the commit, so the transaction ends
//! as an owner refusal does.
//!
//! **READ COMMITTED only.** The fence reads the owner in a statement that
//! starts after the lock is granted, which only READ COMMITTED gives a
//! snapshot of its own. A REPEATABLE READ or SERIALIZABLE transaction takes
//! its snapshot at its first statement, the fence included, and would read
//! the owner from before a claim it waited for: the function refuses one
//! (SQLSTATE [`ISOLATION_REFUSED_SQLSTATE`]), and a builder asking for one
//! awaits that refusal at once.
//!
//! **No task holds two fenced transactions at once** (rule 6 of #2300). With
//! a claim queued exclusive, a second shared request queues behind it, the
//! claim waits on the first, and the pair holds until `lock_timeout`.
//! Debug builds count each task's open fenced transactions and abort the
//! process on a second ([`nesting`]), so the test suite proves no path nests
//! them.
//!
//! **Structural.** `clippy.toml` disallows every way to begin a transaction
//! but this module's, so a new site that bypasses it fails `clippy`; the
//! guard test `fence::tests::only_the_fence_module_begins_transactions`
//! checks that the lint stays configured and that nothing else allows it.

use std::ops::{Deref, DerefMut};
use std::sync::Arc;

use tokio_postgres::IsolationLevel;

/// The SQLSTATE `trellis_fence` raises for a transaction that isn't READ
/// COMMITTED.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) const ISOLATION_REFUSED_SQLSTATE: &str = "TRVFI";

/// The owner a background process's transactions fence against.
pub(crate) struct Background {
    /// `select <schema>.trellis_fence(<key>, '<version>'); select version
    /// from <schema>.catalog_floor`, rendered once: the owner check, then
    /// the floor read under the lock it took, in one message.
    sql: String,
    /// This binary's version, which the floor is compared with.
    version: String,
}

impl Background {
    fn new(schema: &str, version: &str) -> Self {
        let schema_ident = crate::pool::quote_ident(schema);
        let sql = format!(
            "select {schema_ident}.trellis_fence({}, {}); \
             select version as {FLOOR_COLUMN} from {schema_ident}.catalog_floor",
            crate::handover::handover_lock_key(schema),
            crate::pool::quote_literal(version)
        );
        Background {
            sql,
            version: version.to_string(),
        }
    }

    /// Why this binary can't write under the catalog floor `floor` the fence
    /// read: [`crate::catalog_floor::fence_refusal`] for this binary's
    /// version and the floor its migrations leave.
    fn floor_refusal(&self, floor: Option<&str>) -> Option<String> {
        crate::catalog_floor::fence_refusal(
            &self.version,
            crate::catalog_floor::CATALOG_FLOOR,
            floor,
        )
        .map(|refusal| refusal.to_string())
    }
}

/// The column name the fence's floor read answers under, so its row is told
/// from `trellis_fence`'s.
const FLOOR_COLUMN: &str = "trellis_fence_floor";

/// The fence's answer: `Err` when the server refused (the owner fence), else
/// the floor refusal this binary decided, if any.
type Verdict = Result<Option<String>, tokio_postgres::Error>;

/// Which fence the running task's transactions take.
#[derive(Clone)]
enum Scope {
    /// A background process of the instance's owner.
    Background(Arc<Background>),
    /// A claim's own work, under the handover lock it holds exclusive.
    Claim,
}

tokio::task_local! {
    static SCOPE: Scope;
}

/// Runs `fut`, a background process's task, with every write transaction it
/// begins fenced on `schema`'s owner being `version`.
pub(crate) async fn in_background<F: std::future::Future>(
    schema: &str,
    version: &str,
    fut: F,
) -> F::Output {
    let scope = Scope::Background(Arc::new(Background::new(schema, version)));
    SCOPE.scope(scope, nesting::scope(fut)).await
}

/// `fut`, to be spawned as a task of its own, in the running task's fence
/// scope, with its own count of open fenced transactions: a task spawned
/// from a background process fences as the process does.
pub(crate) fn inherit<F: std::future::Future>(
    fut: F,
) -> impl std::future::Future<Output = F::Output> {
    let scope = SCOPE.try_with(Clone::clone).ok();
    // Boxed once here, so the scope wrappers around it don't copy a large
    // future again.
    let fut = Box::pin(fut);
    async move {
        match scope {
            Some(scope) => SCOPE.scope(scope, nesting::scope(fut)).await,
            None => nesting::scope(fut).await,
        }
    }
}

/// [`inherit`] for a background client's task: also counts its background
/// pool checkouts (`crate::pool::count_background_connections`).
pub(crate) fn background_task<F: std::future::Future>(
    fut: F,
) -> impl std::future::Future<Output = F::Output> {
    inherit(crate::pool::count_background_connections(fut))
}

/// Runs `fut`, a claim's work (`migrate`'s attach), unfenced: it holds the
/// handover lock exclusive on its own session, so no other version's write
/// can commit meanwhile, and a shared fence on another of its connections
/// would wait on the claim itself.
pub(crate) async fn claiming<F: std::future::Future>(fut: F) -> F::Output {
    SCOPE.scope(Scope::Claim, fut).await
}

/// Why a transaction is begun unfenced in a fenced task ([`begin_exempt`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Exempt {
    /// A background process's handover pass (rule 9 of #2300): it writes the
    /// process's registry row, which a process standing by must keep fresh,
    /// and, only when it finds its version the owner, pauses what this
    /// release can't run. It takes the handover lock shared itself, and reads
    /// the owner under it.
    HandoverPass,
}

/// A transaction of Trellis's, begun by this module: derefs to the
/// `tokio_postgres` transaction it wraps. [`Transaction::commit`] awaits the
/// fence's answer before it commits.
pub struct Transaction<'a> {
    inner: Inner<'a>,
    /// The pipelined fence's answer, until [`Transaction::commit`] reads it.
    verdict: Option<tokio::sync::oneshot::Receiver<Verdict>>,
    /// Counts this transaction against its task's open fenced transactions
    /// ([`nesting`]); debug builds only.
    #[cfg(debug_assertions)]
    _open: Option<nesting::Open>,
}

enum Inner<'a> {
    Pooled(deadpool_postgres::Transaction<'a>),
    Raw(tokio_postgres::Transaction<'a>),
}

impl<'a> Deref for Transaction<'a> {
    type Target = tokio_postgres::Transaction<'a>;

    fn deref(&self) -> &Self::Target {
        match &self.inner {
            Inner::Pooled(txn) => txn,
            Inner::Raw(txn) => txn,
        }
    }
}

impl DerefMut for Transaction<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        match &mut self.inner {
            Inner::Pooled(txn) => txn,
            Inner::Raw(txn) => txn,
        }
    }
}

impl std::fmt::Debug for Transaction<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Transaction")
            .field("fenced", &self.verdict.is_some())
            .finish_non_exhaustive()
    }
}

impl Transaction<'_> {
    /// Commits, once the fence (if one was sent) has passed: a refused
    /// transaction returns the fence's error, never a `COMMIT` answered
    /// `ROLLBACK`.
    pub async fn commit(mut self) -> Result<(), tokio_postgres::Error> {
        self.fence_passed().await?;
        match self.inner {
            Inner::Pooled(txn) => txn.commit().await,
            Inner::Raw(txn) => txn.commit().await,
        }
    }

    /// Rolls back.
    pub async fn rollback(self) -> Result<(), tokio_postgres::Error> {
        match self.inner {
            Inner::Pooled(txn) => txn.rollback().await,
            Inner::Raw(txn) => txn.rollback().await,
        }
    }

    /// Waits for the fence's answer: its refusal, or `Ok` once it passed (or
    /// when none was sent). A later call returns `Ok`.
    pub async fn fence_passed(&mut self) -> Result<(), tokio_postgres::Error> {
        let Some(verdict) = self.verdict.take() else {
            return Ok(());
        };
        // A dropped sender means the connection ended before it answered:
        // the transaction's own next statement reports that.
        match verdict.await.unwrap_or(Ok(None))? {
            Some(refusal) => refuse(self.client(), &refusal).await,
            None => Ok(()),
        }
    }
}

/// How a transaction is begun: the options `tokio_postgres`'s builder takes.
#[derive(Clone, Copy, Default)]
struct Options {
    isolation: Option<IsolationLevel>,
    read_only: bool,
    deferrable: bool,
}

/// A transaction builder over a pooled or raw connection; its
/// [`TransactionBuilder::start`] begins a fenced [`Transaction`].
pub struct TransactionBuilder<'a> {
    client: Client<'a>,
    options: Options,
}

enum Client<'a> {
    Pooled(&'a mut deadpool_postgres::ClientWrapper),
    Raw(&'a mut tokio_postgres::Client),
}

impl<'a> TransactionBuilder<'a> {
    /// The transaction's isolation level. A fenced transaction must be READ
    /// COMMITTED (the module doc).
    pub fn isolation_level(mut self, isolation_level: IsolationLevel) -> Self {
        self.options.isolation = Some(isolation_level);
        self
    }

    /// Whether the transaction is read-only: a read-only one is never fenced.
    pub fn read_only(mut self, read_only: bool) -> Self {
        self.options.read_only = read_only;
        self
    }

    /// Whether the transaction is deferrable.
    #[cfg(any(test, feature = "test-util"))]
    pub fn deferrable(mut self, deferrable: bool) -> Self {
        self.options.deferrable = deferrable;
        self
    }

    /// Begins the transaction, fenced as the running task's scope says.
    #[allow(clippy::disallowed_methods)]
    pub async fn start(self) -> Result<Transaction<'a>, tokio_postgres::Error> {
        let options = self.options;
        let inner = match self.client {
            Client::Pooled(client) => {
                let mut builder = client.build_transaction();
                if let Some(level) = options.isolation {
                    builder = builder.isolation_level(level);
                }
                Inner::Pooled(
                    builder
                        .read_only(options.read_only)
                        .deferrable(options.deferrable)
                        .start()
                        .await?,
                )
            }
            Client::Raw(client) => {
                let mut builder = client.build_transaction();
                if let Some(level) = options.isolation {
                    builder = builder.isolation_level(level);
                }
                Inner::Raw(
                    builder
                        .read_only(options.read_only)
                        .deferrable(options.deferrable)
                        .start()
                        .await?,
                )
            }
        };
        if let Inner::Pooled(txn) = &inner {
            crate::pool::bound_transaction(txn).await?;
        }
        fence(inner, options).await
    }
}

/// A builder for a transaction on the pooled connection `client`.
pub(crate) fn build_pooled(
    client: &mut deadpool_postgres::ClientWrapper,
) -> TransactionBuilder<'_> {
    TransactionBuilder {
        client: Client::Pooled(client),
        options: Options::default(),
    }
}

/// Begins a transaction on the pooled connection `client`.
pub(crate) async fn begin_pooled(
    client: &mut deadpool_postgres::ClientWrapper,
) -> Result<Transaction<'_>, tokio_postgres::Error> {
    build_pooled(client).start().await
}

/// A builder for a transaction on `client`, a session of its own or a pool
/// checkout dereferenced to one.
pub fn build(client: &mut tokio_postgres::Client) -> TransactionBuilder<'_> {
    TransactionBuilder {
        client: Client::Raw(client),
        options: Options::default(),
    }
}

/// Begins a transaction on `client`, a session of its own or a pool checkout
/// dereferenced to one, fenced as the running task's scope says.
pub async fn begin(
    client: &mut tokio_postgres::Client,
) -> Result<Transaction<'_>, tokio_postgres::Error> {
    build(client).start().await
}

/// Runs `step`, one write a background process would otherwise send as an
/// autocommit statement, in a transaction of its own on `client`, fenced as
/// the running task says, and commits it.
pub(crate) async fn in_transaction<T, E: From<tokio_postgres::Error>>(
    client: &mut tokio_postgres::Client,
    step: impl AsyncFnOnce(&tokio_postgres::Transaction<'_>) -> Result<T, E>,
) -> Result<T, E> {
    let mut txn = begin(client).await?;
    // On the heap: the step is often a large future, and inlined here it
    // would grow every caller's future, polled on a worker thread's stack.
    let out = Box::pin(step(&txn)).await;
    // A step behind a refused fence fails with `25P02`: report the refusal.
    txn.fence_passed().await?;
    let out = out?;
    txn.commit().await?;
    Ok(out)
}

/// `client.execute(sql, params)` as a transaction of its own on a session
/// the caller holds `&mut` ([`in_transaction`]): a background process's
/// one-statement write.
pub(crate) async fn write(
    client: &mut tokio_postgres::Client,
    sql: &str,
    params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
) -> Result<u64, tokio_postgres::Error> {
    in_transaction(client, async |txn| txn.execute(sql, params).await).await
}

/// `client.execute(sql, params)` for a write a background process sends on a
/// session it shares (`&Client`), as a fenced transaction of its own: in a
/// background process's task it is wrapped in `BEGIN`, the fence and
/// `COMMIT`; anywhere else it runs as the autocommit statement it is. For a
/// caller that can't take the session `&mut` (the seal's phase 2, whose
/// other statements must stay autocommit). Not cancel-safe: dropped between
/// its `BEGIN` and `COMMIT`, it leaves the session in the transaction.
pub(crate) async fn execute(
    client: &tokio_postgres::Client,
    sql: &str,
    params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
) -> Result<u64, tokio_postgres::Error> {
    let background = match SCOPE.try_with(Clone::clone) {
        Ok(Scope::Background(background)) => background,
        _ => return client.execute(sql, params).await,
    };
    #[cfg(debug_assertions)]
    let _open = nesting::enter();
    client.batch_execute("begin").await?;
    let fenced = async {
        let verdict = queue(client, &background).await?;
        let work = client.execute(sql, params).await;
        if let Some(refusal) = verdict.await.unwrap_or(Ok(None))? {
            refuse(client, &refusal).await?;
        }
        let n = work?;
        client.batch_execute("commit").await?;
        Ok(n)
    }
    .await;
    if fenced.is_err() {
        let _ = client.batch_execute("rollback").await;
    }
    fenced
}

/// [`execute`] with `prelude`, when given, run first in the same
/// transaction: a `set_config(…, true)` that must apply to `sql`'s plan and
/// to nothing after it. With a prelude the statement always runs in an
/// explicit transaction, fenced as [`execute`]'s would be. Not cancel-safe,
/// as [`execute`].
pub(crate) async fn execute_after(
    client: &tokio_postgres::Client,
    prelude: Option<&str>,
    sql: &str,
    params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
) -> Result<u64, tokio_postgres::Error> {
    let Some(prelude) = prelude else {
        return execute(client, sql, params).await;
    };
    let background = match SCOPE.try_with(Clone::clone) {
        Ok(Scope::Background(background)) => Some(background),
        _ => None,
    };
    #[cfg(debug_assertions)]
    let _open = background.as_ref().and_then(|_| nesting::enter());
    client.batch_execute("begin").await?;
    let done = async {
        let verdict = match &background {
            Some(background) => Some(queue(client, background).await?),
            None => None,
        };
        let work = async {
            client.simple_query(prelude).await?;
            client.execute(sql, params).await
        }
        .await;
        if let Some(verdict) = verdict
            && let Some(refusal) = verdict.await.unwrap_or(Ok(None))?
        {
            refuse(client, &refusal).await?;
        }
        let n = work?;
        client.batch_execute("commit").await?;
        Ok(n)
    }
    .await;
    if done.is_err() {
        let _ = client.batch_execute("rollback").await;
    }
    done
}

/// Begins a transaction on `client` that is never fenced, for `why`.
#[allow(clippy::disallowed_methods)]
pub(crate) async fn begin_exempt(
    client: &mut tokio_postgres::Client,
    why: Exempt,
) -> Result<Transaction<'_>, tokio_postgres::Error> {
    let _ = why;
    Ok(Transaction {
        inner: Inner::Raw(client.transaction().await?),
        verdict: None,
        #[cfg(debug_assertions)]
        _open: None,
    })
}

/// Fences the transaction `inner` just begun with `options`, as the running
/// task's scope says (the module doc).
async fn fence(
    inner: Inner<'_>,
    options: Options,
) -> Result<Transaction<'_>, tokio_postgres::Error> {
    let mut txn = Transaction {
        inner,
        verdict: None,
        #[cfg(debug_assertions)]
        _open: None,
    };
    if options.read_only {
        return Ok(txn);
    }
    let scope = SCOPE.try_with(Clone::clone).ok();
    if matches!(scope, Some(Scope::Claim)) {
        return Ok(txn);
    }
    if crate::locks::in_call() {
        #[cfg(debug_assertions)]
        {
            txn._open = nesting::enter();
        }
        crate::locks::fence_call_txn(&*txn).await?;
        return Ok(txn);
    }
    let Some(Scope::Background(background)) = scope else {
        return Ok(txn);
    };
    #[cfg(debug_assertions)]
    {
        txn._open = nesting::enter();
    }
    send(&mut txn, &background).await?;
    if options
        .isolation
        .is_some_and(|level| !matches!(level, IsolationLevel::ReadCommitted))
    {
        // Refused for certain: report it now rather than at the commit.
        txn.fence_passed().await?;
    }
    Ok(txn)
}

/// Queues the fence's message on `txn`'s connection without waiting for its
/// answer, for [`Transaction::fence_passed`] to read.
async fn send(
    txn: &mut Transaction<'_>,
    background: &Arc<Background>,
) -> Result<(), tokio_postgres::Error> {
    txn.verdict = Some(queue(txn.client(), background).await?);
    Ok(())
}

/// Queues `background`'s fence on `client` and returns, once it is queued,
/// its answer to come: whatever is sent on the connection next goes out
/// behind it. A task of its own reads the answer (the connection delivers
/// answers in order, so it must be read) and decides the floor half.
async fn queue(
    client: &tokio_postgres::Client,
    background: &Arc<Background>,
) -> Result<tokio::sync::oneshot::Receiver<Verdict>, tokio_postgres::Error> {
    let answer = client.simple_query_raw(&background.sql).await?;
    let background = Arc::clone(background);
    let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let mut answer = std::pin::pin!(answer);
        let mut floor = None;
        let mut failed = None;
        while let Some(message) =
            std::future::poll_fn(|cx| futures_core::Stream::poll_next(answer.as_mut(), cx)).await
        {
            match message {
                Err(err) => {
                    failed = Some(err);
                    break;
                }
                Ok(tokio_postgres::SimpleQueryMessage::Row(row))
                    if row.columns().first().map(|c| c.name()) == Some(FLOOR_COLUMN) =>
                {
                    floor = row.get(0).map(str::to_string);
                }
                Ok(_) => {}
            }
        }
        let verdict = match failed {
            Some(err) => Err(err),
            None => Ok(background.floor_refusal(floor.as_deref())),
        };
        let _ = tx.send(verdict);
    });
    Ok(rx)
}

/// Aborts the transaction open on `client` with the floor refusal `refusal`,
/// raised on the server with the fence's SQLSTATE
/// ([`crate::locks::CALL_FENCE_REFUSED_SQLSTATE`]), so it fails as an owner
/// refusal does and its `COMMIT` can't land. Always an `Err`.
async fn refuse(
    client: &tokio_postgres::Client,
    refusal: &str,
) -> Result<(), tokio_postgres::Error> {
    client
        .batch_execute(&format!(
            "do $fence$ begin raise exception using errcode = '{}', message = {}; end $fence$",
            crate::locks::CALL_FENCE_REFUSED_SQLSTATE,
            crate::pool::quote_literal(refusal)
        ))
        .await?;
    // A raise always fails; this only gives the arm its type.
    client
        .query_one("select 1 where false", &[])
        .await
        .map(|_| ())
}

/// Debug-build accounting of each task's open fenced transactions (rule 6 of
/// #2300): a task that begins a second while it holds one aborts the
/// process, as `crate::pool`'s connection depth does, so a background
/// task's panic, which ends only the task, can't pass a test unnoticed.
pub(crate) mod nesting {
    #[cfg(debug_assertions)]
    use std::sync::Arc;
    #[cfg(debug_assertions)]
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[cfg(debug_assertions)]
    tokio::task_local! {
        static OPEN: Arc<AtomicUsize>;
    }

    /// One open fenced transaction, released on drop.
    #[cfg(debug_assertions)]
    pub(crate) struct Open(Arc<AtomicUsize>);

    #[cfg(debug_assertions)]
    impl Drop for Open {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }

    /// Counts one more open fenced transaction against the running task, if
    /// it is counted; aborts the process when it holds one already.
    #[cfg(debug_assertions)]
    pub(crate) fn enter() -> Option<Open> {
        OPEN.try_with(|open| {
            let guard = Open(open.clone());
            let now = open.fetch_add(1, Ordering::SeqCst) + 1;
            if now > 1 {
                let message = format!(
                    "a task holds {now} fenced transactions at once: with a claim queued for \
                     the handover lock, the second fence waits behind it and the claim waits \
                     on the first (rule 6 of #2300)"
                );
                if cfg!(test) && PANIC.try_with(|_| ()).is_ok() {
                    panic!("{message}");
                }
                eprintln!("{message}\n{}", std::backtrace::Backtrace::force_capture());
                std::process::abort();
            }
            guard
        })
        .ok()
    }

    #[cfg(debug_assertions)]
    tokio::task_local! {
        /// Set by [`panicking_scope`]: a violation panics instead.
        static PANIC: ();
    }

    /// Runs `fut` with its own count.
    pub(crate) async fn scope<F: std::future::Future>(fut: F) -> F::Output {
        #[cfg(debug_assertions)]
        {
            OPEN.scope(Arc::new(AtomicUsize::new(0)), fut).await
        }
        #[cfg(not(debug_assertions))]
        {
            fut.await
        }
    }

    /// [`scope`], but a violation panics the task instead of aborting:
    /// only this module's test, which checks that one is caught.
    #[cfg(all(test, debug_assertions))]
    pub(crate) async fn panicking_scope<F: std::future::Future>(fut: F) -> F::Output {
        PANIC.scope((), scope(fut)).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const OWNER: &str = "0.0.1-owner";
    const OTHER: &str = "0.0.2-other";

    async fn owned_by(db: &testkit::TestDatabase, owner: &str) {
        db.pool
            .get()
            .await
            .expect("connect")
            .execute(
                "update trellis_instance set attached_version = $1",
                &[&owner],
            )
            .await
            .expect("set the owner");
    }

    async fn scratch(db: &testkit::TestDatabase) {
        db.pool
            .get()
            .await
            .expect("connect")
            .batch_execute("create table public.fenced (id int)")
            .await
            .expect("a table to write");
    }

    async fn written(db: &testkit::TestDatabase) -> i64 {
        db.pool
            .get()
            .await
            .expect("connect")
            .query_one("select count(*) from public.fenced", &[])
            .await
            .expect("count")
            .get(0)
    }

    /// This crate's pool on `db` (testkit's is another build of the crate,
    /// whose transactions this module's scopes don't see).
    fn pool(db: &testkit::TestDatabase) -> crate::pool::Pool {
        crate::pool::Pool::new(
            &crate::config::Config::from_dsn(db.dsn().to_string()).expect("config"),
        )
        .expect("pool")
    }

    fn sqlstate(err: &tokio_postgres::Error) -> Option<&str> {
        err.code().map(|code| code.code())
    }

    /// The owner's write passes the fence and commits.
    #[tokio::test]
    async fn the_owners_write_commits() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        scratch(&db).await;
        owned_by(&db, OWNER).await;
        in_background(crate::config::DEFAULT_SCHEMA, OWNER, async {
            let mut client = pool(&db).get().await.expect("connect");
            let txn = client.transaction().await.expect("begin");
            txn.execute("insert into public.fenced values (1)", &[])
                .await
                .expect("write");
            txn.commit().await.expect("commit");
        })
        .await;
        assert_eq!(written(&db).await, 1);
    }

    /// Rule 4 of #2300: a refused transaction's work never lands, and its
    /// commit returns the fence's refusal, not a `COMMIT` answered
    /// `ROLLBACK`. On a raw session and a pooled one alike.
    #[tokio::test]
    async fn a_refused_transactions_commit_reports_the_refusal() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        scratch(&db).await;
        owned_by(&db, OWNER).await;
        in_background(crate::config::DEFAULT_SCHEMA, OTHER, async {
            let mut pooled = pool(&db).get().await.expect("connect");
            let txn = pooled.transaction().await.expect("begin");
            let write = txn
                .execute("insert into public.fenced values (1)", &[])
                .await;
            assert_eq!(
                write.as_ref().err().and_then(sqlstate),
                Some("25P02"),
                "the work behind a refused fence fails: {write:?}"
            );
            let err = txn.commit().await.expect_err("refused");
            assert_eq!(
                sqlstate(&err),
                Some(crate::locks::CALL_FENCE_REFUSED_SQLSTATE)
            );
            assert!(
                err.as_db_error()
                    .is_some_and(|db| db.message().contains(OWNER) && db.message().contains(OTHER)),
                "{err:?}"
            );

            let mut raw = pool(&db).connect_unpooled().await.expect("connect");
            let txn = begin(&mut raw).await.expect("begin");
            let err = txn
                .commit()
                .await
                .expect_err("refused with no statement sent");
            assert_eq!(
                sqlstate(&err),
                Some(crate::locks::CALL_FENCE_REFUSED_SQLSTATE)
            );
        })
        .await;
        assert_eq!(written(&db).await, 0);
    }

    /// Rule 4 of #2300 for the autocommit wrappers: a refused
    /// [`execute`] (textual `BEGIN`/`COMMIT` on a shared session) and
    /// [`write`] return the fence's refusal, nothing lands, and the session
    /// is left out of any transaction for its next statement.
    #[tokio::test]
    async fn a_refused_autocommit_write_reports_the_refusal() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        scratch(&db).await;
        owned_by(&db, OWNER).await;
        let mut client = pool(&db).connect_unpooled().await.expect("connect");
        let insert = "insert into public.fenced values (1)";
        in_background(crate::config::DEFAULT_SCHEMA, OTHER, async {
            let err = execute(&client, insert, &[]).await.expect_err("refused");
            assert_eq!(
                sqlstate(&err),
                Some(crate::locks::CALL_FENCE_REFUSED_SQLSTATE),
                "{err:?}"
            );
            let err = write(&mut client, insert, &[]).await.expect_err("refused");
            assert_eq!(
                sqlstate(&err),
                Some(crate::locks::CALL_FENCE_REFUSED_SQLSTATE),
                "{err:?}"
            );
        })
        .await;
        assert_eq!(written(&db).await, 0);
        in_background(crate::config::DEFAULT_SCHEMA, OWNER, async {
            assert_eq!(execute(&client, insert, &[]).await.expect("the owner's"), 1);
        })
        .await;
        assert_eq!(written(&db).await, 1);
    }

    /// #2348: the owner's write refuses once the catalog floor is above it
    /// (a claim stopped after a floor-raising migration left it the owner),
    /// in a transaction and as an autocommit write alike, and nothing lands.
    /// Its version (`0.0.1-owner`) is below the floor this build's
    /// migrations leave too: it meets that one through them, as a
    /// development build does, so only the raise refuses it.
    #[tokio::test]
    async fn the_owners_write_refuses_below_the_catalog_floor() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        scratch(&db).await;
        owned_by(&db, OWNER).await;
        let set_floor = async |floor: &str| {
            db.pool
                .get()
                .await
                .expect("connect")
                .execute("update catalog_floor set version = $1", &[&floor])
                .await
                .expect("set the floor");
        };
        set_floor("99.0.0").await;
        let insert = "insert into public.fenced values (1)";
        let mut raw = pool(&db).connect_unpooled().await.expect("connect");
        in_background(crate::config::DEFAULT_SCHEMA, OWNER, async {
            let mut pooled = pool(&db).get().await.expect("connect");
            let txn = pooled.transaction().await.expect("begin");
            txn.execute(insert, &[]).await.expect("the work runs");
            let err = txn.commit().await.expect_err("refused at the commit");
            assert_eq!(
                sqlstate(&err),
                Some(crate::locks::CALL_FENCE_REFUSED_SQLSTATE)
            );
            assert!(
                err.as_db_error().is_some_and(
                    |db| db.message().contains("99.0.0") && db.message().contains(OWNER)
                ),
                "{err:?}"
            );
            let err = execute(&raw, insert, &[]).await.expect_err("refused");
            assert_eq!(
                sqlstate(&err),
                Some(crate::locks::CALL_FENCE_REFUSED_SQLSTATE),
                "{err:?}"
            );
            let err = write(&mut raw, insert, &[]).await.expect_err("refused");
            assert_eq!(
                sqlstate(&err),
                Some(crate::locks::CALL_FENCE_REFUSED_SQLSTATE),
                "{err:?}"
            );
        })
        .await;
        assert_eq!(written(&db).await, 0);

        set_floor(crate::catalog_floor::CATALOG_FLOOR).await;
        in_background(crate::config::DEFAULT_SCHEMA, OWNER, async {
            assert_eq!(execute(&raw, insert, &[]).await.expect("the owner's"), 1);
        })
        .await;
        assert_eq!(written(&db).await, 1);
    }

    /// Rule 5 of #2300: a fenced transaction at REPEATABLE READ is refused,
    /// at once: its snapshot would predate the lock it waits for.
    #[tokio::test]
    async fn a_repeatable_read_fenced_transaction_is_refused() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        owned_by(&db, OWNER).await;
        in_background(crate::config::DEFAULT_SCHEMA, OWNER, async {
            let mut client = pool(&db).get().await.expect("connect");
            for level in [IsolationLevel::RepeatableRead, IsolationLevel::Serializable] {
                let err = client
                    .build_transaction()
                    .isolation_level(level)
                    .start()
                    .await
                    .expect_err("refused at begin");
                assert_eq!(
                    sqlstate(&err),
                    Some(ISOLATION_REFUSED_SQLSTATE),
                    "{level:?}"
                );
            }
            // Read-only, it takes no fence and needs none.
            let txn = client
                .build_transaction()
                .isolation_level(IsolationLevel::RepeatableRead)
                .read_only(true)
                .start()
                .await
                .expect("a read-only snapshot");
            txn.commit().await.expect("commit");
        })
        .await;
    }

    /// The race of #2299's fence-function follow-up, against the function
    /// as migrated: a claimant holds the handover lock exclusive and changes
    /// the owner while a writer waits in its fence. Once the claim commits,
    /// the writer reads the new owner and refuses; nothing it sent lands.
    #[tokio::test]
    async fn a_write_waiting_on_a_claim_refuses_once_it_commits() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        scratch(&db).await;
        owned_by(&db, OWNER).await;
        let key = crate::handover::handover_lock_key(crate::config::DEFAULT_SCHEMA);
        let mut claimant = pool(&db).connect_unpooled().await.expect("connect");
        claimant
            .execute("select pg_advisory_lock($1)", &[&key])
            .await
            .expect("the claim's lock");
        let claim = begin(&mut claimant).await.expect("begin the claim");
        claim
            .execute(
                "update trellis_instance set attached_version = $1",
                &[&OTHER],
            )
            .await
            .expect("claim");

        let writer = tokio::spawn({
            let pool = pool(&db);
            in_background(crate::config::DEFAULT_SCHEMA, OWNER, async move {
                let mut client = pool.get().await.expect("connect");
                let pid: i32 = client
                    .query_one("select pg_backend_pid()", &[])
                    .await
                    .expect("pid")
                    .get(0);
                let txn = client.transaction().await.expect("begin");
                let write = txn.execute("insert into public.fenced values (1)", &[]);
                (pid, write.await.is_ok(), txn.commit().await)
            })
        });
        // The writer's fence waits on the claim's lock.
        let observer = db.pool.get().await.expect("connect");
        testkit::wait::wait_until(
            "the writer's fence waits on the claim",
            std::time::Duration::from_secs(10),
            async || {
                observer
                    .query_one(
                        "select exists (select 1 from pg_locks where locktype = 'advisory' \
                         and not granted and mode = 'ShareLock')",
                        &[],
                    )
                    .await
                    .expect("locks")
                    .get::<_, bool>(0)
            },
        )
        .await;
        claim.commit().await.expect("commit the claim");
        claimant
            .execute("select pg_advisory_unlock($1)", &[&key])
            .await
            .expect("let go");
        let (_, wrote, committed) = writer.await.expect("writer");
        assert!(!wrote);
        let err = committed.expect_err("the writer refuses");
        assert_eq!(
            sqlstate(&err),
            Some(crate::locks::CALL_FENCE_REFUSED_SQLSTATE)
        );
        assert_eq!(written(&db).await, 0);
    }

    /// Outside any scope (a test's own pool use, a read-only handle) and in
    /// a claim, nothing is fenced; a read-only transaction never is.
    #[tokio::test]
    async fn only_a_scoped_write_transaction_is_fenced() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        owned_by(&db, OWNER).await;
        async fn holds_the_handover_lock(txn: &Transaction<'_>) -> bool {
            txn.query_one(
                "select exists (select 1 from pg_locks where pid = pg_backend_pid() \
                 and locktype = 'advisory')",
                &[],
            )
            .await
            .expect("locks")
            .get(0)
        }
        let mut client = pool(&db).get().await.expect("connect");
        let txn = client.transaction().await.expect("begin");
        assert!(!holds_the_handover_lock(&txn).await, "no scope");
        drop(txn);
        claiming(async {
            let txn = client.transaction().await.expect("begin");
            assert!(!holds_the_handover_lock(&txn).await, "a claim");
        })
        .await;
        in_background(crate::config::DEFAULT_SCHEMA, OTHER, async {
            let txn = client
                .build_transaction()
                .read_only(true)
                .start()
                .await
                .expect("begin");
            assert!(!holds_the_handover_lock(&txn).await, "read-only");
            txn.commit()
                .await
                .expect("a read-only transaction of a non-owner");
        })
        .await;
        in_background(crate::config::DEFAULT_SCHEMA, OWNER, async {
            let txn = client.transaction().await.expect("begin");
            assert!(holds_the_handover_lock(&txn).await, "a background write");
        })
        .await;
    }

    /// Rule 6 of #2300: a task that begins a second fenced transaction
    /// while it holds one is caught (debug builds).
    #[cfg(debug_assertions)]
    #[tokio::test]
    async fn a_task_holding_two_fenced_transactions_is_caught() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        owned_by(&db, OWNER).await;
        let pool = pool(&db);
        let nested = tokio::spawn(async move {
            in_background(
                crate::config::DEFAULT_SCHEMA,
                OWNER,
                nesting::panicking_scope(async move {
                    let mut first = pool.get().await.expect("connect");
                    let mut second = pool.get().await.expect("connect");
                    let _held = first.transaction().await.expect("begin");
                    let _nested = second.transaction().await;
                }),
            )
            .await
        })
        .await;
        let panic = nested.expect_err("caught").into_panic();
        let message = panic.downcast_ref::<String>().cloned().unwrap_or_default();
        assert!(message.contains("fenced transactions at once"), "{message}");
    }

    /// Rule 3 of #2300, structurally: `clippy.toml` disallows every way to
    /// begin a transaction but this module's, so a site that bypasses the
    /// fence fails `clippy -D warnings`; nothing in `src` but this file
    /// allows the lint; and no statement outside it begins one as text.
    #[test]
    fn only_the_fence_module_begins_transactions() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let config = std::fs::read_to_string(root.join("clippy.toml")).expect("clippy.toml");
        for method in [
            "tokio_postgres::Client::transaction",
            "tokio_postgres::Client::build_transaction",
            "tokio_postgres::GenericClient::transaction",
            "deadpool_postgres::ClientWrapper::transaction",
            "deadpool_postgres::ClientWrapper::build_transaction",
            "deadpool_postgres::GenericClient::transaction",
        ] {
            assert!(
                config.contains(&format!("path = \"{method}\"")),
                "clippy.toml disallows {method}"
            );
        }
        fn visit(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
            for entry in std::fs::read_dir(dir).expect("read src") {
                let path = entry.expect("dir entry").path();
                if path.is_dir() {
                    visit(&path, out);
                } else if path.extension().is_some_and(|ext| ext == "rs") {
                    out.push(path);
                }
            }
        }
        let src = root.join("src");
        let mut files = Vec::new();
        visit(&src, &mut files);
        assert!(files.len() > 50, "the walk found the sources");
        let lint = ["clippy::", "disallowed_methods"].concat();
        let offenders: Vec<String> = files
            .iter()
            .filter_map(|path| {
                let rel = path.strip_prefix(&src).expect("under src");
                let rel = rel.to_string_lossy().replace('\\', "/");
                if rel == "fence.rs" {
                    return None;
                }
                let text = std::fs::read_to_string(path).expect("read a source");
                text.contains(&lint).then_some(rel)
            })
            .collect();
        assert!(
            offenders.is_empty(),
            "begin transactions through crate::fence: {offenders:?}"
        );
        // The lint can't see a transaction begun as SQL text: no statement
        // outside this module's (and the tests') starts with one.
        let textual = regex::Regex::new(
            r#"(?i)(execute|query)[a-z_]*\(\s*"\s*(begin|start\s+transaction)\b"#,
        )
        .expect("regex");
        let textual: Vec<String> = files
            .iter()
            .filter_map(|path| {
                let rel = path.strip_prefix(&src).expect("under src");
                let rel = rel.to_string_lossy().replace('\\', "/");
                if rel == "fence.rs" || rel.ends_with("tests.rs") {
                    return None;
                }
                let text = std::fs::read_to_string(path).expect("read a source");
                let code = text.split("#[cfg(test)]\nmod ").next().unwrap_or(&text);
                textual.is_match(code).then_some(rel)
            })
            .collect();
        assert!(
            textual.is_empty(),
            "begin transactions through crate::fence, not as SQL text: {textual:?}"
        );
    }
}
