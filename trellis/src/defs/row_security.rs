//! Row-level security that applies to a role Trellis runs as
//! (`docs/transforms.md#row-level-security-on-a-role-trellis-runs-as`).
//!
//! Capture still sees every changed row, because transition tables ignore
//! RLS, but every path that *reads* a table runs as the Trellis role and the
//! policies filter it: a build never sees a hidden row, a per-key Re-derive
//! reads a hidden key as gone and deletes its target row, and `self_check`'s
//! recompute agrees with the wrong answer. So does a capture function's
//! re-read of the live row, which runs as the ring's owner. Whether a policy
//! hides a row depends on the row, so the check is whether policies *apply*
//! at all: `USING (true)` is refused like any other.
//!
//! [`applying`] reads Postgres's own rule (`check_enable_rls`) from catalog
//! columns any role can read, for the roles [`Readers`] names:
//!
//! 1. The table has RLS enabled (`pg_class.relrowsecurity`), or nothing
//!    applies.
//! 2. A superuser, or a role with `BYPASSRLS` (its own attribute: a role
//!    doesn't inherit it from roles it is a member of), bypasses RLS, `FORCE`
//!    or not.
//! 3. The table's owner bypasses it unless `relforcerowsecurity` is set.
//!    Ownership is `has_privs_of_role`, which `pg_has_role(..., 'USAGE')`
//!    answers: a member without `INHERIT` isn't the owner here.
//! 4. Anyone else gets the policies.
//!
//! Define refuses with [`super::catalog::CatalogError::RowSecurityApplies`],
//! for the ring's owner and not the session's role (registration reads no
//! source rows, so a process that only defines needn't be able to);
//! the capture pass pauses the readers
//! (`staging::schema_change::pause_readers_of_unsupported`), since RLS, the
//! owner, `BYPASSRLS` or a membership can change after define; `self_check`'s
//! capture audit reports it (`staging::capture_audit::CaptureFault::RowSecurity`).
//!
//! Drain threads in another process, as another login role, aren't seen from
//! here. Behind the checks every Trellis connection sets `row_security = off`
//! ([`crate::pool::ROW_SECURITY_OFF`]), so a filtered statement fails with
//! `42501`, which the drain classifies as halting
//! (`staging::quarantine::classify`) and pauses what it reaches, reading the
//! refused tables with [`applying`] as its own role (`staging::halt`).
//!
//! Policies that apply to a target's writer filter its writes: an `UPDATE` or
//! `DELETE` skips the rows they hide and an `INSERT` fails their `WITH
//! CHECK`. [`Readers::Target`] says which role is checked: not the ring's
//! owner, which may own nothing of a target the workers write as its owner.
//! Enabling RLS on a target the writer owns, for the application's roles
//! that read it, fires nothing.

use std::fmt;

use serde::{Deserialize, Serialize};

use tokio_postgres::GenericClient;
use tokio_postgres::types::Type;

use crate::capture::install::RING_OWNER;
use crate::defs::ddl::regclass_arg;

/// Row-level security that applies to a role Trellis reads `table` as, found
/// by [`applying`].
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct RowSecurity {
    /// The table, as its unquoted `schema.table` identity.
    pub table: String,
    /// The role its policies apply to.
    pub role: String,
    /// Whether `role` owns the table (itself, or through a role it inherits
    /// from), so that only `FORCE ROW LEVEL SECURITY` makes the policies
    /// apply to it. Otherwise it neither owns the table nor has `BYPASSRLS`.
    pub owner_forced: bool,
    /// Whether the table is a definition's target, which Trellis writes
    /// ([`Readers::Target`]), rather than a table it reads.
    pub target: bool,
}

impl fmt::Display for RowSecurity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let RowSecurity {
            table,
            role,
            owner_forced,
            target,
        } = self;
        if *target {
            return if *owner_forced {
                write!(
                    f,
                    "row-level security on target {table} applies to role {role}: it owns the \
                     table, but the table has FORCE ROW LEVEL SECURITY, so Trellis's writes to it \
                     are filtered: its updates and deletes skip the rows the policies hide, and \
                     its inserts fail their WITH CHECK. Trellis doesn't support that. Exempt the role with \
                     ALTER TABLE {table} NO FORCE ROW LEVEL SECURITY, or give it BYPASSRLS"
                )
            } else {
                write!(
                    f,
                    "row-level security on target {table} applies to role {role}: it neither \
                     owns the table nor has BYPASSRLS, so Trellis's writes to it are filtered: \
                     its updates and deletes skip the rows the policies hide, and its inserts \
                     fail their WITH CHECK. Trellis doesn't support that. Exempt the role with ALTER ROLE \
                     {role} BYPASSRLS, or make it the table's owner again (without FORCE ROW \
                     LEVEL SECURITY)"
                )
            };
        }
        if *owner_forced {
            write!(
                f,
                "row-level security on {table} applies to role {role}: it owns the table, but \
                 the table has FORCE ROW LEVEL SECURITY, so Trellis's reads of it see only the \
                 rows its policies allow. Trellis doesn't support that. Exempt the role with \
                 ALTER TABLE {table} NO FORCE ROW LEVEL SECURITY, or give it BYPASSRLS"
            )
        } else {
            write!(
                f,
                "row-level security on {table} applies to role {role}: it neither owns the table \
                 nor has BYPASSRLS, so Trellis's reads of it see only the rows its policies \
                 allow. Trellis doesn't support that. Exempt the role with ALTER ROLE {role} \
                 BYPASSRLS, or make it the table's owner (without FORCE ROW LEVEL SECURITY)"
            )
        }
    }
}

/// Which roles [`applying`] checks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Readers {
    /// The role that owns the instance's ring, which ran the migrations and
    /// which the capture functions run as: the Trellis role. A staging
    /// worker or drain thread runs as it, or as a login role that is a
    /// member of it.
    Ring,
    /// The ring's owner and the session's role, for a check made by a
    /// session that reads the table itself: the staging worker's capture
    /// pass, or `self_check`'s recompute.
    RingAndSession,
    /// The session's role alone, for a table the target-mutation seam feeds
    /// (another definition's target) that a definition reads, as its source
    /// or its `JOIN` table. Only plain SQL on a worker connection reads one
    /// (a build, a Re-derive, the seam's own image reads), as its login
    /// role. No capture function is installed on
    /// it, so the ring's owner never reads it unless it is that role, and
    /// checking it would pause a reader in a deployment whose workers log in
    /// as a member of the ring's owner and define as that member: the member
    /// owns the upstream's target, and the ring's owner owns nothing of it.
    /// The session stands in for the workers, as for [`Readers::Target`].
    Session,
    /// The session's role alone, for a definition's target table.
    /// Only the workers write a target (applies, builds, a rebuild's
    /// orphan delete), each as its connection's login role, and no capture
    /// function touches one (the target-mutation seam feeds its readers), so
    /// the ring's owner never writes one unless it is that role. The session
    /// stands in for the workers: the capture pass's is a worker's, and
    /// define's and `self_check`'s are assumed to be one. What it finds says
    /// so ([`RowSecurity::target`]).
    Target,
}

/// The row-level security that applies to a role Trellis reads `table` as
/// (see [`Readers`] and the module doc). `None` if none applies, or there is
/// no such table. When it applies to both roles, the session's is reported.
///
/// `schema` is the instance schema, whose ring's owner is checked, and
/// `table` an unquoted `schema.table` identity.
pub async fn applying(
    client: &impl GenericClient,
    schema: &str,
    table: &str,
    readers: Readers,
) -> Result<Option<RowSecurity>, tokio_postgres::Error> {
    let row = client
        .query_typed_opt(
            &format!(
                "select r.rolname::text, \
                        pg_catalog.pg_has_role(r.oid, c.relowner, 'USAGE') \
                 from pg_catalog.pg_class c \
                 cross join pg_catalog.pg_roles r \
                 where c.oid = pg_catalog.to_regclass($2) \
                   and (($3 and r.rolname = current_user) or ($4 and r.oid = {RING_OWNER})) \
                   and c.relrowsecurity \
                   and not r.rolsuper and not r.rolbypassrls \
                   and (c.relforcerowsecurity \
                        or not pg_catalog.pg_has_role(r.oid, c.relowner, 'USAGE')) \
                 order by r.rolname <> current_user, r.rolname \
                 limit 1"
            ),
            &[
                (&schema, Type::TEXT),
                (&regclass_arg(table), Type::TEXT),
                (&(readers != Readers::Ring), Type::BOOL),
                (
                    &matches!(readers, Readers::Ring | Readers::RingAndSession),
                    Type::BOOL,
                ),
            ],
        )
        .await?;
    Ok(row.map(|row| RowSecurity {
        table: table.to_string(),
        role: row.get(0),
        owner_forced: row.get(1),
        target: readers == Readers::Target,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_message_names_the_remedy_for_each_reason() {
        let mut rls = RowSecurity {
            table: "public.t".to_string(),
            role: "trellis".to_string(),
            owner_forced: false,
            target: false,
        };
        let text = rls.to_string();
        assert!(
            text.contains("neither owns the table nor has BYPASSRLS"),
            "{text}"
        );
        assert!(text.contains("ALTER ROLE trellis BYPASSRLS"), "{text}");
        rls.owner_forced = true;
        let text = rls.to_string();
        assert!(text.contains("FORCE ROW LEVEL SECURITY"), "{text}");
        assert!(
            text.contains("ALTER TABLE public.t NO FORCE ROW LEVEL SECURITY"),
            "{text}"
        );
    }

    #[test]
    fn a_target_s_message_says_its_writes_are_filtered() {
        let mut rls = RowSecurity {
            table: "public.t".to_string(),
            role: "trellis".to_string(),
            owner_forced: false,
            target: true,
        };
        let text = rls.to_string();
        assert!(text.contains("on target public.t"), "{text}");
        assert!(text.contains("writes to it are filtered"), "{text}");
        assert!(text.contains("ALTER ROLE trellis BYPASSRLS"), "{text}");
        rls.owner_forced = true;
        let text = rls.to_string();
        assert!(text.contains("writes to it are filtered"), "{text}");
        assert!(
            text.contains("ALTER TABLE public.t NO FORCE ROW LEVEL SECURITY"),
            "{text}"
        );
    }
}
