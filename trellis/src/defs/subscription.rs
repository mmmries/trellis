//! A table a logical-replication subscription replicates into, which Trellis
//! doesn't support reading. [`subscribed`] is the check.
//!
//! A subscription's apply worker fires only row-level triggers for the
//! inserts, updates and deletes it applies (Postgres's "Logical Replication:
//! Triggers"), even with the triggers `ENABLE ALWAYS`, and capture is
//! statement-level. So those changes never reach the ring, and the capture
//! audit's trigger checks all pass. The initial table copy and a replicated
//! `TRUNCATE` do fire statement triggers. An ordinary session in
//! `session_replication_role = replica` fires `ENABLE ALWAYS` statement
//! triggers, so it is captured: the apply worker is the only writer that
//! skips them.
//!
//! # When a table counts as replicated into
//!
//! When it has a row in `pg_subscription_rel`, in any state and whether or
//! not its subscription is enabled: the apply worker skips a table without a
//! row there.
//!
//! - **Every `srsubstate`.** `i`, `d`, `f`, `s` and `r` all end in, or
//!   already are, changes Trellis doesn't see.
//! - **A disabled subscription.** Its slot keeps every change it hasn't
//!   applied, so enabling it applies them all, uncaptured.
//!
//! `pg_subscription_rel` is a per-database catalog, so a subscription in
//! another database never shows up. The check reads it and
//! `pg_subscription`'s `subname` and `subenabled`, which any role can read
//! (only `subconninfo` is restricted).
//!
//! # Where it is checked
//!
//! On the same tables as row-level security ([`super::row_security`]).
//! Define refuses such a table ([`super::catalog::CatalogError::Subscribed`]).
//! The capture pass pauses every definition that reads one
//! (`staging::schema_change::pause_readers_of_unsupported`): a subscription
//! can gain the table after define. `self_check`'s capture audit reports it
//! (`staging::capture_audit::CaptureFault::Subscribed`).

use std::fmt;

use serde::{Deserialize, Serialize};

use tokio_postgres::GenericClient;
use tokio_postgres::types::Type;

use crate::defs::ddl::regclass_arg;

/// A subscription that replicates into a table Trellis reads, found by
/// [`subscribed`].
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Subscribed {
    /// The table, as its unquoted `schema.table` identity.
    pub table: String,
    /// The subscription's name.
    pub subscription: String,
    /// Whether the subscription is enabled. A disabled one applies every
    /// change it missed once it is enabled.
    pub enabled: bool,
}

impl fmt::Display for Subscribed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Subscribed {
            table,
            subscription,
            enabled,
        } = self;
        let disabled = if *enabled {
            ""
        } else {
            " (disabled now, but enabling it applies every change it has missed)"
        };
        write!(
            f,
            "{table} is replicated into by logical-replication subscription {subscription}\
             {disabled}: its apply worker fires only row-level triggers, so Trellis's \
             statement-level capture triggers never see the inserts, updates and deletes it \
             applies. Trellis doesn't support that. Stop replicating into the table (remove it \
             from the publication on the publisher, then ALTER SUBSCRIPTION {subscription} \
             REFRESH PUBLICATION), or drop the subscription"
        )
    }
}

/// The subscription that replicates into `table` (an unquoted
/// `schema.table` identity), per the module doc's rule. `None` if none does,
/// or there is no such table. When several do, an enabled one is reported
/// first, then by name.
pub async fn subscribed(
    client: &impl GenericClient,
    table: &str,
) -> Result<Option<Subscribed>, tokio_postgres::Error> {
    let row = client
        .query_typed_opt(
            "select s.subname::text, s.subenabled \
             from pg_catalog.pg_subscription_rel r \
             join pg_catalog.pg_subscription s on s.oid = r.srsubid \
             where r.srrelid = pg_catalog.to_regclass($1) \
             order by s.subenabled desc, s.subname \
             limit 1",
            &[(&regclass_arg(table), Type::TEXT)],
        )
        .await?;
    Ok(row.map(|row| Subscribed {
        table: table.to_string(),
        subscription: row.get(0),
        enabled: row.get(1),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_message_names_the_subscription_and_the_remedy() {
        let mut sub = Subscribed {
            table: "public.t".to_string(),
            subscription: "from_primary".to_string(),
            enabled: true,
        };
        let text = sub.to_string();
        assert!(
            text.starts_with(
                "public.t is replicated into by logical-replication subscription from_primary:"
            ),
            "{text}"
        );
        assert!(
            text.contains("ALTER SUBSCRIPTION from_primary REFRESH PUBLICATION"),
            "{text}"
        );
        assert!(!text.contains("disabled"), "{text}");
        sub.enabled = false;
        let text = sub.to_string();
        assert!(
            text.contains("from_primary (disabled now, but enabling it applies"),
            "{text}"
        );
    }
}
