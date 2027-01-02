//! Which tables a running stream admits, and the per-table facts its decoder
//! needs to file their rows.
//!
//! One structure rather than three fields on each source's configuration,
//! because a reload that admitted a table before the decoder knew its key
//! would file that table's rows under the wrong id — and nothing downstream
//! could tell. Swapping the set as a whole makes that state unreachable.
//!
//! The lock is a plain `std::sync::RwLock`: every reader clones the snapshot
//! out of it in a few instructions and none of them holds it across an await.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, PoisonError, RwLock};

/// The tables one source streams, as one consistent set.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TableSet {
    /// `(schema, table)`, in configuration order.
    pub tables: Vec<(String, String)>,
    /// Each table's key columns as the catalogue reports them. Under REPLICA
    /// IDENTITY FULL pgoutput flags every column as identity, and only this
    /// says which of them a document is actually filed under.
    pub key_columns: HashMap<(String, String), Vec<String>>,
    /// Tables declared `append_only`: their inserts carry no key, and an
    /// update or delete on one is an error rather than a document nothing
    /// can find.
    pub append_only: HashSet<(String, String)>,
    /// What each table's sections need of a row as it was before a change.
    pub old_rows: HashMap<(String, String), OldRow>,
}

/// What the configuration needs an update or delete to carry of the old row.
///
/// Asked at a start, when a reload adds a section, and of every description of
/// a table the stream sends: the replica identity can be changed under a
/// running pipeline, and a change read without what is needed here cannot be
/// applied.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OldRow {
    /// What needs the whole old row, which only REPLICA IDENTITY FULL sends.
    pub whole: Vec<String>,
    /// Columns the replica identity has to hold, each with what needs it.
    pub columns: Vec<(String, String)>,
}

impl OldRow {
    pub fn merge(&mut self, other: OldRow) {
        for what in other.whole {
            if !self.whole.contains(&what) {
                self.whole.push(what);
            }
        }
        for column in other.columns {
            if !self.columns.contains(&column) {
                self.columns.push(column);
            }
        }
    }

    /// Whether anything in the configuration needs the old row at all.
    pub fn is_empty(&self) -> bool {
        self.whole.is_empty() && self.columns.is_empty()
    }

    /// What a table with this identity fails to supply, if anything.
    pub fn missing(&self, full: bool, carries: impl Fn(&str) -> bool) -> Vec<String> {
        if full {
            return Vec::new();
        }
        let mut needs: Vec<String> = Vec::new();
        if !self.whole.is_empty() {
            needs.push(format!(
                "its {} needs the whole old row",
                self.whole.join(" and ")
            ));
        }
        for (column, what) in &self.columns {
            if !carries(column) {
                needs.push(format!(
                    "{what} needs the old value of {column}, which the identity does not hold"
                ));
            }
        }
        needs
    }

    /// Why a table with this identity cannot be replicated, if it cannot.
    /// `full` is whether it is REPLICA IDENTITY FULL, `carries` whether the
    /// identity holds a column.
    pub fn refusal(
        &self,
        table: &str,
        full: bool,
        carries: impl Fn(&str) -> bool,
    ) -> Option<String> {
        let needs = self.missing(full, carries);
        (!needs.is_empty()).then(|| {
            format!(
                "{table} is not REPLICA IDENTITY FULL, but {}: deletes and updates could not \
                 find the documents they replace. Run: ALTER TABLE {table} REPLICA IDENTITY \
                 FULL. If it was changed while the pipeline ran, the slot still holds changes \
                 without the old row, which cannot be applied: after the ALTER TABLE, run \
                 `pg2osync drop-slot` and start again, which reads the tables again and \
                 removes what is stale",
                needs.join("; ")
            )
        })
    }

    /// Check a root table and every leaf partition together, naming every
    /// failing relation with one copyable block of `ALTER TABLE` statements.
    ///
    /// Each entry in `leaves` is `(qualified_name, is_full, held_columns)`.
    /// When `leaves` is empty, behaves like [`Self::refusal`] on `root`.
    pub fn refusal_with_partitions(
        &self,
        root: &str,
        root_full: bool,
        root_held: &[String],
        leaves: &[(&str, bool, &[String])],
    ) -> Option<String> {
        if leaves.is_empty() {
            return self.refusal(root, root_full, |c| root_held.iter().any(|h| h == c));
        }
        let mut failing: Vec<(&str, Vec<String>)> = Vec::new();
        let root_missing = self.missing(root_full, |c| root_held.iter().any(|h| h == c));
        if !root_missing.is_empty() {
            failing.push((root, root_missing));
        }
        for (leaf, leaf_full, leaf_held) in leaves {
            let leaf_missing = self.missing(*leaf_full, |c| leaf_held.iter().any(|h| h == c));
            if !leaf_missing.is_empty() {
                failing.push((*leaf, leaf_missing));
            }
        }
        if failing.is_empty() {
            return None;
        }
        let details = failing
            .iter()
            .map(|(name, needs)| format!("  - {name}: {}", needs.join("; ")))
            .collect::<Vec<_>>()
            .join("\n");
        let alters = failing
            .iter()
            .map(|(name, _)| format!("ALTER TABLE {name} REPLICA IDENTITY FULL;"))
            .collect::<Vec<_>>()
            .join("\n");
        Some(format!(
            "partitioned table {root} has relation(s) whose replica identity does not carry what \
             the configuration needs (setting REPLICA IDENTITY FULL on {root} does not change \
             existing or future partitions):\n{details}\nRun:\n{alters}\nIf any was changed while \
             the pipeline ran, the slot still holds changes without the old row: after the ALTER \
             TABLE statements, run `pg2osync drop-slot` and start again"
        ))
    }
}

impl TableSet {
    pub fn contains(&self, schema: &str, table: &str) -> bool {
        self.tables.iter().any(|(s, t)| s == schema && t == table)
    }

    /// Schema-qualified names, which is how the source's catalogue statements
    /// and the publication both spell a table.
    pub fn qualified(&self) -> Vec<String> {
        self.tables
            .iter()
            .map(|(s, t)| format!("{s}.{t}"))
            .collect()
    }
}

/// A [`TableSet`] a running stream reads and a reload replaces.
///
/// Cloning shares: the streaming attempt, its loader and the reload task all
/// hold the same set, so a table added to it is admitted by whichever of them
/// looks next.
#[derive(Debug, Clone, Default)]
pub struct SharedTables(Arc<RwLock<Arc<TableSet>>>);

impl SharedTables {
    pub fn new(set: TableSet) -> Self {
        Self(Arc::new(RwLock::new(Arc::new(set))))
    }

    /// The set as it is now. Held by the caller, so what it decides is decided
    /// against one version rather than against a set changing under it.
    pub fn snapshot(&self) -> Arc<TableSet> {
        self.0
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    pub fn contains(&self, schema: &str, table: &str) -> bool {
        self.snapshot().contains(schema, table)
    }

    /// Replace the set with an edited copy of it.
    ///
    /// Copy-on-write rather than mutation in place: readers hold an `Arc` of
    /// the old set for as long as they are deciding, so a swap can never show
    /// one of them half an edit.
    pub fn edit(&self, change: impl FnOnce(&mut TableSet)) {
        let mut guard = self.0.write().unwrap_or_else(PoisonError::into_inner);
        let mut next = (**guard).clone();
        change(&mut next);
        *guard = Arc::new(next);
    }

    /// Admit `(schema, table)`, with everything the decoder needs for it.
    pub fn add(
        &self,
        schema: &str,
        table: &str,
        key_columns: Vec<String>,
        append_only: bool,
        old_row: OldRow,
    ) {
        let key = (schema.to_string(), table.to_string());
        self.edit(|set| {
            if !set.contains(schema, table) {
                set.tables.push(key.clone());
            }
            set.key_columns.insert(key.clone(), key_columns);
            if old_row == OldRow::default() {
                set.old_rows.remove(&key);
            } else {
                set.old_rows.insert(key.clone(), old_row);
            }
            if append_only {
                set.append_only.insert(key);
            } else {
                set.append_only.remove(&key);
            }
        });
    }

    /// Stop admitting `(schema, table)`, and forget what was known about it.
    pub fn remove(&self, schema: &str, table: &str) {
        let key = (schema.to_string(), table.to_string());
        self.edit(|set| {
            set.tables.retain(|entry| entry != &key);
            set.key_columns.remove(&key);
            set.old_rows.remove(&key);
            set.append_only.remove(&key);
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set_of(tables: &[(&str, &str)]) -> TableSet {
        TableSet {
            tables: tables
                .iter()
                .map(|(s, t)| (s.to_string(), t.to_string()))
                .collect(),
            ..Default::default()
        }
    }

    #[test]
    fn a_table_added_to_one_handle_is_admitted_by_every_other() {
        let stream = SharedTables::new(set_of(&[("public", "users")]));
        let reload = stream.clone();
        assert!(!stream.contains("public", "orders"));
        reload.add(
            "public",
            "orders",
            vec!["id".into()],
            false,
            Default::default(),
        );
        assert!(stream.contains("public", "orders"));
        assert_eq!(
            stream.snapshot().key_columns.get(&k("orders")),
            Some(&vec!["id".to_string()])
        );
    }

    #[test]
    fn a_snapshot_taken_before_a_swap_is_the_set_it_was_taken_from() {
        let tables = SharedTables::new(set_of(&[("public", "users")]));
        let deciding = tables.snapshot();
        tables.add("public", "orders", Vec::new(), false, Default::default());
        assert!(
            !deciding.contains("public", "orders"),
            "a reader must never see half an edit"
        );
    }

    #[test]
    fn removing_a_table_forgets_what_was_known_about_it() {
        let tables = SharedTables::new(set_of(&[("public", "users")]));
        tables.add("public", "events", Vec::new(), true, Default::default());
        tables.remove("public", "events");
        let set = tables.snapshot();
        assert!(!set.contains("public", "events"));
        assert!(set.append_only.is_empty());
        assert!(!set.key_columns.contains_key(&k("events")));
        assert_eq!(set.qualified(), vec!["public.users".to_string()]);
    }

    fn k(table: &str) -> (String, String) {
        ("public".to_string(), table.to_string())
    }

    #[test]
    fn refusal_with_partitions_names_every_failing_leaf_with_one_alter_block() {
        let needs_fk = OldRow {
            whole: Vec::new(),
            columns: vec![("fk".into(), "its parent".into())],
        };
        let pk_only = vec!["id".to_string(), "k".to_string()];
        let idx_with_fk = vec!["id".to_string(), "k".to_string(), "fk".to_string()];
        let leaves = vec![
            ("public.m_ok_full", true, [].as_slice()),
            ("public.m_ok_idx", false, idx_with_fk.as_slice()),
            ("public.m_bad_1", false, pk_only.as_slice()),
            ("public.m_bad_2", false, pk_only.as_slice()),
        ];
        let msg = needs_fk
            .refusal_with_partitions("public.m", true, &[], &leaves)
            .expect("must refuse bad leaves");
        assert!(!msg.contains("ALTER TABLE public.m "), "{msg}");
        assert!(!msg.contains("m_ok_full"), "{msg}");
        assert!(!msg.contains("m_ok_idx"), "{msg}");
        assert!(
            msg.contains(
                "ALTER TABLE public.m_bad_1 REPLICA IDENTITY FULL;\nALTER TABLE public.m_bad_2 REPLICA IDENTITY FULL;"
            ),
            "{msg}"
        );
        // When every leaf satisfies the column need (by FULL or index columns), accept.
        let ok_leaves = vec![
            ("public.m_ok_full", true, [].as_slice()),
            ("public.m_ok_idx", false, idx_with_fk.as_slice()),
        ];
        assert!(
            needs_fk
                .refusal_with_partitions("public.m", true, &[], &ok_leaves)
                .is_none()
        );
    }
}
