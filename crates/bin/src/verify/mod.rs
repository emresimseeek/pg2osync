//! Compare what the tables hold with what the index holds, and repair the rest
//! while the pipeline runs.
//!
//! A first mismatch is only a suspect, because a change may be on its way to
//! the target. [`settle`] then reads, in this order: the document, the row,
//! waits until the pipeline has written everything committed by then, the
//! document and the row once more. Only what neither side moved in between and
//! still differs is a difference.
//!
//! The order is what makes a repair safe, and it is not the obvious one:
//!
//! - **The document before the row.** A repair takes the document's version.
//!   Read the row first, and a change that lands between the two reads is in
//!   that version but not in the row: the repair would write the older row at
//!   the newer version, and nothing would replace it again.
//! - **The wait after the row.** A change that the row read saw and the target
//!   did not have yet is then written, and shows as a moved document instead of
//!   a difference.
//! - **Both once more.** A row inserted and removed again between the first
//!   two reads would otherwise look like a missing document.
//!
//! A repair cannot overwrite a newer change: it carries the `_version` of the
//! document it replaces, which every later change of the row exceeds, and a
//! missing document is written with the lowest version of the generation, which
//! the delete marker of a removed row refuses for as long as it is kept
//! (`index.gc_deletes`). Both rest on the stream writing a transaction only
//! once it is visible: a document written for a commit that a read of the table
//! does not see yet would be replaced by the older row at its own version.

pub(crate) mod settle;
pub(crate) mod source;
pub(crate) mod task;
mod walk;

use pg2osync_core::sink::{DocumentOp, LsnOp, StoredDocument};
use serde_json::Value;

/// One document to look at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Place {
    pub(crate) index: String,
    pub(crate) id: String,
    /// The routing it is looked up with.
    pub(crate) routing: Option<String>,
    /// The key of its row as text, which the row is read again by.
    pub(crate) key: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Missing,
    /// Another content or another routing.
    Different,
    /// No row renders this document, or another copy of it is where it belongs.
    Orphan,
}

/// How the document at `place` differs from the upsert its row renders,
/// `None` for the rows having none. `home_holds` says that a copy with the
/// routing the row renders exists as well.
pub(crate) fn judge(
    place: &Place,
    expected: Option<&LsnOp>,
    stored: Option<&StoredDocument>,
    home_holds: bool,
) -> Option<Kind> {
    let Some(LsnOp {
        op:
            DocumentOp::Upsert {
                doc,
                routing,
                pipeline,
                ..
            },
        ..
    }) = expected
    else {
        return stored.map(|_| Kind::Orphan);
    };
    let Some(stored) = stored else {
        // looked up somewhere else than the row puts it: absent there says
        // nothing about where it belongs
        return (place.routing == *routing).then_some(Kind::Missing);
    };
    if stored.routing != *routing {
        return Some(if home_holds {
            Kind::Orphan
        } else {
            Kind::Different
        });
    }
    // What an ingest pipeline makes of a document cannot be told from the row.
    (pipeline.is_none() && !same_document(doc, &stored.source)).then_some(Kind::Different)
}

/// Equality as the target keeps it: the expected document goes through the same
/// text form the stored one was read from, so that a number cannot differ by
/// how it was parsed.
pub(crate) fn same_document(expected: &Value, stored: &Value) -> bool {
    serde_json::to_string(expected)
        .and_then(|text| serde_json::from_str::<Value>(&text))
        .is_ok_and(|expected| expected == *stored)
}
