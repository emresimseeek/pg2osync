//! From a document back to the key of its row.
//!
//! A document is deleted when no row is found for it, so the lookup has to be
//! one that would have found the row. What the index sorts by is not the key:
//! a mapping may lowercase it, cut it off or hold a date as a number. The
//! `_id` is the key, and under an `id` template a `_source` that renders that
//! `_id` again holds it. Where neither gives a key for certain, nothing is
//! known about the row.

use anyhow::{Context as _, Result};
use pg2osync_engine::mapping::{IdTemplate, pk_to_id};
use serde_json::Value;

/// How the value a document holds of a key column is turned back into the key.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum KeyLookup {
    /// The text is the key's own.
    AsIs,
    /// The document holds base64.
    Bytea,
    /// A type whose text, read out of a document, is not known to be read back
    /// as the same value.
    Unsafe(String),
}

impl KeyLookup {
    /// The key as SQL reads it, `None` when `text` does not give one.
    pub(crate) fn sql_text(&self, text: &str) -> Option<String> {
        match self {
            Self::AsIs => Some(text.to_string()),
            // poll mode files the hex text, which base64 never starts like
            Self::Bytea if text.starts_with("\\x") => Some(text.to_string()),
            Self::Bytea => {
                use base64::Engine as _;
                let bytes = base64::engine::general_purpose::STANDARD
                    .decode(text)
                    .ok()?;
                let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
                Some(format!("\\x{hex}"))
            }
            Self::Unsafe(_) => None,
        }
    }
}

/// `name` and `kind` are those of the type under any domain over it. In poll
/// mode a key reaches the document through JSON, where a `numeric` is a float
/// and loses digits.
fn of_type(name: &str, kind: &str, domain: bool, polled: bool) -> KeyLookup {
    const AS_IS: [&str; 16] = [
        "bool",
        "int2",
        "int4",
        "int8",
        "oid",
        "float4",
        "float8",
        "text",
        "varchar",
        "bpchar",
        "citext",
        "uuid",
        "date",
        "timestamp",
        "timestamptz",
        "inet",
    ];
    match name {
        // a domain's value reaches the document as PostgreSQL wrote it
        "bytea" if !domain => KeyLookup::Bytea,
        "bytea" => KeyLookup::AsIs,
        "numeric" if !polled => KeyLookup::AsIs,
        _ if kind == "e" || AS_IS.contains(&name) => KeyLookup::AsIs,
        other => KeyLookup::Unsafe(other.to_string()),
    }
}

/// How a key column of the type `type_oid` is looked up.
pub(crate) async fn lookup_of(
    client: &tokio_postgres::Client,
    type_oid: u32,
    polled: bool,
) -> Result<KeyLookup> {
    let row = client
        .query_one(
            "WITH RECURSIVE t AS (
                 SELECT typname, typtype, typbasetype, 0 AS depth
                   FROM pg_type WHERE oid = $1::int4::oid
                 UNION ALL
                 SELECT b.typname, b.typtype, b.typbasetype, t.depth + 1
                   FROM t JOIN pg_type b ON b.oid = t.typbasetype
                  WHERE t.typtype = 'd'
             )
             SELECT typname::text, typtype::text, depth FROM t WHERE typtype <> 'd'",
            &[&(type_oid as i32)],
        )
        .await
        .context("cannot inspect the type of a key column")?;
    Ok(of_type(
        row.get(0),
        row.get(1),
        row.get::<_, i32>(2) > 0,
        polled,
    ))
}

/// What the ids of a table are made of.
pub(crate) struct Identity<'a> {
    /// The columns the pipeline takes a row's key from.
    pub(crate) columns: &'a [String],
    pub(crate) template: Option<&'a IdTemplate>,
    /// The column a row is looked up by, and how.
    pub(crate) column: &'a str,
    pub(crate) lookup: &'a KeyLookup,
}

impl Identity<'_> {
    /// Whether the `_id` alone is the value of the lookup column.
    pub(crate) fn id_is_the_key(&self) -> bool {
        self.template.is_none() && matches!(self.columns, [one] if one == self.column)
    }

    /// The key to look the row of this document up by, or why there is none.
    /// `source` is read only when [`Self::id_is_the_key`] is false.
    pub(crate) fn key(&self, id: &str, source: Option<&Value>) -> Result<String, String> {
        if let KeyLookup::Unsafe(name) = self.lookup {
            return Err(format!("its key is of type {name}"));
        }
        let text = if self.id_is_the_key() {
            id.to_string()
        } else {
            let source = source.ok_or("the document is gone")?;
            let proven = match self.template {
                // without the column in the id, nothing says the value in the
                // document is the one the id was made of
                Some(template) => {
                    template.columns().contains(&self.column)
                        && template.render(source).is_ok_and(|made| made == id)
                }
                None => {
                    self.columns.iter().any(|c| c == self.column)
                        && key_of(self.columns, source).is_some_and(|pk| pk_to_id(&pk) == id)
                }
            };
            if !proven {
                return Err(format!(
                    "its _source does not show which {} it is of",
                    self.column
                ));
            }
            match &source[self.column] {
                Value::String(text) => text.clone(),
                value @ (Value::Number(_) | Value::Bool(_)) => value.to_string(),
                _ => return Err(format!("it holds no {}", self.column)),
            }
        };
        self.lookup
            .sql_text(&text)
            .ok_or_else(|| format!("its {} is not one a row can hold", self.column))
    }
}

/// The key the pipeline would make an id from, read out of a document.
pub(crate) fn key_of(columns: &[String], source: &Value) -> Option<Value> {
    match columns {
        [one] => source.get(one).cloned(),
        many => many
            .iter()
            .map(|c| source.get(c).map(|v| (c.clone(), v.clone())))
            .collect::<Option<serde_json::Map<_, _>>>()
            .map(Value::Object),
    }
}
