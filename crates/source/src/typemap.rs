//! PG text-format values to JSON.
//!
//! pgoutput (protocol v1) transmits every column value as the type's text
//! representation. Conversion rules that are binding:
//! - `numeric` → JSON string (never float: precision must not be lost)
//! - unknown/custom types → JSON string via fallback
//! - `bytea` → base64 of the decoded bytes
//! - `json`/`jsonb` → parsed JSON value
//! - booleans/integer types → real JSON numbers
//! - everything temporal stays a string (PG's own textual form)

use serde_json::Value;

/// OIDs for the types we translate structurally. Everything else falls back
/// to string — including enums, domains, ranges and composites.
#[allow(dead_code)]
mod oid {
    pub const BOOL: u32 = 16;
    pub const BYTEA: u32 = 17;
    pub const INT8: u32 = 20;
    pub const INT2: u32 = 21;
    pub const INT4: u32 = 23;
    pub const OID: u32 = 26;
    pub const JSON: u32 = 114;
    pub const FLOAT4: u32 = 700;
    pub const FLOAT8: u32 = 701;
    pub const JSONB: u32 = 3802;
    pub const BOOL_ARRAY: u32 = 1000;
    pub const INT2_ARRAY: u32 = 1005;
    pub const INT4_ARRAY: u32 = 1007;
    pub const INT8_ARRAY: u32 = 1016;
    pub const JSON_ARRAY: u32 = 199;
    pub const BPCHAR_ARRAY: u32 = 1014;
    pub const TEXT_ARRAY: u32 = 1009;
    pub const VARCHAR_ARRAY: u32 = 1015;
    pub const FLOAT4_ARRAY: u32 = 1021;
    pub const FLOAT8_ARRAY: u32 = 1022;
    pub const JSONB_ARRAY: u32 = 3807;
}

/// The element type of an array type we decode structurally. Composite and
/// domain arrays keep their textual form: their elements would have to be
/// parsed against a type this map does not know.
fn element_type(array_oid: u32) -> Option<u32> {
    match array_oid {
        oid::BOOL_ARRAY => Some(oid::BOOL),
        oid::INT2_ARRAY => Some(oid::INT2),
        oid::INT4_ARRAY => Some(oid::INT4),
        oid::INT8_ARRAY => Some(oid::INT8),
        oid::FLOAT4_ARRAY => Some(oid::FLOAT4),
        oid::FLOAT8_ARRAY => Some(oid::FLOAT8),
        oid::JSON_ARRAY => Some(oid::JSON),
        oid::JSONB_ARRAY => Some(oid::JSONB),
        oid::TEXT_ARRAY | oid::VARCHAR_ARRAY | oid::BPCHAR_ARRAY => Some(0), // plain text
        _ => None,
    }
}

#[derive(Debug, thiserror::Error)]
pub enum TypeError {
    #[error("cannot parse value of type oid {type_oid} ({size_bytes} bytes): {reason}")]
    BadNumber {
        type_oid: u32,
        size_bytes: usize,
        reason: &'static str,
    },
    #[error("cannot parse JSON value of type oid {type_oid} ({size_bytes} bytes): {reason}")]
    BadJson {
        type_oid: u32,
        size_bytes: usize,
        reason: String,
    },
    #[error("malformed array literal of type oid {type_oid} ({size_bytes} bytes): {reason}")]
    BadArray {
        type_oid: u32,
        size_bytes: usize,
        reason: &'static str,
    },
    #[error("malformed bytea value of type oid 17 ({size_bytes} bytes): {reason}")]
    BadBytea {
        size_bytes: usize,
        reason: &'static str,
    },
}

/// SQL that reads `column` as the text the stream carries it in, which is its
/// type's output function. A cast to `text` is not that for every type:
/// `boolean` reads `true`, `inet` gains `/32`, `char(n)` loses its padding.
pub fn streamed_text(column: &str) -> String {
    // not `IS NULL`, which a composite value of NULL fields would pass
    format!(
        "CASE WHEN {column} IS NOT DISTINCT FROM NULL THEN NULL ELSE format('%s', {column}) END"
    )
}

/// Convert one column value to JSON. `raw == None` means SQL NULL.
pub fn convert(type_oid: u32, raw: Option<&[u8]>) -> Result<Value, TypeError> {
    let Some(bytes) = raw else {
        return Ok(Value::Null);
    };
    let size_bytes = bytes.len();
    let s = match std::str::from_utf8(bytes) {
        Ok(text) => text,
        Err(_) => {
            return match type_oid {
                oid::BOOL
                | oid::INT2
                | oid::INT4
                | oid::INT8
                | oid::OID
                | oid::FLOAT4
                | oid::FLOAT8 => Err(TypeError::BadNumber {
                    type_oid,
                    size_bytes,
                    reason: "invalid UTF-8",
                }),
                oid::JSON | oid::JSONB => Err(TypeError::BadJson {
                    type_oid,
                    size_bytes,
                    reason: "invalid UTF-8".into(),
                }),
                oid::BYTEA => Err(TypeError::BadBytea {
                    size_bytes,
                    reason: "invalid UTF-8",
                }),
                array if element_type(array).is_some() => Err(TypeError::BadArray {
                    type_oid: array,
                    size_bytes,
                    reason: "invalid UTF-8",
                }),
                _ => Ok(Value::String(String::from_utf8_lossy(bytes).into_owned())),
            };
        }
    };
    match type_oid {
        // WAL emits 't'/'f'; bool::text casts produce true/false — accept both
        // because backfill reads ::text casts while streaming reads raw output
        oid::BOOL => match s {
            "t" | "true" => Ok(Value::Bool(true)),
            "f" | "false" => Ok(Value::Bool(false)),
            _ => Err(TypeError::BadNumber {
                type_oid: oid::BOOL,
                size_bytes,
                reason: "invalid boolean literal",
            }),
        },
        oid::INT2 | oid::INT4 | oid::INT8 | oid::OID => s
            .parse::<i64>()
            .map(|n| Value::Number(n.into()))
            .map_err(|_| TypeError::BadNumber {
                type_oid,
                size_bytes,
                reason: "invalid integer literal",
            }),
        oid::FLOAT4 | oid::FLOAT8 => s
            .parse::<f64>()
            .ok()
            .and_then(serde_json::Number::from_f64)
            .map(Value::Number)
            .ok_or(TypeError::BadNumber {
                type_oid,
                size_bytes,
                reason: "invalid or non-finite floating-point literal",
            }),
        oid::JSON | oid::JSONB => serde_json::from_str(s).map_err(|e| TypeError::BadJson {
            type_oid,
            size_bytes,
            reason: format!(
                "{:?} at line {} column {}",
                e.classify(),
                e.line(),
                e.column()
            ),
        }),
        oid::BYTEA => decode_bytea(s, size_bytes),
        // pgoutput transmits arrays in their literal form (`{a,b}`, `{{1,2},{3,4}}`,
        // `[0:1]={a,b}`); recursively convert them into real (possibly nested) JSON arrays.
        array if element_type(array).is_some() => {
            let elem = element_type(array).expect("checked by the guard");
            let parsed = parse_pg_array(s, array)?;
            array_elem_to_json(parsed, elem)
        }
        _ => Ok(Value::String(s.to_string())),
    }
}

fn decode_bytea(s: &str, size_bytes: usize) -> Result<Value, TypeError> {
    let hex = s.strip_prefix("\\x").ok_or(TypeError::BadBytea {
        size_bytes,
        reason: "does not start with \\x prefix",
    })?;
    let mut out = Vec::with_capacity(hex.len() / 2);
    let bytes = hex.as_bytes();
    if !bytes.len().is_multiple_of(2) {
        return Err(TypeError::BadBytea {
            size_bytes,
            reason: "odd number of hex digits",
        });
    }
    for pair in bytes.chunks(2) {
        let hi = (pair[0] as char).to_digit(16).ok_or(TypeError::BadBytea {
            size_bytes,
            reason: "invalid hex digit",
        })?;
        let lo = (pair[1] as char).to_digit(16).ok_or(TypeError::BadBytea {
            size_bytes,
            reason: "invalid hex digit",
        })?;
        out.push((hi * 16 + lo) as u8);
    }
    use base64::Engine as _;
    Ok(Value::String(
        base64::engine::general_purpose::STANDARD.encode(out),
    ))
}

/// Bound recursive array parsing (PostgreSQL itself limits arrays to 6 dimensions).
const MAX_ARRAY_DEPTH: usize = 64;

#[derive(Debug, PartialEq, Eq)]
enum ArrayNode {
    Null,
    Scalar(String),
    Array(Vec<ArrayNode>),
}

fn array_elem_to_json(node: ArrayNode, elem_oid: u32) -> Result<Value, TypeError> {
    match node {
        ArrayNode::Null => Ok(Value::Null),
        ArrayNode::Scalar(text) if elem_oid == 0 => Ok(Value::String(text)),
        ArrayNode::Scalar(text) => convert(elem_oid, Some(text.as_bytes())),
        ArrayNode::Array(items) => items
            .into_iter()
            .map(|item| array_elem_to_json(item, elem_oid))
            .collect::<Result<Vec<_>, _>>()
            .map(Value::Array),
    }
}

/// Strip optional PostgreSQL explicit dimension bounds such as `[0:1][2:3]=`.
fn strip_array_bounds(lit: &str, type_oid: u32, size_bytes: usize) -> Result<&str, TypeError> {
    let bad = |reason: &'static str| TypeError::BadArray {
        type_oid,
        size_bytes,
        reason,
    };
    let mut rest = lit.trim_start_matches(|c: char| c.is_ascii_whitespace());
    if !rest.starts_with('[') {
        return Ok(rest);
    }
    loop {
        let Some(after_open) = rest.strip_prefix('[') else {
            return Err(bad("missing '=' after array bounds"));
        };
        let Some((spec, tail)) = after_open.split_once(']') else {
            return Err(bad("unterminated array bounds"));
        };
        let Some((lo, hi)) = spec.split_once(':') else {
            return Err(bad("array bounds must be lo:hi"));
        };
        if lo.parse::<i64>().is_err() || hi.parse::<i64>().is_err() {
            return Err(bad("array bounds must be integers"));
        }
        if let Some(after_eq) = tail.strip_prefix('=') {
            return Ok(after_eq.trim_start_matches(|c: char| c.is_ascii_whitespace()));
        }
        rest = tail;
    }
}

fn parse_pg_array(lit: &str, type_oid: u32) -> Result<ArrayNode, TypeError> {
    let size_bytes = lit.len();
    let body = strip_array_bounds(lit, type_oid, size_bytes)?;
    let mut chars = body.chars().peekable();
    let node = parse_array_level(&mut chars, 1, type_oid, size_bytes)?;
    if chars.any(|c| !c.is_ascii_whitespace()) {
        return Err(TypeError::BadArray {
            type_oid,
            size_bytes,
            reason: "trailing characters after array",
        });
    }
    Ok(node)
}

fn skip_ws(chars: &mut std::iter::Peekable<std::str::Chars<'_>>) {
    while chars.peek().is_some_and(char::is_ascii_whitespace) {
        chars.next();
    }
}

fn parse_array_level(
    chars: &mut std::iter::Peekable<std::str::Chars<'_>>,
    depth: usize,
    type_oid: u32,
    size_bytes: usize,
) -> Result<ArrayNode, TypeError> {
    let bad = |reason: &'static str| TypeError::BadArray {
        type_oid,
        size_bytes,
        reason,
    };
    if depth > MAX_ARRAY_DEPTH {
        return Err(bad("array nesting exceeds limit"));
    }
    if chars.next() != Some('{') {
        return Err(bad("expected '{'"));
    }
    skip_ws(chars);
    if chars.peek() == Some(&'}') {
        chars.next();
        return Ok(ArrayNode::Array(Vec::new()));
    }
    let mut items = Vec::new();
    loop {
        skip_ws(chars);
        match chars.peek() {
            Some('{') => {
                items.push(parse_array_level(chars, depth + 1, type_oid, size_bytes)?);
                skip_ws(chars);
                match chars.next() {
                    Some(',') => continue,
                    Some('}') => return Ok(ArrayNode::Array(items)),
                    _ => return Err(bad("expected ',' or '}' after subarray")),
                }
            }
            Some('"') => {
                chars.next();
                let mut cur = String::new();
                loop {
                    match chars.next() {
                        None => return Err(bad("unterminated quoted array element")),
                        // PostgreSQL escapes quotes and backslashes with '\' inside array literals.
                        Some('\\') => match chars.next() {
                            Some(escaped) => cur.push(escaped),
                            None => return Err(bad("trailing escape in quoted array element")),
                        },
                        Some('"') => break,
                        Some(c) => cur.push(c),
                    }
                }
                skip_ws(chars);
                items.push(ArrayNode::Scalar(cur));
                match chars.next() {
                    Some(',') => continue,
                    Some('}') => return Ok(ArrayNode::Array(items)),
                    _ => return Err(bad("unexpected character after quoted array element")),
                }
            }
            None => return Err(bad("unterminated array literal")),
            Some(_) => {
                let mut cur = String::new();
                let ended = loop {
                    match chars.next() {
                        None => return Err(bad("unterminated array literal")),
                        Some('\\') => match chars.next() {
                            Some(escaped) => cur.push(escaped),
                            None => return Err(bad("trailing escape in array element")),
                        },
                        Some('{') | Some('"') => {
                            return Err(bad("unexpected delimiter in unquoted array element"));
                        }
                        Some(',') => break ',',
                        Some('}') => break '}',
                        Some(c) => cur.push(c),
                    }
                };
                let trimmed = cur.trim_end_matches(|c: char| c.is_ascii_whitespace());
                if trimmed.is_empty() {
                    return Err(bad("empty unquoted array element"));
                }
                if trimmed.eq_ignore_ascii_case("NULL") {
                    items.push(ArrayNode::Null);
                } else {
                    items.push(ArrayNode::Scalar(trimmed.to_string()));
                }
                if ended == '}' {
                    return Ok(ArrayNode::Array(items));
                }
            }
        }
    }
}

/// Parse a flat (one-dimensional) PG array literal (`{1,2,3}` / `{"a b","c\"d"}`).
///
/// Nested arrays are rejected here instead of being flattened; callers that
/// accept multi-dimensional arrays use [`convert`].
pub fn parse_array_literal(lit: &str) -> Result<Vec<Option<String>>, TypeError> {
    let size_bytes = lit.len();
    let ArrayNode::Array(items) = parse_pg_array(lit, 0)? else {
        return Err(TypeError::BadArray {
            type_oid: 0,
            size_bytes,
            reason: "expected array",
        });
    };
    items
        .into_iter()
        .map(|node| match node {
            ArrayNode::Null => Ok(None),
            ArrayNode::Scalar(s) => Ok(Some(s)),
            ArrayNode::Array(_) => Err(TypeError::BadArray {
                type_oid: 0,
                size_bytes,
                reason: "multi-dimensional array passed to flat parser",
            }),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn conv_str(oid: u32, v: &str) -> Value {
        convert(oid, Some(v.as_bytes())).unwrap()
    }

    #[test]
    fn numbers_and_bools() {
        assert_eq!(
            conv_str(oid::INT8, "9007199254740993"),
            json!("9007199254740993".parse::<i64>().unwrap())
        );
        assert_eq!(conv_str(oid::INT4, "-42"), json!(-42));
        assert_eq!(conv_str(oid::FLOAT8, "2.5"), json!(2.5));
        assert_eq!(conv_str(oid::BOOL, "t"), json!(true));
        assert_eq!(conv_str(oid::BOOL, "f"), json!(false));
    }

    #[test]
    fn numeric_stays_string_even_when_numberlike() {
        // numeric has its own OID (1700) which is NOT in our structural map,
        // so it falls through to string: precision is never lost.
        assert_eq!(
            conv_str(1700, "12345678901234567890.123456789"),
            json!("12345678901234567890.123456789")
        );
    }

    #[test]
    fn jsonb_parses_into_real_json() {
        assert_eq!(
            conv_str(oid::JSONB, r#"{"k": [1, true]}"#),
            json!({"k": [1, true]})
        );
    }

    #[test]
    fn bytea_becomes_base64() {
        // \x48656c6c6f = "Hello"
        assert_eq!(conv_str(oid::BYTEA, "\\x48656c6c6f"), json!("SGVsbG8="));
        assert!(convert(oid::BYTEA, Some(b"no-prefix")).is_err());
    }

    #[test]
    fn null_is_json_null() {
        assert_eq!(convert(25, None).unwrap(), Value::Null);
    }

    #[test]
    fn unknown_type_falls_back_to_string() {
        assert_eq!(conv_str(999999, "anything goes"), json!("anything goes"));
    }

    #[test]
    fn known_array_types_decode_to_json_arrays() {
        assert_eq!(
            conv_str(oid::TEXT_ARRAY, r#"{red,"a b",NULL}"#),
            json!(["red", "a b", null])
        );
        assert_eq!(conv_str(oid::INT8_ARRAY, "{1,2}"), json!([1, 2]));
        assert_eq!(conv_str(oid::BOOL_ARRAY, "{t,f}"), json!([true, false]));
        // jsonb[] arrives as quoted, escaped text exactly as PG writes it
        assert_eq!(
            conv_str(oid::JSONB_ARRAY, r#"{"{\"k\":1}","[1,2]"}"#),
            json!([{"k": 1}, [1, 2]])
        );
        assert_eq!(conv_str(oid::INT4_ARRAY, "{}"), json!([]));
    }

    #[test]
    fn arrays_parse_with_quoting_rules() {
        let parsed = parse_array_literal(r#"{"a b","c\"d","e\\f",NULL,42}"#).unwrap();
        assert_eq!(
            parsed,
            vec![
                Some("a b".into()),
                Some("c\"d".into()),
                Some("e\\f".into()),
                None,
                Some("42".into())
            ]
        );
        assert_eq!(
            parse_array_literal("{}").unwrap(),
            Vec::<Option<String>>::new()
        );
        assert!(parse_array_literal("{unterminated").is_err());
        // PostgreSQL rejects doubled quotes inside array literals.
        assert!(parse_array_literal(r#"{"a""b"}"#).is_err());
        assert!(parse_array_literal("{1,2}garbage").is_err());
        assert!(parse_array_literal("{1,}").is_err());
        assert!(parse_array_literal(r#"{"dangling\"#).is_err());
    }

    #[test]
    fn multidimensional_and_bounded_arrays_decode_to_nested_json() {
        assert_eq!(
            conv_str(oid::INT4_ARRAY, "{{1,2},{3,NULL}}"),
            json!([[1, 2], [3, null]])
        );
        assert_eq!(
            conv_str(oid::INT4_ARRAY, "[0:1][2:3]={{1,2},{3,4}}"),
            json!([[1, 2], [3, 4]])
        );
        assert_eq!(
            conv_str(
                oid::TEXT_ARRAY,
                "[-1:0]={\"a,b\",\"c{d}\",\"e\\\"f\",\"g\\\\h\",NULL,\"NULL\"}"
            ),
            json!(["a,b", "c{d}", "e\"f", "g\\h", null, "NULL"])
        );
        assert_eq!(conv_str(oid::TEXT_ARRAY, "{{},{}}"), json!([[], []]));
        assert_eq!(
            conv_str(oid::JSONB_ARRAY, r#"{{"{\"k\":1}","[1,2]"},{NULL}}"#),
            json!([[{"k": 1}, [1, 2]], [null]])
        );
        assert_eq!(
            conv_str(oid::BOOL_ARRAY, "{{t,f},{NULL,t}}"),
            json!([[true, false], [null, true]])
        );
        assert!(parse_array_literal("{{1,2},{3,4}}").is_err());
        assert!(convert(oid::INT4_ARRAY, Some(b"[0:1]{1,2}")).is_err());
        let too_deep = format!(
            "{}{}",
            "{".repeat(MAX_ARRAY_DEPTH + 1),
            "}".repeat(MAX_ARRAY_DEPTH + 1)
        );
        assert!(convert(oid::INT4_ARRAY, Some(too_deep.as_bytes())).is_err());
    }

    #[test]
    fn type_errors_omit_row_content() {
        let secret = "super-secret-value-42";
        let num_err = convert(oid::INT4, Some(secret.as_bytes()))
            .expect_err("not an integer")
            .to_string();
        assert!(!num_err.contains(secret), "{num_err}");
        assert!(
            num_err.contains("23") && num_err.contains("21 bytes"),
            "{num_err}"
        );

        let json_secret = r#"{"token":"top-secret-json""#;
        let json_err = convert(oid::JSONB, Some(json_secret.as_bytes()))
            .expect_err("invalid json")
            .to_string();
        assert!(!json_err.contains("top-secret-json"), "{json_err}");
        assert!(
            json_err.contains("3802") && json_err.contains("26 bytes"),
            "{json_err}"
        );

        let arr_secret = r#"{"password":"leak-me""#;
        let arr_err = convert(oid::TEXT_ARRAY, Some(arr_secret.as_bytes()))
            .expect_err("invalid array")
            .to_string();
        assert!(!arr_err.contains("leak-me"), "{arr_err}");
        assert!(
            arr_err.contains("1009") && arr_err.contains("21 bytes"),
            "{arr_err}"
        );
    }

    #[test]
    fn quoted_null_is_the_string_not_sql_null() {
        assert_eq!(parse_array_literal("{NULL}").unwrap(), vec![None]);
        assert_eq!(
            parse_array_literal(r#"{"NULL"}"#).unwrap(),
            vec![Some("NULL".into())]
        );
        assert_eq!(
            parse_array_literal(r#"{a,NULL,"NULL",""}"#).unwrap(),
            vec![
                Some("a".into()),
                None,
                Some("NULL".into()),
                Some(String::new())
            ]
        );
        assert_eq!(
            conv_str(oid::TEXT_ARRAY, r#"{NULL,"NULL"}"#),
            json!([null, "NULL"])
        );
    }

    #[test]
    fn quoted_element_with_escaped_quote_round_trips() {
        assert_eq!(
            parse_array_literal(r#"{"say \"hi\"","NU\"LL"}"#).unwrap(),
            vec![Some("say \"hi\"".into()), Some("NU\"LL".into())]
        );
    }
}
