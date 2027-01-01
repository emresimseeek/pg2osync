//! Spec to config files.
//!
//! The sections come out in the order the chart's `pg2osync.configTree`
//! template emits them, and the values as JSON, which TOML reads back the same
//! for every scalar and array a config file holds. A tree that renders one way
//! through Helm and another way through the operator would make the migration
//! from a chart release a rewrite instead of a copy.

use std::collections::BTreeMap;

use serde_json::Value;

use crate::crd::{ConfigTree, Invalid, Pg2osyncSpec, Table};

/// The order sections appear in the rendered file.
const SECTIONS: [&str; 7] = [
    "source", "target", "engine", "verify", "metrics", "api", "log",
];

fn scalar(value: &Value) -> String {
    // Every TOML scalar and array of scalars has the same JSON form, and a
    // config file holds nothing else — a nested table reaches the file through
    // its own section header, or through extraConfig.
    value.to_string()
}

fn push_table(out: &mut String, header: &str, table: &Table, skip: &str) {
    out.push_str(&format!("[{header}]\n"));
    for (key, value) in table {
        if key == skip {
            continue;
        }
        out.push_str(&format!("{key} = {}\n", scalar(value)));
    }
}

fn should_inject_target_ca(tree: &ConfigTree, target_ca_path: Option<&str>) -> bool {
    target_ca_path.is_some() && tree.target_ca.unwrap_or(true)
}

/// One config file's bytes.
pub fn render_tree(tree: &ConfigTree, target_ca_path: Option<&str>) -> String {
    let mut out = String::new();
    let inject_ca = should_inject_target_ca(tree, target_ca_path);
    let sections: [&Option<Table>; 7] = [
        &tree.source,
        &tree.target,
        &tree.engine,
        &tree.verify,
        &tree.metrics,
        &tree.api,
        &tree.log,
    ];
    for (name, table) in SECTIONS.iter().zip(sections) {
        if let Some(table) = table {
            push_table(&mut out, name, table, "");
            if *name == "target"
                && inject_ca
                && let Some(ca_path) = target_ca_path
                && !table.contains_key("sslrootcert")
            {
                out.push_str(&format!(
                    "sslrootcert = {}\n",
                    scalar(&Value::String(ca_path.to_string()))
                ));
            }
            out.push('\n');
        }
    }
    for (key, table) in tree.sync.iter().flatten() {
        push_table(&mut out, &format!("sync.{key}"), table, "transform");
        if let Some(Value::Object(transform)) = table.get("transform") {
            out.push_str(&format!("\n[sync.{key}.transform]\n"));
            for (column, op) in transform {
                out.push_str(&format!("{column} = {}\n", scalar(op)));
            }
        }
        out.push('\n');
    }
    if let Some(extra) = &tree.extra_config {
        out.push_str(extra);
        out.push('\n');
    }
    format!("{}\n", out.trim())
}

/// Every file the spec renders to, keyed by the ConfigMap key that carries it
/// — which is also the file name `run --config-dir` reads.
pub fn render_files(spec: &Pg2osyncSpec) -> Result<BTreeMap<String, String>, Invalid> {
    let mut rendered = BTreeMap::new();
    let target_ca_path = spec.target_ca.as_ref().map(|ca| ca.mount_file_path());
    for (name, tree) in spec.files()? {
        let body = render_tree(tree, target_ca_path.as_deref());
        // Re-check the assembled TOML so quoted keys in the tree or an
        // extraConfig fragment continuing an earlier section cannot smuggle a
        // credential into the ConfigMap.
        let parsed: toml::Value = toml::from_str(&body)
            .map_err(|e| Invalid(format!("{name}: rendered config is not valid TOML: {e}")))?;
        if should_inject_target_ca(tree, target_ca_path.as_deref())
            && tree.target.is_none()
            && let Some(ca_path) = &target_ca_path
            && let Some(target_tbl) = parsed.get("target").and_then(toml::Value::as_table)
            && !target_tbl.contains_key("sslrootcert")
        {
            return Err(Invalid(format!(
                "{name}: spec.targetCa is set, but [target] comes from extraConfig without \
                 sslrootcert; move [target] into the structured tree, set \
                 sslrootcert = {ca_path:?} in extraConfig, or set targetCa: false on this entry"
            )));
        }
        crate::crd::check_toml_credentials(&name, &parsed)?;
        rendered.insert(format!("{name}.toml"), body);
    }
    Ok(rendered)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec_from(json: serde_json::Value) -> Pg2osyncSpec {
        serde_json::from_value(json).expect("a valid spec")
    }

    fn two_sources() -> Pg2osyncSpec {
        spec_from(serde_json::json!({
            "configs": {
                "billing": {
                    "source": { "url_env": "PG2OSYNC_BILLING_URL" },
                    "target": { "url": "http://opensearch:9200" },
                    "sync": { "invoices": { "table": "public.invoices", "index": "invoices" } }
                },
                "orders": {
                    "source": {
                        "url_env": "PG2OSYNC_ORDERS_URL",
                        "slot_name": "pg2osync_orders",
                        "publication": "pg2osync_pub"
                    },
                    "target": { "url": "http://opensearch:9200" },
                    "metrics": { "bind": "0.0.0.0:9100" },
                    "sync": {
                        "orders": {
                            "table": "public.orders",
                            "index": "orders",
                            "exclude_columns": ["secret_note"],
                            "transform": { "email": "redact" }
                        }
                    },
                    "extraConfig": "[[sync.orders.children]]\ntable = \"public.order_lines\"\n"
                }
            }
        }))
    }

    #[test]
    fn a_two_source_spec_renders_the_checked_in_fixture() {
        let files = render_files(&two_sources()).expect("a valid spec");
        assert_eq!(
            files.keys().cloned().collect::<Vec<_>>(),
            vec!["billing.toml".to_string(), "orders.toml".to_string()]
        );
        assert_eq!(
            files["orders.toml"],
            include_str!("../tests/fixtures/orders.toml"),
        );
        assert_eq!(
            files["billing.toml"],
            include_str!("../tests/fixtures/billing.toml"),
        );
    }

    #[test]
    fn every_rendered_file_is_toml_the_parser_takes() {
        for (name, body) in render_files(&two_sources()).expect("a valid spec") {
            toml::from_str::<toml::Value>(&body).unwrap_or_else(|e| panic!("{name}: {e}"));
        }
    }

    #[test]
    fn a_second_level_of_children_reaches_the_file_nested_in_its_first() {
        // The operator never parses extraConfig, so what has to hold is that
        // appending it after the tree leaves the second level inside the
        // element of the first, where the pipeline reads it from.
        let spec = spec_from(serde_json::json!({
            "config": {
                "sync": { "orders": { "table": "public.orders" } },
                "extraConfig": "[[sync.orders.children]]\ntable = \"public.lines\"\n\
                                field = \"lines\"\nforeign_key = \"order_id\"\n\
                                [[sync.orders.children.children]]\n\
                                table = \"public.options\"\nfield = \"options\"\n\
                                foreign_key = \"line_id\"\n"
            }
        }));
        let body = &render_files(&spec).expect("a valid spec")["pg2osync.toml"];
        let parsed: toml::Value = toml::from_str(body).expect("TOML");
        let orders = &parsed["sync"]["orders"];
        assert_eq!(orders["table"].as_str(), Some("public.orders"));
        let lines = &orders["children"][0];
        assert_eq!(lines["table"].as_str(), Some("public.lines"));
        assert_eq!(
            lines["children"][0]["table"].as_str(),
            Some("public.options"),
            "{body}"
        );
    }

    #[test]
    fn an_unknown_option_reaches_the_file_untouched() {
        // The operator is not a second place an option has to be added: a key
        // it has never heard of renders the way the config file spells it.
        let spec = spec_from(serde_json::json!({
            "config": { "engine": { "a_future_option": 7 } }
        }));
        let files = render_files(&spec).expect("a valid spec");
        assert_eq!(files["pg2osync.toml"], "[engine]\na_future_option = 7\n");
    }

    #[test]
    fn target_ca_fills_sslrootcert_unless_the_entry_overrides_it() {
        let spec = spec_from(serde_json::json!({
            "targetCa": { "configMapName": "quorix-ca", "key": "ca.crt" },
            "configs": {
                "a": { "target": { "url": "https://quorix:9200" } },
                "b": {
                    "target": {
                        "url": "https://other:9200",
                        "sslrootcert": "/custom/ca.pem"
                    }
                },
                "c": { "targetCa": false, "target": { "url": "https://public:9200" } }
            }
        }));
        let files = render_files(&spec).expect("valid spec");
        let a: toml::Value = toml::from_str(&files["a.toml"]).expect("TOML");
        let b: toml::Value = toml::from_str(&files["b.toml"]).expect("TOML");
        let c: toml::Value = toml::from_str(&files["c.toml"]).expect("TOML");
        assert_eq!(
            a["target"]["sslrootcert"].as_str(),
            Some("/etc/pg2osync-ca/ca.crt")
        );
        assert_eq!(b["target"]["sslrootcert"].as_str(), Some("/custom/ca.pem"));
        assert!(c["target"].get("sslrootcert").is_none());

        // `sslrootcert` under `[source]` must not satisfy `[target]` in extraConfig.
        let extra_only = spec_from(serde_json::json!({
            "targetCa": { "configMapName": "quorix-ca", "key": "ca.crt" },
            "config": {
                "extraConfig": "[source]\nsslrootcert = \"/etc/pg-ca/ca.crt\"\n[target]\nurl = \"https://quorix:9200\"\n"
            }
        }));
        let err = render_files(&extra_only).expect_err("extraConfig [target] must be refused");
        assert!(err.0.contains("extraConfig"), "{err}");
    }
}
