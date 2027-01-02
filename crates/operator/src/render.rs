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

fn toml_key(key: &str) -> String {
    if !key.is_empty()
        && key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        key.to_string()
    } else {
        serde_json::to_string(key).expect("string serializes to JSON")
    }
}

fn scalar(value: &Value) -> String {
    match value {
        Value::Object(map) => {
            let entries: Vec<String> = map
                .iter()
                .filter(|(_, v)| !v.is_null())
                .map(|(k, v)| format!("{} = {}", toml_key(k), scalar(v)))
                .collect();
            format!("{{ {} }}", entries.join(", "))
        }
        Value::Array(items) => {
            let entries: Vec<String> = items.iter().filter(|v| !v.is_null()).map(scalar).collect();
            format!("[{}]", entries.join(", "))
        }
        other => other.to_string(),
    }
}

fn push_table(out: &mut String, header: &str, table: &Table, skip: &str) {
    out.push_str(&format!("[{header}]\n"));
    for (key, value) in table {
        if key == skip || value.is_null() {
            continue;
        }
        out.push_str(&format!("{} = {}\n", toml_key(key), scalar(value)));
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
        push_table(
            &mut out,
            &format!("sync.{}", toml_key(key)),
            table,
            "transform",
        );
        if let Some(Value::Object(transform)) = table.get("transform") {
            out.push_str(&format!("\n[sync.{}.transform]\n", toml_key(key)));
            for (column, op) in transform {
                if op.is_null() {
                    continue;
                }
                out.push_str(&format!("{} = {}\n", toml_key(column), scalar(op)));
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
    // The operator always probes <PodIP>:9100/healthz; default metrics.bind to
    // 0.0.0.0:9100 when no file in the CR sets it (and metrics are not disabled)
    // so minimal CRs do not restart on kubelet probes every 10 minutes.
    let mut parsed_files: Vec<(String, String, toml::Value)> = Vec::new();
    let mut any_metrics_bind = false;
    let mut any_metrics_enabled = false;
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
        if let Some(m) = parsed.get("metrics").and_then(toml::Value::as_table) {
            if m.get("bind").is_some() {
                any_metrics_bind = true;
            }
            if m.get("enabled").and_then(toml::Value::as_bool) != Some(false) {
                any_metrics_enabled = true;
            }
        } else {
            any_metrics_enabled = true;
        }
        parsed_files.push((format!("{name}.toml"), body, parsed));
    }
    if !any_metrics_bind && any_metrics_enabled {
        if let Some((_, body, _)) = parsed_files
            .iter_mut()
            .find(|(_, _, parsed)| parsed.get("metrics").is_none())
        {
            body.push_str("\n[metrics]\nbind = \"0.0.0.0:9100\"\n");
        } else if let Some((_, body, _)) = parsed_files.first_mut()
            && body.contains("[metrics]\n")
        {
            *body = body.replacen("[metrics]\n", "[metrics]\nbind = \"0.0.0.0:9100\"\n", 1);
        }
    }
    for (file, body, _) in parsed_files {
        rendered.insert(file, body);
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
        assert_eq!(
            files["pg2osync.toml"],
            "[engine]\na_future_option = 7\n\n[metrics]\nbind = \"0.0.0.0:9100\"\n"
        );
    }

    #[test]
    fn parameterized_transforms_and_nulls_render_valid_toml() {
        let spec = spec_from(serde_json::json!({
            "config": {
                "sync": {
                    "orders.v1": {
                        "table": "public.orders",
                        "index": "orders",
                        "soft_delete": null,
                        "transform": {
                            "created_at": { "op": "date", "from": "%Y-%m-%d %H:%M:%S%.f%#z" }
                        }
                    }
                }
            }
        }));
        let files = render_files(&spec).expect("valid TOML");
        let parsed: toml::Value = toml::from_str(&files["pg2osync.toml"]).expect("TOML");
        assert_eq!(
            parsed["sync"]["orders.v1"]["transform"]["created_at"]["op"].as_str(),
            Some("date")
        );
        assert!(parsed["sync"]["orders.v1"].get("soft_delete").is_none());
        assert_eq!(parsed["metrics"]["bind"].as_str(), Some("0.0.0.0:9100"));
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
