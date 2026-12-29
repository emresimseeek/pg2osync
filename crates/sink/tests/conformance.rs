//! The sink conformance suite, run against a live target.
//!
//! Each case needs a server, so each is driven by an environment variable and
//! reports itself as skipped when that variable is unset — `cargo test` on a
//! laptop with nothing running still passes, and the e2e suites set the
//! variable so a pull request really does run them.

use pg2osync_core::sink::{IndexSpec, Sink};
use pg2osync_core::testkit::SinkTestHarness;
use serde_json::json;

/// The reference target runs the same suite, so the kit is a contract rather
/// than a description of the newest sink.
#[tokio::test]
async fn the_opensearch_sink_honours_the_sink_contract() {
    let Ok(url) = std::env::var("PG2OSYNC_TEST_OS_URL") else {
        eprintln!("skipped: set PG2OSYNC_TEST_OS_URL to an OpenSearch to run this");
        return;
    };
    let sink = pg2osync_sink::OpenSearchSink::new(pg2osync_sink::OpenSearchSinkConfig {
        url,
        username: None,
        password: None,
        tls_verify: true,
        sslrootcert: None,
        retry: pg2osync_sink::RetryPolicy::default(),
        require_alias: false,
    })
    .expect("a sink over the target cluster");
    sink.delete_index("conformance_kit")
        .await
        .expect("an index left behind by an earlier run is not this run's state");
    sink.ensure_ready(&[IndexSpec {
        name: "conformance_kit".into(),
        // `weight` is declared so there is a value the target refuses: with no
        // mapping at all, dynamic mapping accepts everything and the
        // partial-batch check would have nothing to provoke.
        mapping: Some(json!({"mappings": {"properties": {
            "name": {"type": "keyword"},
            "weight": {"type": "long"}
        }}})),
        pattern: false,
    }])
    .await
    .expect("the index the mapping creates");

    let report = SinkTestHarness::new(
        "conformance_kit",
        |id| json!({"name": format!("row {id}"), "weight": 7}),
    )
    .with_unacceptable_document(json!({"name": "bad", "weight": "not a number"}))
    .with_index_listing()
    .with_alias_switching()
    .with_legacy_checkpoints()
    .run(&sink)
    .await
    .expect("the OpenSearch sink honours the Sink contract");
    assert!(
        report.skipped.is_empty(),
        "this target can answer every check: {report:?}"
    );
}

/// The other Lucene target answers the same suite: it shares OpenSearch's
/// document model but not its client code, so "OpenSearch passes" says nothing
/// about this one.
#[tokio::test]
async fn the_elasticsearch_sink_honours_the_sink_contract() {
    let Ok(url) = std::env::var("PG2OSYNC_TEST_ES_URL") else {
        eprintln!("skipped: set PG2OSYNC_TEST_ES_URL to an Elasticsearch to run this");
        return;
    };
    let sink = pg2osync_sink::elasticsearch::ElasticsearchSink::new(
        pg2osync_sink::elasticsearch::ElasticsearchSinkConfig {
            url,
            username: None,
            password: None,
            api_key: None,
            tls_verify: true,
            sslrootcert: None,
            retry: pg2osync_sink::RetryPolicy::default(),
            require_alias: false,
        },
    )
    .expect("a sink over the target cluster");
    sink.delete_index("conformance_kit")
        .await
        .expect("an index left behind by an earlier run is not this run's state");
    sink.ensure_ready(&[IndexSpec {
        name: "conformance_kit".into(),
        // as on OpenSearch: a declared field is what gives the partial-batch
        // check a value the target refuses
        mapping: Some(json!({"mappings": {"properties": {
            "name": {"type": "keyword"},
            "weight": {"type": "long"}
        }}})),
        pattern: false,
    }])
    .await
    .expect("the index the mapping creates");

    let report = SinkTestHarness::new(
        "conformance_kit",
        |id| json!({"name": format!("row {id}"), "weight": 7}),
    )
    .with_unacceptable_document(json!({"name": "bad", "weight": "not a number"}))
    .with_index_listing()
    .with_alias_switching()
    .with_legacy_checkpoints()
    .run(&sink)
    .await
    .expect("the Elasticsearch sink honours the Sink contract");
    assert!(
        report.skipped.is_empty(),
        "this target can answer every check: {report:?}"
    );
}
