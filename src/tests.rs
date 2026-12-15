use pandion_core::Signal;
use pandion_core::schema::{logs_schema, metrics_schema, traces_schema};

use crate::{Compression, DatadogFormat, DatadogLimits, parse_logs, parse_metrics, parse_traces};

fn limits() -> DatadogLimits {
    DatadogLimits::default()
}

#[test]
fn parses_v04_trace_json() {
    let payload = br#"[[
      {"trace_id":123,"span_id":456,"parent_id":0,"name":"GET /","resource":"GET /x",
       "service":"api","start":1000,"duration":500,"error":0,
       "meta":{"http.method":"GET"},"metrics":{"http.status":200}}
    ]]"#;
    let batches =
        parse_traces(payload, DatadogFormat::Json, Compression::None, &limits()).expect("traces");
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
    assert_eq!(batches[0].signal, Signal::Traces);
    assert_eq!(
        batches[0].rows.schema().fields().len(),
        traces_schema().fields().len()
    );
}

#[test]
fn parses_legacy_trace_arrays() {
    let payload = br#"[[[123,456,0,"name","res","svc",1000,500,1,{"k":"v"},{}]]]"#;
    let batches =
        parse_traces(payload, DatadogFormat::Json, Compression::None, &limits()).expect("traces");
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
}

#[test]
fn parses_gzip_trace_payload() {
    use flate2::Compression as Gz;
    use flate2::write::GzEncoder;
    use std::io::Write as _;
    let raw = br#"[{"trace_id":1,"span_id":2,"name":"n","service":"s","start":1,"duration":2}]"#;
    let mut encoder = GzEncoder::new(Vec::new(), Gz::default());
    encoder.write_all(raw).expect("write");
    let compressed = encoder.finish().expect("finish");
    let batches = parse_traces(
        &compressed,
        DatadogFormat::Json,
        Compression::Gzip,
        &limits(),
    )
    .expect("gzip traces");
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
}

#[test]
fn parses_msgpack_trace_payload() {
    let value: serde_json::Value = serde_json::from_str(
        r#"[[{"trace_id":7,"span_id":8,"name":"n","service":"s","start":10,"duration":20}]]"#,
    )
    .expect("json");
    let bytes = rmp_serde::to_vec(&value).expect("msgpack");
    let batches = parse_traces(&bytes, DatadogFormat::MsgPack, Compression::None, &limits())
        .expect("msgpack traces");
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
}

#[test]
fn parses_metric_series_v2() {
    let payload = br#"{"series":[{"metric":"requests","type":1,"interval":10,
      "tags":["service:api","env:prod"],"source_type_name":"agent",
      "points":[[1700000000.0,12.5]]},
      {"metric":"latency","type":3,"tags":["service:api"],"points":[[1700000001.0,0.25]]},
      {"metric":"dist","type":3,"tags":[],"points":[[1700000002.0,[1.0,2.0,3.0]]]}]}"#;
    let batches =
        parse_metrics(payload, DatadogFormat::Json, Compression::None, &limits()).expect("metrics");
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 3);
    assert_eq!(
        batches[0].rows.schema().fields().len(),
        metrics_schema().fields().len()
    );
}

#[test]
fn parses_logs_json() {
    let payload = br#"[{"message":"hello","status":"error","timestamp":1700000000000,
      "service":"api","hostname":"h1","ddsource":"go","ddtags":"env:prod,version:1",
      "attributes":{"request.id":"abc"}}]"#;
    let batches =
        parse_logs(payload, DatadogFormat::Json, Compression::None, &limits()).expect("logs");
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
    assert_eq!(
        batches[0].rows.schema().fields().len(),
        logs_schema().fields().len()
    );
}

#[test]
fn rejects_bad_payloads_and_enforces_limits() {
    assert!(
        parse_logs(
            b"not json",
            DatadogFormat::Json,
            Compression::None,
            &limits()
        )
        .is_err()
    );
    let too_small = DatadogLimits {
        max_input_bytes: 1,
        ..DatadogLimits::default()
    };
    assert!(parse_logs(b"[]", DatadogFormat::Json, Compression::None, &too_small).is_err());
}
