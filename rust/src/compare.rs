//! The crate side by side with the Go package (ATT-90). Go's `TestCompare`
//! (compare_test.go) writes generated dispatches and the Go's answers into
//! `$CMP_DIR/go-events.json`; this test runs the same inputs through the crate and prints
//! how many it compared and every difference. With no `CMP_DIR` it returns at once, so
//! `cargo test` passes over it. README.md, Testing, says how to run it.

use std::cell::Cell;

use serde_json::Value;

use crate::*;

thread_local! {
    /// Nanoseconds the outbox's clock is moved by on this thread: the comparison sets it
    /// so a case reads the time the Go run read (compare_outbox.rs).
    pub(crate) static CLOCK_SHIFT: Cell<i64> = const { Cell::new(0) };
}

#[test]
fn every_answer_is_gos() {
    let Some(dir) = std::env::var("CMP_DIR").ok().filter(|d| !d.is_empty()) else {
        return;
    };
    let text = std::fs::read(format!("{dir}/go-events.json")).unwrap();
    let cases: Vec<Value> = serde_json::from_slice(&text).unwrap();
    let mut counts = std::collections::BTreeMap::<String, (usize, usize)>::new();
    for c in &cases {
        let op = c["op"].as_str().unwrap();
        let input = c["in"].as_str().unwrap();
        let arg = c["arg"].as_str().unwrap_or("");
        let event = || gojson::unmarshal::<Event>(input.as_bytes()).unwrap();
        let got = match op {
            "canonical" => {
                String::from_utf8(gojson::marshal(&event().canonical()).unwrap()).unwrap()
            }
            "valid" => match event().valid() {
                Ok(()) => "ok".to_string(),
                Err(e) => e.to_string(),
            },
            "sentence" => event().sentence(),
            "badge" => badge(arg),
            "is_release" => is_release(input, arg).to_string(),
            "vocabulary" => vocabulary(),
            _ => panic!("unknown op {op}"),
        };
        let want = c["out"].as_str().unwrap();
        let n = counts.entry(op.to_string()).or_default();
        n.0 += 1;
        if got != want {
            n.1 += 1;
            println!("DIFF {op} {input:?} {arg:?}\n  go:   {want:?}\n  rust: {got:?}");
        }
    }
    let mut total = (0, 0);
    for (op, (n, d)) in &counts {
        println!("{op}: {n} cases, {d} differences");
        total = (total.0 + n, total.1 + d);
    }
    println!("all: {} cases, {} differences", total.0, total.1);
    assert_eq!(total.1, 0);
}
