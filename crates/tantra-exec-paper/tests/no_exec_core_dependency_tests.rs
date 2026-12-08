//! Architecture guard: the default build of `tantra-exec-paper` must not
//! depend on `tantra-exec-core`; it is only reachable via the optional
//! `broker-adapter` feature (plan 0026 Phase 1.4).

const MANIFEST: &str = include_str!("../Cargo.toml");

fn section(name: &str) -> Vec<&'static str> {
    let header = format!("[{name}]");
    let mut inside = false;
    let mut lines = Vec::new();
    for line in MANIFEST.lines() {
        let t = line.trim();
        if t.starts_with('[') {
            inside = t == header;
            continue;
        }
        if inside && !t.is_empty() && !t.starts_with('#') {
            lines.push(t);
        }
    }
    lines
}

#[test]
fn dependencies_section_is_parsed() {
    assert!(
        section("dependencies")
            .iter()
            .any(|l| l.starts_with("tantra-core"))
    );
}

#[test]
fn exec_core_is_optional() {
    let line = section("dependencies")
        .into_iter()
        .find(|l| l.starts_with("tantra-exec-core"))
        .expect("tantra-exec-core dependency line");
    assert!(line.contains("optional = true"), "not optional: {line}");
}

#[test]
fn no_forbidden_tantra_dependencies() {
    for forbidden in ["tantra-agent", "tantra-runtime"] {
        for line in section("dependencies") {
            assert!(
                !line.contains(forbidden),
                "forbidden dependency `{forbidden}`: {line}"
            );
        }
    }
}

#[test]
fn broker_adapter_feature_is_defined() {
    assert!(
        section("features")
            .iter()
            .any(|l| l.starts_with("broker-adapter"))
    );
}
