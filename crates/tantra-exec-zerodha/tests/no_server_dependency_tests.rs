//! The Zerodha adapter must not pull server or upper-tier crates into its
//! default dependency set.

#[test]
fn default_dependencies_have_no_server_crates() {
    let manifest = include_str!("../Cargo.toml");
    let mut in_deps = false;
    for line in manifest.lines() {
        let t = line.trim();
        if t.starts_with('[') {
            in_deps = t == "[dependencies]";
            continue;
        }
        if !in_deps {
            continue;
        }
        for banned in [
            "axum",
            "tower",
            "tantra-ledger",
            "tantra-runtime",
            "tantra-agent",
        ] {
            let is_dep = t.strip_prefix(banned).is_some_and(|r| {
                r.trim_start().starts_with('=') || r.starts_with('.') || r.starts_with('-')
            });
            if is_dep {
                assert!(
                    t.contains("optional = true"),
                    "non-optional `{banned}` in [dependencies]: {t}"
                );
            }
        }
    }
}
