//! The Zerodha adapter must never pull server or upper-tier crates into its
//! dependencies (plan 0026 Phase 0.4).

#[test]
fn dependencies_have_no_server_or_upper_tier_crates() {
    let manifest = include_str!("../Cargo.toml");
    let mut in_deps = false;
    for line in manifest.lines() {
        let t = line.trim();
        if t.starts_with('[') {
            in_deps = t == "[dependencies]";
            continue;
        }
        if !in_deps || t.is_empty() || t.starts_with('#') {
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
            assert!(!is_dep, "banned `{banned}` in [dependencies]: {t}");
        }
    }
}
