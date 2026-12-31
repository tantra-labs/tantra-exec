//! Gap 0022 item 6: F&O freeze records are keyed by their own exchange, not NSE.

use tantra_core::{Exchange, InstrumentId};
use tantra_exec_router::slicer::{FreezeLimitCatalog, builtin_index_freezes};

#[test]
fn csv_segments_map_to_their_exchange() {
    let csv = "INSTRUMENT,SEGMENT,LOT_SIZE_UNITS,FRZ_QTY\n\
        NIFTY,NFO,50,1800\n\
        FUTX,FNO,10,100\n\
        USDINR,CDS,1000,5000\n\
        SENSEX,BFO,10,1000\n";
    let catalog = FreezeLimitCatalog::from_csv(csv).unwrap();
    let limit = |ex, sym: &str| catalog.slicing_limit(&InstrumentId::try_new(ex, sym).unwrap());
    assert!(limit(Exchange::Nfo, "NIFTY").is_some());
    assert!(limit(Exchange::Nse, "NIFTY").is_none(), "no NSE rewrite");
    assert!(limit(Exchange::Nfo, "FUTX").is_some());
    assert!(limit(Exchange::Cds, "USDINR").is_some());
    assert!(limit(Exchange::Bse, "SENSEX").is_some());
}

#[test]
fn builtin_index_freezes_are_nfo() {
    let catalog = {
        let mut c = FreezeLimitCatalog::new();
        for r in builtin_index_freezes() {
            c.insert(r).unwrap();
        }
        c
    };
    let nifty = InstrumentId::try_new(Exchange::Nfo, "NIFTY").unwrap();
    assert!(catalog.slicing_limit(&nifty).is_some());
    let on_nse = InstrumentId::try_new(Exchange::Nse, "NIFTY").unwrap();
    assert!(catalog.slicing_limit(&on_nse).is_none());
}
