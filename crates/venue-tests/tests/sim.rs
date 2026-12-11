//! SimBroker passes the kit.

use stratwright_venue_tests::{SimHarness, run_all};

#[tokio::test]
async fn sim_broker_passes_the_kit() {
    let mut h = SimHarness::new();
    let failed = run_all(&mut h).await;
    assert!(failed.is_empty(), "{failed:#?}");
}
