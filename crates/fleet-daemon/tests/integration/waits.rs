//! The shared wait bounds both retries and a check stalled in I/O.

use crate::wait;

use std::time::Duration;

#[tokio::test(start_paused = true)]
async fn a_wait_returns_the_evidence_when_it_arrives() {
    let (send, mut receive) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        let _ = send.send("committed");
    });
    let evidence = wait::wait_for("commit", async || receive.try_recv().ok()).await;
    assert_eq!(evidence, "committed");
}

#[tokio::test(start_paused = true)]
#[should_panic(expected = "waiting for stalled read")]
async fn a_check_stalled_in_io_is_bounded_too() {
    wait::wait_for_within("stalled read", Duration::from_millis(20), || async {
        std::future::pending::<Option<()>>().await
    })
    .await;
}
