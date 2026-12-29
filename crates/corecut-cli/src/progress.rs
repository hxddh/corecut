//! A line on the terminal while a command reads for long.

use std::io::{IsTerminal, Write};
use std::time::{Duration, Instant};

use corecut_core::probe::Telemetry;

use crate::human::bytes;

/// Run `fut`. On a terminal, say what it has read so far once it takes over
/// a second; the line is gone when it is done.
pub async fn watched<F: Future>(tel: &Telemetry, fut: F) -> F::Output {
    let mut err = std::io::stderr();
    if !err.is_terminal() {
        return fut.await;
    }
    tokio::pin!(fut);
    let start = Instant::now();
    let mut tick = tokio::time::interval(Duration::from_millis(500));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut shown = false;
    loop {
        tokio::select! {
            out = &mut fut => {
                if shown {
                    let _ = write!(err, "\r\x1b[K").and_then(|()| err.flush());
                }
                return out;
            }
            _ = tick.tick() => {
                let t = start.elapsed().as_secs();
                if t > 0 {
                    let s = tel.snapshot();
                    let _ = write!(err, "\r{}\x1b[K", line(t, s.get + s.head + s.list, s.wire_bytes))
                        .and_then(|()| err.flush());
                    shown = true;
                }
            }
        }
    }
}

fn line(seconds: u64, requests: u64, read: u64) -> String {
    format!(
        "reading: {requests} request(s), {}, {seconds} s",
        bytes(read)
    )
}
