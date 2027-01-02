use std::future::Future;
use std::io;
use std::time::Duration;

use tokio::net::TcpStream;
use tokio::time::Instant;

use crate::address::BoxAddress;

pub const KEEP_TRYING: Duration = Duration::from_secs(30);
const BETWEEN_TRIES: Duration = Duration::from_secs(2);
const CONNECT: Duration = Duration::from_secs(5);
const REFUSED_AT_ONCE: Duration = Duration::from_millis(500);

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Unreached {
    #[error("The box is busy or can't be reached")]
    BusyOrUnreachable,
    #[error("macOS may be blocking Cairn from your local network. Turn on Cairn in System Settings → Privacy & Security → Local Network, then try again")]
    LocalNetworkBlocked,
}

pub enum Try<T, E> {
    Done(T),
    Again,
    Stop(E),
}

// WHY: an attacker can hold all of a box's connections, so one refusal proves nothing; the same limit keeps the operator from waiting on a box that will never answer.
pub async fn keep_trying<T, E, F>(mut attempt: impl FnMut() -> F) -> Result<T, E>
where
    E: From<Unreached>,
    F: Future<Output = Try<T, E>>,
{
    let deadline = Instant::now() + KEEP_TRYING;
    loop {
        match tokio::time::timeout_at(deadline, attempt()).await {
            Ok(Try::Done(done)) => return Ok(done),
            Ok(Try::Stop(error)) => return Err(error),
            Ok(Try::Again) if Instant::now() + BETWEEN_TRIES < deadline => {
                tokio::time::sleep(BETWEEN_TRIES).await;
            }
            Ok(Try::Again) | Err(_) => return Err(Unreached::BusyOrUnreachable.into()),
        }
    }
}

pub async fn dial(address: &BoxAddress) -> Result<TcpStream, Unreached> {
    let started = Instant::now();
    match tokio::time::timeout(CONNECT, TcpStream::connect(address.socket())).await {
        Ok(Ok(stream)) => Ok(stream),
        Ok(Err(error)) => Err(why(&error, started.elapsed())),
        Err(_) => Err(Unreached::BusyOrUnreachable),
    }
}

// WHY: macOS reports a denied Local Network permission only as "no route to host", given at once. A missing machine gives the same error after address lookup times out, so the time taken is the only difference.
fn why(error: &io::Error, took: Duration) -> Unreached {
    if cfg!(target_os = "macos")
        && error.raw_os_error() == Some(libc::EHOSTUNREACH)
        && took < REFUSED_AT_ONCE
    {
        return Unreached::LocalNetworkBlocked;
    }
    Unreached::BusyOrUnreachable
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    #[tokio::test(start_paused = true)]
    async fn a_box_held_busy_is_given_up_on_at_thirty_seconds() {
        for hangs in [false, true] {
            let started = Instant::now();
            let gave_up: Result<(), Unreached> = keep_trying(|| async move {
                if hangs {
                    std::future::pending::<()>().await;
                }
                Try::Again
            })
            .await;
            assert_eq!(gave_up, Err(Unreached::BusyOrUnreachable));
            assert!(started.elapsed() <= KEEP_TRYING);
            assert!(started.elapsed() >= KEEP_TRYING - BETWEEN_TRIES * 2);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_box_that_frees_up_connects_soon_after() {
        let started = Instant::now();
        let freed_at = started + Duration::from_secs(12);
        let connected: Result<u8, Unreached> = keep_trying(|| async move {
            if Instant::now() < freed_at {
                Try::Again
            } else {
                Try::Done(7)
            }
        })
        .await;
        assert_eq!(connected, Ok(7));
        assert!(Instant::now() < freed_at + Duration::from_secs(10));
    }

    #[tokio::test(start_paused = true)]
    async fn a_final_refusal_is_not_retried() {
        let tries = Cell::new(0);
        let refused: Result<(), Unreached> = keep_trying(|| {
            tries.set(tries.get() + 1);
            async { Try::Stop(Unreached::LocalNetworkBlocked) }
        })
        .await;
        assert_eq!(refused, Err(Unreached::LocalNetworkBlocked));
        assert_eq!(tries.get(), 1);
    }

    #[test]
    fn only_an_immediate_no_route_on_a_mac_points_to_the_permission() {
        let no_route = io::Error::from_raw_os_error(libc::EHOSTUNREACH);
        let soon = Duration::from_millis(5);
        assert_eq!(
            why(&no_route, soon) == Unreached::LocalNetworkBlocked,
            cfg!(target_os = "macos")
        );
        assert_eq!(
            why(&no_route, Duration::from_secs(3)),
            Unreached::BusyOrUnreachable
        );
        assert_eq!(
            why(&io::Error::from_raw_os_error(libc::ECONNREFUSED), soon),
            Unreached::BusyOrUnreachable
        );
    }
}
