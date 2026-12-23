//! Stagger Pingora connection attempts before sending any inference request.
//! Address-family interleaving and the default delay follow RFC 8305 §4–5.
use futures_util::future::select_ok;
use std::{
    collections::{BTreeSet, VecDeque},
    future::Future,
    net::SocketAddr,
    time::Duration,
};
use tokio::time::{Instant, sleep_until};

pub(super) fn interleave(addresses: impl IntoIterator<Item = SocketAddr>) -> Vec<SocketAddr> {
    let mut seen = BTreeSet::new();
    let addresses: Vec<_> = addresses
        .into_iter()
        .filter(|address| seen.insert(*address))
        .collect();
    let Some(first) = addresses.first() else {
        return Vec::new();
    };
    let ipv6_first = first.is_ipv6();
    let (mut preferred, mut alternate): (VecDeque<_>, VecDeque<_>) = addresses
        .into_iter()
        .partition(|address| address.is_ipv6() == ipv6_first);
    let mut result = Vec::new();
    while !preferred.is_empty() || !alternate.is_empty() {
        if let Some(address) = preferred.pop_front() {
            result.push(address);
        }
        if let Some(address) = alternate.pop_front() {
            result.push(address);
        }
    }
    result
}

pub(super) async fn connect_first<T, E, F, Fut>(
    addresses: Vec<SocketAddr>,
    delay: Duration,
    connect: F,
) -> Option<Result<T, E>>
where
    F: Fn(SocketAddr) -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    if addresses.is_empty() {
        return None;
    }
    if let [only] = addresses.as_slice() {
        return Some(connect(*only).await);
    }
    let started = Instant::now();
    let connect = &connect;
    let attempts = addresses.into_iter().enumerate().map(|(index, address)| {
        Box::pin(async move {
            let offset = delay.saturating_mul(u32::try_from(index).unwrap_or(u32::MAX));
            // A zero-duration Tokio sleep can still defer the first connection
            // (including a pooled one) to the next timer tick.
            if !offset.is_zero() {
                sleep_until(started + offset).await;
            }
            connect(address).await
        })
    });
    // select_ok polls all pending attempts and returns the first successful one.
    // Dropping the remaining futures cancels their timers and uncommitted sockets.
    Some(select_ok(attempts).await.map(|(winner, remaining)| {
        drop(remaining);
        winner
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        future::pending,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };
    use tokio::time::timeout;

    #[test]
    fn address_order_preserves_resolver_preference_and_interleaves_families() {
        let addresses = [
            "[::1]:1",
            "[::1]:2",
            "127.0.0.1:3",
            "127.0.0.1:4",
            "[::1]:1",
        ];
        let result = interleave(addresses.map(|value| value.parse().unwrap()));
        assert_eq!(
            result.iter().map(SocketAddr::port).collect::<Vec<_>>(),
            [1, 3, 2, 4]
        );
        let result = interleave(result.into_iter().rev());
        assert_eq!(
            result.iter().map(SocketAddr::port).collect::<Vec<_>>(),
            [4, 2, 3, 1]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn ready_first_address_completes_in_the_first_poll() {
        use futures_util::FutureExt;
        let primary = "127.0.0.1:1".parse().unwrap();
        for addresses in [vec![primary], vec![primary, "[::1]:2".parse().unwrap()]] {
            let attempt = connect_first(
                addresses,
                Duration::from_millis(250),
                |address| async move { Ok::<_, ()>(address) },
            );
            assert_eq!(attempt.now_or_never(), Some(Some(Ok(primary))));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_connection_does_not_block_other_addresses_and_is_cancelled() {
        struct Guard(Arc<AtomicUsize>);
        impl Drop for Guard {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        let cancelled = Arc::new(AtomicUsize::new(0));
        let started = Instant::now();
        let result = connect_first(
            vec!["[::1]:1".parse().unwrap(), "127.0.0.1:2".parse().unwrap()],
            Duration::from_millis(250),
            |address| {
                let cancelled = cancelled.clone();
                async move {
                    if address.is_ipv6() {
                        let _guard = Guard(cancelled);
                        pending::<()>().await;
                    }
                    Ok::<_, ()>(address)
                }
            },
        )
        .await
        .unwrap()
        .unwrap();
        assert!(result.is_ipv4());
        assert_eq!(started.elapsed(), Duration::from_millis(250));
        assert_eq!(cancelled.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn all_failures_empty_resolution_and_total_deadline_are_bounded() {
        let addresses = vec![
            "127.0.0.1:1".parse().unwrap(),
            "127.0.0.1:2".parse().unwrap(),
        ];
        let result = connect_first(addresses.clone(), Duration::from_millis(250), |_| async {
            Err::<(), _>("connect failed")
        })
        .await;
        assert_eq!(result, Some(Err("connect failed")));
        let result = connect_first(Vec::new(), Duration::from_millis(250), |_| async {
            Ok::<_, ()>(())
        })
        .await;
        assert_eq!(result, None);
        assert!(
            timeout(
                Duration::from_secs(1),
                connect_first(addresses, Duration::from_millis(250), |_| pending::<
                    Result<(), ()>,
                >(
                ))
            )
            .await
            .is_err()
        );
    }
}
