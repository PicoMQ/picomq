use std::time::Duration;

use tokio::sync::watch;

pub async fn tick(rx: &mut watch::Receiver<bool>, period: Duration) -> Option<bool> {
    let sleep = tokio::time::sleep(period);
    tokio::pin!(sleep);
    loop {
        tokio::select! {
            () = &mut sleep => {
                if rx.has_changed().is_err() {
                    return None;
                }
                return Some(*rx.borrow_and_update());
            }
            changed = rx.changed() => {
                if changed.is_err() {
                    return None;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn exits_immediately_when_sender_drops() {
        let (tx, mut rx) = watch::channel(true);
        let waiter = tokio::spawn(async move { tick(&mut rx, Duration::from_secs(60)).await });

        tokio::time::sleep(Duration::from_millis(5)).await;
        drop(tx);

        let result = tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .expect("tick did not wake on sender drop")
            .unwrap();
        assert_eq!(result, None);
    }

    #[tokio::test]
    async fn returns_latest_value_after_period() {
        let (tx, mut rx) = watch::channel(false);
        let waiter = tokio::spawn(async move { tick(&mut rx, Duration::from_millis(20)).await });

        tokio::time::sleep(Duration::from_millis(5)).await;
        tx.send(true).unwrap();

        assert_eq!(waiter.await.unwrap(), Some(true));
    }
}
