//! Per-stream flow control for multiplexed tunnel bodies.
//!
//! Every tunnel carries many HTTP streams over one WebSocket. Without flow control
//! the peer that reads the socket must either block on a slow stream (which freezes
//! every other stream on the tunnel) or buffer without limit. These primitives give
//! each stream (an HTTP body or one direction of a proxied WebSocket) its own credit
//! window instead, in the style of HTTP/2:
//!
//! * The sending peer holds a [`SendWindow`] of [`STREAM_WINDOW`] bytes. It reserves
//!   credit before each body frame and waits when the window is empty.
//! * The receiving peer queues frames in a [`stream_channel`] without ever blocking
//!   its socket reader. As the final consumer takes data out, the receiver returns
//!   the credit with a `WindowUpdate` frame.
//!
//! A sender that respects the window never has more than [`STREAM_WINDOW`] bytes
//! queued on the other side, so memory per stream stays bounded. Small and empty
//! frames are charged [`MIN_FRAME_COST`], which bounds the number of queued frames too.

use bytes::Bytes;
use std::{
    future::poll_fn,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll},
};
use tokio::sync::{Notify, Semaphore, mpsc};

/// Bytes a peer may send on one stream before it must wait for a `WindowUpdate`.
pub const STREAM_WINDOW: u32 = 1024 * 1024;

/// Consumed bytes are reported back once they reach this amount, so a steady
/// stream costs one small `WindowUpdate` frame per half window.
const CREDIT_BATCH: u32 = STREAM_WINDOW / 2;

/// Most credit a single frame can cost, however large it is.
///
/// Liveness: a receiver that has drained its queue can still sit on almost a full
/// batch of credit it has not reported yet. Whatever is left of the window must be
/// enough for the most expensive frame, or a sender could wait for credit that
/// never comes.
pub const MAX_FRAME_COST: u32 = STREAM_WINDOW - CREDIT_BATCH;

/// Least credit a single frame can cost, however small it is.
///
/// Every queued frame takes memory beyond its payload. If an empty frame were free,
/// a peer could queue any number of them without ever using up its window. With a
/// floor on the cost, one stream never holds more than
/// `STREAM_WINDOW / MIN_FRAME_COST` frames.
pub const MIN_FRAME_COST: u32 = 256;

/// Largest HTTP body chunk a sender puts in one frame. Bigger chunks are split with
/// [`split_body`] first, so HTTP bodies are always charged their exact size.
pub const MAX_BODY_CHUNK: usize = 256 * 1024;

const _: () = assert!(MAX_BODY_CHUNK as u32 <= MAX_FRAME_COST);

/// Splits a body chunk into frames of at most [`MAX_BODY_CHUNK`] bytes without copying.
pub fn split_body(mut data: Bytes) -> impl Iterator<Item = Bytes> {
    std::iter::from_fn(move || {
        if data.is_empty() {
            None
        } else {
            let take = data.len().min(MAX_BODY_CHUNK);
            Some(data.split_to(take))
        }
    })
}

/// Credit charged for a frame of `len` bytes. Both peers must compute it the same way.
///
/// A WebSocket message cannot be split, so one frame can be larger than the whole
/// window. Its cost is capped at [`MAX_FRAME_COST`]: such a frame can always be sent
/// once the receiver has caught up, and at most two of them are ever queued.
///
/// A small or empty frame costs [`MIN_FRAME_COST`], so the number of queued frames
/// is bounded as well as their bytes.
pub fn frame_cost(len: usize) -> u32 {
    len.clamp(MIN_FRAME_COST as usize, MAX_FRAME_COST as usize) as u32
}

/// The stream was closed while the sender waited for credit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WindowClosed;

/// Send-side credit for one stream.
#[derive(Debug)]
pub struct SendWindow {
    credit: Semaphore,
}

impl SendWindow {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            credit: Semaphore::new(STREAM_WINDOW as usize),
        })
    }

    /// Waits until the peer has room for a frame of `len` bytes, then takes the credit.
    pub async fn reserve(&self, len: usize) -> Result<(), WindowClosed> {
        match self.credit.acquire_many(frame_cost(len)).await {
            Ok(permit) => {
                permit.forget();
                Ok(())
            }
            Err(_) => Err(WindowClosed),
        }
    }

    /// Applies a `WindowUpdate` from the peer.
    ///
    /// The window never grows past [`STREAM_WINDOW`], so a peer that sends bogus
    /// credit cannot make this side send more than one window ahead.
    pub fn grant(&self, credit: u32) {
        let room = (STREAM_WINDOW as usize).saturating_sub(self.credit.available_permits());
        self.credit.add_permits((credit as usize).min(room));
    }

    /// Wakes a waiting sender with [`WindowClosed`]. Used when the stream ends early.
    pub fn close(&self) {
        self.credit.close();
    }

    /// Credit that can be used right now.
    pub fn available(&self) -> u32 {
        self.credit.available_permits() as u32
    }
}

struct Shared {
    /// Bytes queued for the consumer and not taken out yet.
    buffered: AtomicUsize,
    drained: Notify,
}

/// Result of queueing a frame on the receive side.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Push {
    /// The frame fits in the window.
    Queued,
    /// More than [`STREAM_WINDOW`] bytes are now queued: the peer sent without credit.
    /// The frame was queued anyway. The caller decides what to do: fail the stream
    /// for a flow-controlled peer, or call [`StreamSender::wait_for_room`] for a
    /// legacy peer that has no window.
    Overrun,
}

/// The consumer of the stream is gone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamClosed;

/// Creates the receive-side queue for one stream.
pub fn stream_channel<T>() -> (StreamSender<T>, StreamReceiver<T>) {
    let (tx, rx) = mpsc::unbounded_channel();
    let shared = Arc::new(Shared {
        buffered: AtomicUsize::new(0),
        drained: Notify::new(),
    });
    (
        StreamSender {
            tx,
            shared: shared.clone(),
        },
        StreamReceiver {
            rx,
            shared,
            unreported: 0,
        },
    )
}

/// Held by the socket reader. Queueing never blocks.
pub struct StreamSender<T> {
    tx: mpsc::UnboundedSender<(T, u32)>,
    shared: Arc<Shared>,
}

impl<T> Clone for StreamSender<T> {
    fn clone(&self) -> Self {
        Self {
            tx: self.tx.clone(),
            shared: self.shared.clone(),
        }
    }
}

impl<T> StreamSender<T> {
    /// Queues `item`, charging `len` bytes against the stream window.
    pub fn push(&self, item: T, len: usize) -> Result<Push, StreamClosed> {
        let cost = frame_cost(len);
        let buffered = self
            .shared
            .buffered
            .fetch_add(cost as usize, Ordering::AcqRel)
            + cost as usize;
        if self.tx.send((item, cost)).is_err() {
            return Err(StreamClosed);
        }
        if buffered > STREAM_WINDOW as usize {
            Ok(Push::Overrun)
        } else {
            Ok(Push::Queued)
        }
    }

    /// Waits until the consumer has drained the queue back inside the window, or is gone.
    ///
    /// Only for peers without flow control: this blocks the caller, which is exactly
    /// the head-of-line blocking that the credit window exists to avoid.
    pub async fn wait_for_room(&self) {
        loop {
            let drained = self.shared.drained.notified();
            tokio::pin!(drained);
            drained.as_mut().enable();
            if self.shared.buffered.load(Ordering::Acquire) <= STREAM_WINDOW as usize
                || self.tx.is_closed()
            {
                return;
            }
            tokio::select! {
                _ = &mut drained => {}
                _ = self.tx.closed() => return,
            }
        }
    }
}

/// Held by the consumer of the stream.
pub struct StreamReceiver<T> {
    rx: mpsc::UnboundedReceiver<(T, u32)>,
    shared: Arc<Shared>,
    /// Consumed bytes not yet returned to the peer as credit.
    unreported: u32,
}

impl<T> StreamReceiver<T> {
    pub async fn recv(&mut self) -> Option<T> {
        poll_fn(|cx| self.poll_recv(cx)).await
    }

    pub fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Option<T>> {
        match self.rx.poll_recv(cx) {
            Poll::Ready(Some((item, cost))) => {
                self.shared
                    .buffered
                    .fetch_sub(cost as usize, Ordering::AcqRel);
                self.shared.drained.notify_waiters();
                self.unreported = self.unreported.saturating_add(cost);
                Poll::Ready(Some(item))
            }
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }

    /// Credit to send to the peer in a `WindowUpdate`, once enough has been consumed.
    ///
    /// Call after every received item when the peer uses flow control. Credit that
    /// is never sent stalls the stream, so the caller must deliver the frame.
    pub fn take_credit(&mut self) -> Option<u32> {
        if self.unreported >= CREDIT_BATCH {
            Some(std::mem::take(&mut self.unreported))
        } else {
            None
        }
    }
}

impl<T> Drop for StreamReceiver<T> {
    fn drop(&mut self) {
        // Closing the channel is what wakes `wait_for_room`; the notify covers a
        // waiter that checked `is_closed` just before the receiver went away.
        self.rx.close();
        self.shared.drained.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    const WINDOW: usize = STREAM_WINDOW as usize;
    /// Half a window: the most a single frame costs, so two of them fill the window.
    const HALF: usize = MAX_FRAME_COST as usize;

    async fn exhaust(window: &SendWindow) {
        window.reserve(HALF).await.unwrap();
        window.reserve(HALF).await.unwrap();
        assert_eq!(window.available(), 0);
    }

    #[test]
    fn frame_cost_has_a_floor_and_a_cap() {
        assert_eq!(frame_cost(0), MIN_FRAME_COST);
        assert_eq!(frame_cost(1), MIN_FRAME_COST);
        assert_eq!(frame_cost(4096), 4096);
        assert_eq!(frame_cost(MAX_BODY_CHUNK), MAX_BODY_CHUNK as u32);
        assert_eq!(frame_cost(WINDOW * 3), MAX_FRAME_COST);
    }

    #[tokio::test]
    async fn send_window_blocks_until_credit_is_granted() {
        let window = SendWindow::new();
        exhaust(&window).await;
        assert_eq!(window.available(), 0);

        let waiter = {
            let window = window.clone();
            tokio::spawn(async move { window.reserve(4096).await })
        };
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!waiter.is_finished(), "sender must wait for credit");

        window.grant(4096);
        assert_eq!(waiter.await.unwrap(), Ok(()));
    }

    #[tokio::test]
    async fn send_window_ignores_credit_beyond_the_window() {
        let window = SendWindow::new();
        window.grant(u32::MAX);
        assert_eq!(window.available(), STREAM_WINDOW);

        window.reserve(1000).await.unwrap();
        window.grant(u32::MAX);
        assert_eq!(window.available(), STREAM_WINDOW);
    }

    #[test]
    fn split_body_keeps_every_byte_in_order() {
        let data: Vec<u8> = (0..MAX_BODY_CHUNK * 2 + 123).map(|i| i as u8).collect();
        let parts: Vec<Bytes> = split_body(Bytes::from(data.clone())).collect();
        assert_eq!(parts.len(), 3);
        assert!(parts.iter().all(|p| p.len() <= MAX_BODY_CHUNK));
        assert_eq!(parts.concat(), data);

        assert_eq!(split_body(Bytes::new()).count(), 0);
        assert_eq!(split_body(Bytes::from_static(b"small")).count(), 1);
    }

    /// Sender and receiver wired together the way the tunnel wires them: the stream
    /// must never stop while the consumer keeps reading, whatever the frame size.
    #[tokio::test]
    async fn stream_never_stalls_while_the_consumer_reads() {
        // The last sizes are unsplittable WebSocket messages around and above the window.
        for frame_len in [
            1usize,
            1000,
            64 * 1024,
            MAX_BODY_CHUNK - 1,
            MAX_BODY_CHUNK,
            WINDOW / 2 + 1,
            WINDOW - 1,
            WINDOW * 3,
        ] {
            let frames = (4 * WINDOW / frame_len).clamp(8, 5000);
            let window = SendWindow::new();
            let (tx, mut rx) = stream_channel::<()>();

            let sender = {
                let window = window.clone();
                tokio::spawn(async move {
                    for _ in 0..frames {
                        window.reserve(frame_len).await.unwrap();
                        assert_eq!(
                            tx.push((), frame_len),
                            Ok(Push::Queued),
                            "a sender inside its window must never overrun"
                        );
                    }
                })
            };
            let consumer = tokio::spawn(async move {
                let mut received = 0usize;
                while rx.recv().await.is_some() {
                    received += 1;
                    if let Some(credit) = rx.take_credit() {
                        window.grant(credit);
                    }
                }
                received
            });

            tokio::time::timeout(Duration::from_secs(10), sender)
                .await
                .unwrap_or_else(|_| panic!("stream stalled with {frame_len}-byte frames"))
                .unwrap();
            assert_eq!(consumer.await.unwrap(), frames);
        }
    }

    #[tokio::test]
    async fn oversized_frame_can_be_sent_when_the_window_is_free() {
        let window = SendWindow::new();
        tokio::time::timeout(Duration::from_secs(1), window.reserve(WINDOW * 4))
            .await
            .expect("an oversized frame must not deadlock")
            .unwrap();
        assert_eq!(window.available(), STREAM_WINDOW - MAX_FRAME_COST);
    }

    #[tokio::test]
    async fn closing_the_window_wakes_a_waiting_sender() {
        let window = SendWindow::new();
        exhaust(&window).await;
        let waiter = {
            let window = window.clone();
            tokio::spawn(async move { window.reserve(1).await })
        };
        tokio::time::sleep(Duration::from_millis(30)).await;
        window.close();
        assert_eq!(waiter.await.unwrap(), Err(WindowClosed));
    }

    #[tokio::test]
    async fn receiver_reports_overrun_and_returns_credit_in_batches() {
        let (tx, mut rx) = stream_channel::<Vec<u8>>();
        let chunk = WINDOW / 4;

        for _ in 0..4 {
            assert_eq!(tx.push(vec![0; chunk], chunk), Ok(Push::Queued));
        }
        assert_eq!(tx.push(vec![0; 1], 1), Ok(Push::Overrun));

        // One quarter consumed: below the batch size, nothing to report yet.
        assert_eq!(rx.recv().await.unwrap().len(), chunk);
        assert_eq!(rx.take_credit(), None);

        // Half the window consumed: report it all at once.
        assert_eq!(rx.recv().await.unwrap().len(), chunk);
        assert_eq!(rx.take_credit(), Some((chunk * 2) as u32));
        assert_eq!(rx.take_credit(), None);

        // Room again, so the next frame is inside the window.
        assert_eq!(tx.push(vec![0; chunk], chunk), Ok(Push::Queued));
    }

    /// Empty frames must use up the window like any other frame. Otherwise a peer
    /// could queue them without limit and never be stopped.
    #[tokio::test]
    async fn empty_frames_use_credit_and_cannot_flood_the_queue() {
        let most_frames = (STREAM_WINDOW / MIN_FRAME_COST) as usize;

        // Send side: the window runs out after a bounded number of empty frames.
        let window = SendWindow::new();
        for _ in 0..most_frames {
            window.reserve(0).await.unwrap();
        }
        assert_eq!(window.available(), 0);
        let waiter = {
            let window = window.clone();
            tokio::spawn(async move { window.reserve(0).await })
        };
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!waiter.is_finished(), "an empty frame must wait for credit");
        window.close();
        assert_eq!(waiter.await.unwrap(), Err(WindowClosed));

        // Receive side: a peer that ignores the window is reported as an overrun.
        let (tx, mut rx) = stream_channel::<()>();
        for _ in 0..most_frames {
            assert_eq!(tx.push((), 0), Ok(Push::Queued));
        }
        assert_eq!(tx.push((), 0), Ok(Push::Overrun));

        // And the credit comes back as the consumer reads, like for any frame.
        let mut returned = 0;
        while returned < STREAM_WINDOW / 2 {
            rx.recv().await.unwrap();
            returned += rx.take_credit().unwrap_or(0);
        }
        assert_eq!(returned, STREAM_WINDOW / 2);
    }

    #[tokio::test]
    async fn wait_for_room_resumes_when_the_consumer_drains() {
        let (tx, mut rx) = stream_channel::<usize>();
        assert_eq!(tx.push(1, HALF), Ok(Push::Queued));
        assert_eq!(tx.push(1, HALF), Ok(Push::Queued));
        assert_eq!(tx.push(2, 1), Ok(Push::Overrun));

        let waiter = {
            let tx = tx.clone();
            tokio::spawn(async move { tx.wait_for_room().await })
        };
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!waiter.is_finished(), "must wait while over the window");

        assert_eq!(rx.recv().await, Some(1));
        tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .expect("waiter must resume after the consumer drained")
            .unwrap();
    }

    #[tokio::test]
    async fn dropping_the_receiver_closes_the_stream() {
        let (tx, rx) = stream_channel::<usize>();
        assert_eq!(tx.push(1, HALF), Ok(Push::Queued));
        assert_eq!(tx.push(1, HALF), Ok(Push::Queued));
        assert_eq!(tx.push(2, 1), Ok(Push::Overrun));

        let waiter = {
            let tx = tx.clone();
            tokio::spawn(async move { tx.wait_for_room().await })
        };
        tokio::time::sleep(Duration::from_millis(30)).await;
        drop(rx);

        tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .expect("waiter must resume when the consumer is gone")
            .unwrap();
        assert_eq!(tx.push(3, 1), Err(StreamClosed));
    }
}
