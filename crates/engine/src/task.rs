//! A spawned task that does not outlive whoever holds it.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

/// A plain `JoinHandle` detaches when it is dropped, and a task that writes to
/// the target then goes on after the attempt that started it: this one is
/// aborted instead, whether its holder returned early or was dropped itself.
///
/// An abort ends only our side. What the target has already received it may
/// still carry out.
pub struct OwnedTask<T>(tokio::task::JoinHandle<T>);

impl<T: Send + 'static> OwnedTask<T> {
    pub fn spawn(future: impl Future<Output = T> + Send + 'static) -> Self {
        Self(tokio::spawn(future))
    }

    /// The task is gone once it has been awaited after this.
    pub fn abort(&self) {
        self.0.abort();
    }
}

impl<T> Future for OwnedTask<T> {
    type Output = Result<T, tokio::task::JoinError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0).poll(cx)
    }
}

impl<T> Drop for OwnedTask<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}
