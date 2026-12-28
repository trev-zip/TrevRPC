//! Who waits for something that comes, or never will.

/// Those who wait for something, until no more of it can come.
pub struct Waiters<T> {
    waiting: Vec<T>,
    closed: bool,
}

impl<T> Default for Waiters<T> {
    fn default() -> Self {
        Self {
            waiting: Vec::new(),
            closed: false,
        }
    }
}

impl<T> Waiters<T> {
    /// Adds `waiter`, or returns it when what it waits for is `there`, or never will be.
    pub fn wait(&mut self, there: bool, waiter: T) -> Option<T> {
        if there || self.closed {
            return Some(waiter);
        }
        self.waiting.push(waiter);
        None
    }

    /// Takes everyone who waits, to wake them.
    #[must_use]
    pub fn take(&mut self) -> Vec<T> {
        std::mem::take(&mut self.waiting)
    }

    /// Takes everyone who waits, as nothing will come any more.
    #[must_use]
    pub fn close(&mut self) -> Vec<T> {
        self.closed = true;
        self.take()
    }

    /// Drops the waiters that `gone` selects, who gave up.
    pub fn forget(&mut self, gone: impl Fn(&T) -> bool) {
        self.waiting.retain(|waiter| !gone(waiter));
    }
}
