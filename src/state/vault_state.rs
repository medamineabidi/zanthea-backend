use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

const LOCKING_BIT: usize = 1usize << (usize::BITS - 1);
const ACTIVE_MASK: usize = !LOCKING_BIT;

#[derive(Debug, Clone, PartialEq)]
pub enum VaultStatus {
    Locked,
    Unlocked,
}

#[derive(Clone)]
pub struct VaultState {
    state: Arc<AtomicUsize>,
    unlocked: Arc<AtomicBool>,
}

pub struct VaultActiveGuard {
    state: Arc<AtomicUsize>,
    consumed: bool,
}

impl Drop for VaultActiveGuard {
    fn drop(&mut self) {
        if self.consumed {
            return;
        }
        loop {
            let cur = self.state.load(Ordering::SeqCst);
            let active = cur & ACTIVE_MASK;
            if active == 0 {
                break;
            }
            let new = (cur & LOCKING_BIT) | (active - 1);
            if self
                .state
                .compare_exchange(cur, new, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                break;
            }
        }
    }
}

impl VaultState {
    pub fn new() -> Self {
        Self {
            state: Arc::new(AtomicUsize::new(0)),
            unlocked: Arc::new(AtomicBool::new(false)),
        }
    }

    pub async fn status(&self) -> VaultStatus {
        if self.unlocked.load(Ordering::SeqCst) {
            VaultStatus::Unlocked
        } else {
            VaultStatus::Locked
        }
    }

    pub fn is_unlocked(&self) -> bool {
        self.unlocked.load(Ordering::SeqCst)
    }

    pub fn is_locking(&self) -> bool {
        self.state.load(Ordering::SeqCst) & LOCKING_BIT != 0
    }

    pub fn try_active_guard(&self) -> Option<VaultActiveGuard> {
        loop {
            let cur = self.state.load(Ordering::SeqCst);
            if cur & LOCKING_BIT != 0 {
                return None;
            }
            let new = cur + 1;
            if self
                .state
                .compare_exchange(cur, new, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return Some(VaultActiveGuard {
                    state: self.state.clone(),
                    consumed: false,
                });
            }
        }
    }

    pub async fn unlock(&self) {
        self.unlocked.store(true, Ordering::SeqCst);
        let cur = self.state.load(Ordering::SeqCst);
        self.state.store(cur & !LOCKING_BIT, Ordering::SeqCst);
    }

    pub async fn lock(&self) {
        loop {
            let cur = self.state.load(Ordering::SeqCst);
            if cur & LOCKING_BIT != 0 {
                break;
            }
            if self
                .state
                .compare_exchange(cur, cur | LOCKING_BIT, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                break;
            }
        }
        while self.state.load(Ordering::SeqCst) & ACTIVE_MASK != 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        self.unlocked.store(false, Ordering::SeqCst);
        let cur = self.state.load(Ordering::SeqCst);
        self.state.store(cur & !LOCKING_BIT, Ordering::SeqCst);
    }

    pub async fn lock_after_release(&self, mut guard: VaultActiveGuard) {
        loop {
            let cur = self.state.load(Ordering::SeqCst);
            if cur & LOCKING_BIT != 0 {
                break;
            }
            if self
                .state
                .compare_exchange(cur, cur | LOCKING_BIT, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                break;
            }
        }
        guard.consumed = true;
        loop {
            let cur = self.state.load(Ordering::SeqCst);
            let active = cur & ACTIVE_MASK;
            if active == 0 {
                break;
            }
            let new = (cur & LOCKING_BIT) | (active - 1);
            if self
                .state
                .compare_exchange(cur, new, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                break;
            }
        }
        drop(guard);
        while self.state.load(Ordering::SeqCst) & ACTIVE_MASK != 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        self.unlocked.store(false, Ordering::SeqCst);
        let cur = self.state.load(Ordering::SeqCst);
        self.state.store(cur & !LOCKING_BIT, Ordering::SeqCst);
    }
}
