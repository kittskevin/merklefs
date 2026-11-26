//! Panic-safe, cancellation-safe single-flight request coalescer.
//!
//! - Uses `parking_lot` (non-poisoning) mutexes and condvars.
//! - Runs the fetch with an RAII `Drop` guard so leader panics or abnormal exits
//!   publish `Err(CasError::Cancelled)`, remove the flight slot, and wake every waiter.
//! - Errors are never cached; failed slots are retired before waiters wake so retries proceed.

use std::collections::HashMap;
use std::hash::Hash;
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};

use crate::error::CasError;

struct FlightState<T> {
    done: bool,
    result: Option<Result<T, String>>,
}

struct Flight<T> {
    state: Mutex<FlightState<T>>,
    cv: Condvar,
}

impl<T> Flight<T> {
    fn new() -> Self {
        Self {
            state: Mutex::new(FlightState {
                done: false,
                result: None,
            }),
            cv: Condvar::new(),
        }
    }
}

pub struct SingleFlight<K, T> {
    flights: Mutex<HashMap<K, Arc<Flight<T>>>>,
}

impl<K, T> Default for SingleFlight<K, T>
where
    K: Eq + Hash + Clone,
    T: Clone,
{
    fn default() -> Self {
        Self {
            flights: Mutex::new(HashMap::new()),
        }
    }
}

struct LeaderGuard<'a, K: Eq + Hash + Clone, T: Clone> {
    table: &'a SingleFlight<K, T>,
    key: K,
    flight: Arc<Flight<T>>,
    completed: bool,
}

impl<K: Eq + Hash + Clone, T: Clone> LeaderGuard<'_, K, T> {
    fn finish(mut self, res: Result<T, CasError>) -> Result<T, CasError> {
        self.completed = true;
        // Remove the slot BEFORE waking waiters so errors are never reused and retries start fresh.
        {
            let mut map = self.table.flights.lock();
            if let Some(cur) = map.get(&self.key) {
                if Arc::ptr_eq(cur, &self.flight) {
                    map.remove(&self.key);
                }
            }
        }
        let shared = match &res {
            Ok(v) => Ok(v.clone()),
            Err(e) => Err(e.to_string()),
        };
        {
            let mut st = self.flight.state.lock();
            st.result = Some(shared);
            st.done = true;
        }
        self.flight.cv.notify_all();
        res
    }
}

impl<K: Eq + Hash + Clone, T: Clone> Drop for LeaderGuard<'_, K, T> {
    fn drop(&mut self) {
        if !self.completed {
            {
                let mut map = self.table.flights.lock();
                if let Some(cur) = map.get(&self.key) {
                    if Arc::ptr_eq(cur, &self.flight) {
                        map.remove(&self.key);
                    }
                }
            }
            {
                let mut st = self.flight.state.lock();
                st.result = Some(Err("leader cancelled or panicked".to_string()));
                st.done = true;
            }
            self.flight.cv.notify_all();
        }
    }
}

impl<K, T> SingleFlight<K, T>
where
    K: Eq + Hash + Clone,
    T: Clone,
{
    /// Execute `work` at most once concurrently for `key`; concurrent callers share the result.
    /// Waiters can specify an optional `timeout` so an interrupted FUSE request doesn't hang
    /// indefinitely while the leader completes cleanly for remaining waiters.
    pub fn run<F>(&self, key: K, timeout: Option<Duration>, work: F) -> Result<T, CasError>
    where
        F: FnOnce() -> Result<T, CasError>,
    {
        let (flight, is_leader) = {
            let mut map = self.flights.lock();
            if let Some(existing) = map.get(&key) {
                (Arc::clone(existing), false)
            } else {
                let f = Arc::new(Flight::new());
                map.insert(key.clone(), Arc::clone(&f));
                (f, true)
            }
        };

        if is_leader {
            let guard = LeaderGuard {
                table: self,
                key,
                flight,
                completed: false,
            };
            let res = work();
            return guard.finish(res);
        }

        let deadline = timeout.map(|d| Instant::now() + d);
        let mut st = flight.state.lock();
        while !st.done {
            if let Some(dl) = deadline {
                if flight.cv.wait_until(&mut st, dl).timed_out() && !st.done {
                    return Err(CasError::Cancelled);
                }
            } else {
                flight.cv.wait(&mut st);
            }
        }
        match st.result.as_ref() {
            Some(Ok(v)) => Ok(v.clone()),
            Some(Err(msg)) => {
                if msg.contains("cancelled or panicked") {
                    Err(CasError::Cancelled)
                } else {
                    Err(CasError::Remote(msg.clone()))
                }
            }
            None => Err(CasError::Cancelled),
        }
    }
}
