//! What the host's journal says of the requests it serves (issue #994): a line when a tool call
//! starts and one with its duration when it ends, and, for any request still running after
//! [`SLOW`], a line at that moment, so a request that hangs is named while it hangs. Names only,
//! never arguments or results.

use std::sync::{Condvar, Mutex, MutexGuard, OnceLock, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

/// How long a request runs before the journal says that it still does.
pub const SLOW: Duration = Duration::from_secs(5);
/// The most characters of a name a line shows.
const MAX_NAME: usize = 64;

/// A request still running that the journal has not called slow yet.
struct Running {
    id: u64,
    name: String,
    since: Instant,
}

#[derive(Default)]
struct Watched {
    next: u64,
    running: Vec<Running>,
}

/// The requests of this process and the thread that names the slow ones.
#[derive(Default)]
struct Watch {
    watched: Mutex<Watched>,
    changed: Condvar,
}

/// The process's watch, its thread started with it; without a thread no slow line is written.
fn watch() -> &'static Watch {
    static WATCH: OnceLock<Watch> = OnceLock::new();
    static STARTED: OnceLock<bool> = OnceLock::new();
    let watch = WATCH.get_or_init(Watch::default);
    STARTED.get_or_init(|| {
        thread::Builder::new()
            .name("plugins-slow".into())
            .spawn(|| watch.name_the_slow())
            .is_ok()
    });
    watch
}

impl Watch {
    fn lock(&self) -> MutexGuard<'_, Watched> {
        self.watched.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn add(&self, name: &str, since: Instant) -> u64 {
        let mut watched = self.lock();
        let id = watched.next;
        watched.next += 1;
        watched.running.push(Running {
            id,
            name: name.to_owned(),
            since,
        });
        drop(watched);
        self.changed.notify_one();
        id
    }

    fn remove(&self, id: u64) {
        self.lock().running.retain(|r| r.id != id);
    }

    /// Says each request once that runs for [`SLOW`], for ever.
    fn name_the_slow(&self) {
        let mut watched = self.lock();
        loop {
            let now = Instant::now();
            let (slow, rest): (Vec<_>, Vec<_>) = std::mem::take(&mut watched.running)
                .into_iter()
                .partition(|r| now.duration_since(r.since) >= SLOW);
            let next = rest.iter().map(|r| r.since + SLOW).min();
            watched.running = rest;
            if !slow.is_empty() {
                // Written without the lock: a journal that takes no line holds no request back.
                drop(watched);
                for r in slow {
                    eprintln!(
                        "paseka-plugins: {} still runs after {} s",
                        r.name,
                        now.duration_since(r.since).as_secs()
                    );
                }
                watched = self.lock();
                continue;
            }
            watched = match next {
                Some(at) => {
                    let left = at.saturating_duration_since(now);
                    self.changed
                        .wait_timeout(watched, left)
                        .unwrap_or_else(PoisonError::into_inner)
                        .0
                }
                None => self
                    .changed
                    .wait(watched)
                    .unwrap_or_else(PoisonError::into_inner),
            };
        }
    }
}

/// One request being served; dropped, it is no longer watched.
pub struct Request {
    id: u64,
    name: String,
    since: Instant,
    call: bool,
}

/// A call of the tool `name` starts: said now and at its [`Request::end`].
pub fn call(name: &str) -> Request {
    let request = Request::new(&shown(name), true);
    eprintln!("paseka-plugins: {} started", request.name);
    request
}

/// Another request of the kind `name` starts: said only once it is slow.
pub fn other(name: &str) -> Request {
    Request::new(name, false)
}

impl Request {
    fn new(name: &str, call: bool) -> Self {
        let since = Instant::now();
        Self {
            id: watch().add(name, since),
            name: name.to_owned(),
            since,
            call,
        }
    }

    /// The request ended with `outcome`: said of a tool call and of a slow request.
    pub fn end(self, outcome: &str) {
        let took = self.since.elapsed();
        if self.call || took >= SLOW {
            eprintln!(
                "paseka-plugins: {} {outcome} in {:.2} s",
                self.name,
                took.as_secs_f64()
            );
        }
    }
}

impl Drop for Request {
    fn drop(&mut self) {
        watch().remove(self.id);
    }
}

/// `name` as a line shows it: a caller may send any text as a tool's name.
fn shown(name: &str) -> String {
    let kept = |c: &char| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.' | ':');
    name.chars().filter(kept).take(MAX_NAME).collect()
}

#[cfg(test)]
mod tests {
    use super::shown;

    #[test]
    fn a_name_from_a_caller_keeps_to_one_short_line() {
        assert_eq!(shown("nutrition_find"), "nutrition_find");
        assert_eq!(shown("a\npaseka-plugins: b ok"), "apaseka-plugins:bok");
        assert_eq!(shown(&"x".repeat(200)).len(), 64);
    }
}
