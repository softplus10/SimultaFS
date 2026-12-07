//! Opt-in request attribution. Only static operation names and timings are logged.
use std::{
    cell::Cell,
    marker::PhantomData,
    rc::Rc,
    sync::OnceLock,
    time::{Instant, SystemTime, UNIX_EPOCH},
};
thread_local! { static OPERATION: Cell<&'static str> = const { Cell::new("background") }; }
fn enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| std::env::var_os("SIMULTAFS_TRACE_REQUESTS").is_some_and(|v| v == "1"))
}
fn now_us() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros()
}
/// Synchronous FUSE callback scope; never moved between executor threads.
pub struct Operation {
    previous: &'static str,
    active: bool,
    started: Instant,
    timestamp: u128,
    _thread: PhantomData<Rc<()>>,
}
pub fn operation(name: &'static str) -> Operation {
    let active = enabled();
    let previous = if active {
        OPERATION.with(|op| op.replace(name))
    } else {
        "background"
    };
    Operation {
        previous,
        active,
        started: Instant::now(),
        timestamp: if active { now_us() } else { 0 },
        _thread: PhantomData,
    }
}
impl Drop for Operation {
    fn drop(&mut self) {
        if self.active {
            let name = OPERATION.with(|op| op.replace(self.previous));
            log::info!(target:"simultafs::request_trace", "request_trace kind=fuse operation={} site=callback start_us={} elapsed_us={}",name,self.timestamp,self.started.elapsed().as_micros());
        }
    }
}
pub(crate) struct RootRead {
    operation: &'static str,
    site: &'static str,
    active: bool,
    started: Instant,
    timestamp: u128,
}
pub(crate) fn root_read(site: &'static str) -> RootRead {
    let active = enabled();
    RootRead {
        operation: if active {
            OPERATION.with(Cell::get)
        } else {
            "background"
        },
        site,
        active,
        started: Instant::now(),
        timestamp: if active { now_us() } else { 0 },
    }
}
impl Drop for RootRead {
    fn drop(&mut self) {
        if self.active {
            log::info!(target:"simultafs::request_trace", "request_trace kind=root operation={} site={} start_us={} elapsed_us={}",self.operation,self.site,self.timestamp,self.started.elapsed().as_micros());
        }
    }
}
