mod cmd;
mod handlers;
mod shutdown;
mod writeback_control;

use simultafs::storage::s3::ConnectionError;

fn main() -> Result<(), ConnectionError> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();
    cmd::run()
}
