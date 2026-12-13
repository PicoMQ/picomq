pub mod cpu;
pub mod limits;
pub mod memory;
pub mod name;

pub fn now_ms() -> i64 {
    let millis = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system clock before unix epoch")
        .as_millis();

    i64::try_from(millis).expect("system clock past the i64 millisecond range")
}
