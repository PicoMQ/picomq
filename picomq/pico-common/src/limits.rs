use std::fs;

pub fn open_files() -> Option<u64> {
    let limits = fs::read_to_string("/proc/self/limits").ok()?;

    soft_limit(&limits, "Max open files")
}

fn soft_limit(limits: &str, name: &str) -> Option<u64> {
    let line = limits.lines().find(|line| line.starts_with(name))?;

    line[name.len()..].split_whitespace().next()?.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_soft_limit_is_read_and_unlimited_means_none() {
        let limits = "Limit                     Soft Limit           Hard Limit           Units     \n\
                      Max cpu time              unlimited            unlimited            seconds   \n\
                      Max open files            65535                1048576              files     \n";

        assert_eq!(soft_limit(limits, "Max open files"), Some(65_535));
        assert_eq!(soft_limit(limits, "Max cpu time"), None);
        assert_eq!(soft_limit(limits, "Max processes"), None);
    }
}
