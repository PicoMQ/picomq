use std::fs;
use std::path::Path;
use std::process::Command;
use std::sync::OnceLock;

const UNLIMITED: u64 = 1 << 60;
const CGROUP_ROOT: &str = "/sys/fs/cgroup";

static ALLOCATED: OnceLock<fn() -> Option<u64>> = OnceLock::new();

// A limit may sit on any level above the process's own, which is where some
// platforms put it. So every level is read and the smallest limit counts.
pub fn container_limit() -> Option<u64> {
    let unified = fs::read_to_string("/proc/self/cgroup")
        .ok()
        .and_then(|cgroups| unified_limit(Path::new(CGROUP_ROOT), &cgroups));
    let legacy = || {
        fs::read_to_string("/sys/fs/cgroup/memory/memory.stat")
            .ok()
            .and_then(|text| legacy_limit(&text))
    };

    unified.or_else(legacy)
}

pub fn physical() -> Option<u64> {
    let linux = fs::read_to_string("/proc/meminfo")
        .ok()
        .and_then(|text| kib(&text, "MemTotal:"));
    let macos = || {
        let output = Command::new("sysctl").args(["-n", "hw.memsize"]).output();
        let text = String::from_utf8(output.ok()?.stdout).ok()?;
        text.trim().parse().ok()
    };

    linux.or_else(macos)
}

pub fn resident() -> Option<u64> {
    let status = fs::read_to_string("/proc/self/status").ok()?;

    kib(&status, "VmRSS:")
}

pub fn allocated() -> Option<u64> {
    ALLOCATED.get().and_then(|read| read())
}

pub fn set_allocated(read: fn() -> Option<u64>) {
    let _ = ALLOCATED.set(read);
}

fn unified_limit(root: &Path, cgroups: &str) -> Option<u64> {
    let own = cgroups.lines().find_map(|line| line.strip_prefix("0::"))?;
    let own = root.join(own.trim().trim_start_matches('/'));

    own.ancestors()
        .take_while(|level| level.starts_with(root))
        .filter_map(|level| fs::read_to_string(level.join("memory.max")).ok())
        .filter_map(|text| limited(text.trim().parse().ok()?))
        .min()
}

fn legacy_limit(text: &str) -> Option<u64> {
    let line = text
        .lines()
        .find(|line| line.starts_with("hierarchical_memory_limit "))?;

    limited(line.split_whitespace().nth(1)?.parse().ok()?)
}

fn kib(text: &str, field: &str) -> Option<u64> {
    let line = text.lines().find(|line| line.starts_with(field))?;
    let kib: u64 = line.split_whitespace().nth(1)?.parse().ok()?;

    Some(kib * 1024)
}

fn limited(bytes: u64) -> Option<u64> {
    (bytes < UNLIMITED).then_some(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn levels(name: &str, limits: &[(&str, &str)]) -> std::path::PathBuf {
        let root = std::env::temp_dir().join(format!("pico-cgroup-{}-{name}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        for (level, limit) in limits {
            let level = root.join(level);
            fs::create_dir_all(&level).unwrap();
            fs::write(level.join("memory.max"), limit).unwrap();
        }
        root
    }

    #[test]
    fn a_unified_limit_is_read_and_max_means_none() {
        let limited = levels("own", &[("", "2147483648\n")]);
        assert_eq!(unified_limit(&limited, "0::/\n"), Some(2 << 30));

        let unlimited = levels("max", &[("", "max\n")]);
        assert_eq!(unified_limit(&unlimited, "0::/\n"), None);
    }

    #[test]
    fn a_unified_limit_on_a_level_above_counts() {
        let root = levels(
            "above",
            &[
                ("task", "4294967296\n"),
                ("task/container", "max\n"),
                ("other", "1024\n"),
            ],
        );
        assert_eq!(unified_limit(&root, "0::/task/container\n"), Some(4 << 30));
    }

    #[test]
    fn the_smallest_unified_limit_of_all_levels_counts() {
        let root = levels(
            "smallest",
            &[("task", "4294967296\n"), ("task/container", "1073741824\n")],
        );
        assert_eq!(unified_limit(&root, "0::/task/container\n"), Some(1 << 30));
    }

    #[test]
    fn a_host_without_the_unified_hierarchy_has_no_unified_limit() {
        let root = levels("legacy", &[]);
        assert_eq!(unified_limit(&root, "5:memory:/docker/abc\n"), None);
    }

    #[test]
    fn a_legacy_limit_comes_from_the_levels_above_too() {
        let stat = "cache 1024\nhierarchical_memory_limit 2147483648\nhierarchical_memsw_limit 9223372036854771712\n";
        assert_eq!(legacy_limit(stat), Some(2 << 30));

        let unlimited = "hierarchical_memory_limit 9223372036854771712\n";
        assert_eq!(legacy_limit(unlimited), None);
    }

    #[test]
    fn a_field_in_kib_is_read_in_bytes() {
        let meminfo = "MemTotal:        3914036 kB\nMemFree:          100 kB\n";
        assert_eq!(kib(meminfo, "MemTotal:"), Some(3_914_036 * 1024));

        let status = "Name:\tpico\nVmRSS:\t  714240 kB\n";
        assert_eq!(kib(status, "VmRSS:"), Some(714_240 * 1024));
        assert_eq!(kib(status, "VmHWM:"), None);
    }
}
