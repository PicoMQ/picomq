//! Terminal input and output.
//!

use std::fmt::Display;
use std::io::{BufRead, ErrorKind, Write};

use bytes::Bytes;
use picomq_client::Record;

/// Read stdin as newline-delimited records, collected rather than streamed
/// so a batch can be appended in one request.
pub fn stdin_records(batch: usize) -> std::io::Result<Vec<Vec<Bytes>>> {
    let stdin = std::io::stdin();
    let mut batches = Vec::new();
    let mut current = Vec::with_capacity(batch);

    for line in stdin.lock().lines() {
        current.push(Bytes::from(line?.into_bytes()));
        if current.len() == batch {
            batches.push(std::mem::take(&mut current));
            current = Vec::with_capacity(batch);
        }
    }
    if !current.is_empty() {
        batches.push(current);
    }
    Ok(batches)
}

/// Bodies that are not UTF-8 print
/// as a byte count instead of corrupting the terminal.
pub fn print_record(record: &Record) {
    let Some(body) = &record.body else {
        out(format!("{}\t<null>", record.position));
        return;
    };
    match std::str::from_utf8(body) {
        Ok(text) => out(format!("{}\t{}", record.position, text)),
        Err(_) => out(format!("{}\t<{} bytes>", record.position, body.len())),
    }
}

const BROKEN_PIPE_EXIT: i32 = 141;

pub fn out(line: impl Display) {
    write_line(std::io::stdout().lock(), line);
}

pub fn note(line: impl AsRef<str>) {
    write_line(std::io::stderr().lock(), line.as_ref());
}

/// A closed pipe ends the command quietly, as SIGPIPE ends any Unix tool.
fn write_line(mut to: impl Write, line: impl Display) {
    if let Err(error) = writeln!(to, "{line}")
        && error.kind() == ErrorKind::BrokenPipe
    {
        std::process::exit(BROKEN_PIPE_EXIT);
    }
}
