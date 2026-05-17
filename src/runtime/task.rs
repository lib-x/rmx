pub const MARKER_PREFIX: &str = "__RMX_TASK_DONE__:";

#[must_use]
pub fn shell_command_with_marker(task_id: u64, command: &str) -> String {
    format!("{command}\rprintf '\\r\\n{MARKER_PREFIX}{task_id}:%s\\r\\n' \"$?\"\r")
}

#[must_use]
pub fn parse_marker(text: &str) -> Option<(u64, Option<i32>)> {
    for line in text.lines().rev() {
        let Some(marker) = line.find(MARKER_PREFIX) else {
            continue;
        };
        let rest = &line[marker + MARKER_PREFIX.len()..];
        let mut parts = rest.splitn(2, ':');
        let id = parts.next()?.trim().parse().ok()?;
        let exit_code = parts.next()?.trim().parse().ok()?;
        return Some((id, Some(exit_code)));
    }
    None
}
