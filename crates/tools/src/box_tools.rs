use patina_execution::box_tools::{
    BASH_COMMAND_BYTES, CURSOR_BYTES, MUTATION_TEXT_BYTES, PAGE_BYTES, PATH_BYTES, PATTERN_BYTES,
    READ_LINES, REVISION_BYTES,
};
use serde_json::{Value, json};

use crate::{Catalog, CatalogError, Definition, ResultBudget};

pub const READ: &str = "read";
pub const GREP: &str = "grep";
pub const GLOB: &str = "glob";
pub const WRITE: &str = "write";
pub const EDIT: &str = "edit";
pub const JOB_STATUS: &str = "job_status";
pub const JOB_WAIT: &str = "job_wait";
pub const JOB_STOP: &str = "job_stop";
pub const BASH: &str = "bash";

/// Builds the catalog of workspace operations permitted by the run's tool policy.
///
/// # Errors
/// Returns an error if a tool definition or its budget is invalid.
#[expect(
    clippy::too_many_lines,
    reason = "The stable sandbox definitions share one schema builder and budget"
)]
pub fn catalog() -> Result<Catalog, CatalogError> {
    let path = json!({"type": "string", "minLength": 1, "maxLength": PATH_BYTES});
    let cursor = json!({"type": "string", "minLength": 1, "maxLength": CURSOR_BYTES});
    let pattern = json!({"type": "string", "maxLength": PATTERN_BYTES});
    let budget = ResultBudget::new(PAGE_BYTES, 256)?;
    let definition =
        |name: &str, description: &str, required: &[&str], properties: Value, mutates| {
            let schema = json!({
                "type": "object",
                "properties": properties,
                "required": required,
                "additionalProperties": false
            });
            let Value::Object(schema) = schema else {
                return Err(CatalogError::Schema);
            };
            Definition::new(
                name.to_owned(),
                description.to_owned(),
                schema,
                mutates,
                budget,
            )
        };
    let text = json!({"type": "string", "maxLength": MUTATION_TEXT_BYTES});
    let revision = json!({"type": "string", "minLength": 1, "maxLength": REVISION_BYTES});
    let id = json!({"type":"string","pattern":"^job_[1-9][0-9]*$"});
    Catalog::new([
        definition(
            READ,
            "Read a page of UTF-8 lines from a relative workspace path. Pass the returned cursor to continue.",
            &["path"],
            json!({
                "path": path, "cursor": cursor,
                "start_line": {"type": "integer", "minimum": 1},
                "max_lines": {"type": "integer", "minimum": 1, "maximum": READ_LINES}
            }),
            false,
        )?,
        definition(
            GREP,
            "Search text in the workspace with a regular expression or literal. Returns relative paths, line numbers, and byte columns.",
            &["pattern"],
            json!({
                "pattern": pattern, "path": path, "cursor": cursor,
                "include": {"type": "string", "minLength": 1, "maxLength": PATTERN_BYTES},
                "literal": {"type": "boolean"}
            }),
            false,
        )?,
        definition(
            GLOB,
            "List sorted workspace-relative file paths matching a glob. Use ** to match across directories.",
            &["pattern"],
            json!({"pattern": {"type": "string", "minLength": 1, "maxLength": PATTERN_BYTES}, "path": path, "cursor": cursor}),
            false,
        )?,
        definition(
            WRITE,
            "Create a UTF-8 file at a relative path in an existing directory. To replace a file, pass its current revision from Read. Text is limited to 32 KiB.",
            &["path", "text"],
            json!({"path": path, "text": text, "expected_revision": revision}),
            true,
        )?,
        definition(
            EDIT,
            "Replace exact text in a UTF-8 file using its current revision from Read. Leave replace_all unset for a unique match. Search and replacement text together are limited to 32 KiB.",
            &["path", "old_string", "new_string", "expected_revision"],
            json!({
                "path": path, "old_string": {"type": "string", "minLength": 1, "maxLength": MUTATION_TEXT_BYTES},
                "new_string": text, "expected_revision": revision, "replace_all": {"type": "boolean"}
            }),
            true,
        )?,
        definition(
            BASH,
            "Run Bash in the box without stdin or persistent shell state. cwd is relative to the workspace. The command limit is 16 KiB. Foreground timeout defaults to 30 seconds and is capped at 120 seconds. run_in_background returns a job id immediately. Background timeout_ms defaults to the time left and is bounded by the run deadline and box lease. Up to 4 jobs run at once, 32 per lease. Jobs end with the run and stop when it waits for an answer, approval, another agent, external task or provider capacity, or moves to another worker or box. Saved output is under @results (up to 1 MiB per stream).",
            &["command"],
            json!({
                "command": {"type": "string", "maxLength": BASH_COMMAND_BYTES},
                "cwd": path,
                "run_in_background": {"type":"boolean"},
                "timeout_ms": {"type": "integer", "minimum": 1}
            }),
            true,
        )?,
        definition(
            JOB_STATUS,
            "List this run’s jobs with state, elapsed_ms and remaining_ms. With id, return one job and its next unread output. skipped_bytes counts omitted bytes. unread_bytes counts bytes still pending.",
            &[],
            json!({"id":id}),
            false,
        )?,
        definition(
            JOB_WAIT,
            "Wait for a job to end or for wait_ms to elapse (up to 120000 ms). Returns its state and next unread output.",
            &["id", "wait_ms"],
            json!({"id":id,"wait_ms":{"type":"integer","minimum":0,"maximum":120_000}}),
            false,
        )?,
        definition(
            JOB_STOP,
            "Stop a job and return its final state and next unread output. saved_path identifies saved output and not_saved_bytes counts bytes outside it.",
            &["id"],
            json!({"id":id}),
            true,
        )?,
    ])
}
