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
pub const BASH: &str = "bash";

/// Builds the catalog of workspace operations permitted by the run's tool policy.
///
/// # Errors
/// Returns an error if a tool definition or its budget is invalid.
pub fn catalog(include_mutations: bool) -> Result<Catalog, CatalogError> {
    build_catalog(include_mutations, false)
}

/// Builds the read-only tools for results delivered into a box.
///
/// # Errors
/// Returns an error if a tool definition or its budget is invalid.
pub fn result_catalog() -> Result<Catalog, CatalogError> {
    build_catalog(false, true)
}

fn result_definition<'a>(
    name: &str,
    description: &'a str,
    required: &'a [&'a str],
) -> (&'a str, &'a [&'a str]) {
    match name {
        READ => ("Read a delivered gateway result under @results/.", required),
        GREP => (
            "Search a delivered gateway result or the @results directory.",
            &["pattern", "path"],
        ),
        GLOB => (
            "Find delivered gateway results in the @results directory.",
            &["pattern", "path"],
        ),
        _ => (description, required),
    }
}

fn build_catalog(include_mutations: bool, results_only: bool) -> Result<Catalog, CatalogError> {
    let path = json!({"type": "string", "minLength": 1, "maxLength": PATH_BYTES});
    let cursor = json!({"type": "string", "minLength": 1, "maxLength": CURSOR_BYTES});
    let pattern = json!({"type": "string", "maxLength": PATTERN_BYTES});
    let budget = ResultBudget::new(PAGE_BYTES, 256)?;
    let definition =
        |name: &str, description: &str, required: &[&str], properties: Value, mutates| {
            let (description, required) = if results_only {
                result_definition(name, description, required)
            } else {
                (description, required)
            };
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
    let mut definitions = vec![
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
    ];
    if include_mutations {
        let text = json!({"type": "string", "maxLength": MUTATION_TEXT_BYTES});
        let revision = json!({"type": "string", "minLength": 1, "maxLength": REVISION_BYTES});
        definitions.extend([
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
                "Run a foreground Bash command in the box with no stdin or persistent shell state. The working directory is relative to the workspace. The command is limited to 16 KiB. Timeout defaults to 30 seconds and is capped at 120 seconds. Long output shows its start and end; the omitted middle is saved under @results (`saved_path`, up to 1 MiB per stream) and can be read with Read or Grep.",
                &["command"],
                json!({
                    "command": {"type": "string", "maxLength": BASH_COMMAND_BYTES},
                    "cwd": path,
                    "timeout_ms": {"type": "integer", "minimum": 1}
                }),
                true,
            )?,
        ]);
    }
    Catalog::new(definitions)
}
