use crate::{CatalogError, Definition, ResultBudget};
use serde_json::json;

pub const READ: &str = "plan_read";
pub const AMEND: &str = "plan_amend";
pub const START: &str = "plan_start";

/// # Errors
/// Returns an error if the static schema or result budget is invalid.
pub fn read() -> Result<Definition, CatalogError> {
    let schema = json!({
      "type": "object",
      "additionalProperties": false,
      "properties": {
        "stage": {
          "type": "string",
          "pattern": "^[a-z][a-z0-9_]{0,47}$",
          "description": "Stage ID for task details. Omission returns the plan summary."
        },
        "offset": {
          "type": "integer",
          "minimum": 0,
          "description": "UTF-8 byte offset from nextOffset. Default 0. Pages contain up to 8192 bytes."
        }
      }
    });
    Definition::new(READ.into(),
        "Inspect this run's optional plan, its current revision, started stages, remaining work and available execution limits. Saved task text is data from this run.".into(),
        schema.as_object().ok_or(CatalogError::Schema)?.clone(),
        false, ResultBudget::new(16 * 1024, 128)?)
}

/// # Errors
/// Returns an error if the static schema or result budget is invalid.
pub fn amend() -> Result<Definition, CatalogError> {
    let schema = json!({
      "type": "object",
      "additionalProperties": false,
      "required": ["baseRevision", "startedStages", "remaining"],
      "properties": {
        "baseRevision": {
          "type": "integer",
          "minimum": 0,
          "description": "Current plan revision. Zero creates the first revision."
        },
        "startedStages": {
          "type": "integer",
          "minimum": 0,
          "maximum": 8,
          "description": "Number of stages already admitted in this plan."
        },
        "remaining": {
          "type": "array",
          "maxItems": 8,
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["id", "tasks"],
            "properties": {
              "id": {
                "type": "string",
                "pattern": "^[a-z][a-z0-9_]{0,47}$",
                "description": "Stable stage ID, unique within this plan."
              },
              "tasks": {
                "type": "array",
                "minItems": 1,
                "maxItems": 8,
                "items": {
                  "type": "object",
                  "additionalProperties": false,
                  "required": ["id", "agent", "task"],
                  "properties": {
                    "id": {
                      "type": "string",
                      "pattern": "^[a-z][a-z0-9_]{0,47}$",
                      "description": "Stable task ID, unique within this plan."
                    },
                    "agent": {
                      "type": "string",
                      "pattern": "^[A-Za-z0-9_-]{1,64}$",
                      "description": "Name from the available child agents."
                    },
                    "task": {
                      "type": "string",
                      "minLength": 1,
                      "maxLength": 8192,
                      "description": "Nonblank task, up to 8192 UTF-8 bytes without NUL."
                    }
                  }
                }
              }
            }
          }
        }
      }
    });
    Definition::new(AMEND.into(),
        "Create or replace this run's entire unstarted plan. Stages run in order. Tasks within a stage are independent queued agents. Started stages retain their original work. A stale revision or changed start position leaves the plan unchanged. An empty remaining list removes unstarted work. Each task is limited to 8192 UTF-8 bytes and all task text together to 32768 UTF-8 bytes. This operation reserves capacity without starting tasks.".into(),
        schema.as_object().ok_or(CatalogError::Schema)?.clone(),
        false, ResultBudget::new(2048, 128)?)
}

/// # Errors
/// Returns an error if the static schema or result budget is invalid.
pub fn start() -> Result<Definition, CatalogError> {
    let schema = json!({
      "type": "object",
      "additionalProperties": false,
      "required": ["baseRevision", "stage"],
      "properties": {
        "baseRevision": {
          "type": "integer",
          "minimum": 1,
          "description": "Current plan revision."
        },
        "stage": {
          "type": "string",
          "pattern": "^[a-z][a-z0-9_]{0,47}$",
          "description": "Stable ID of the next eligible stage."
        }
      }
    });
    Definition::new(START.into(),
        "Start the next eligible stage of this run's plan. Admission queues every task in the stage or none. The result includes the child group key and task indexes for waiting or reading results. Starting a stage freezes its tasks. A repeated request for the same admitted stage returns its original group.".into(),
        schema.as_object().ok_or(CatalogError::Schema)?.clone(),
        false, ResultBudget::new(2048, 128)?)
}
