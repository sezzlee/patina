use oi_kit_provider_types::{
    conversation::message::{Message, MessageContentBlock},
    utils::sanitize_unicode_tags,
};
use patina_contracts::{ApplicationId, RunId, admin::HarnessSettings};
use patina_execution::{OperationOutcome, RESULTS_PARENT, skill};
use patina_object_store::ObjectStore;
use patina_store::skills::{
    PinnedSkillFile, RunSkill, run_skill_file, run_skill_files, skill_object_key,
};
use patina_tools::{
    Catalog, CatalogError, Definition, DispatchContext, DispatchOutcome, ResultBudget, ToolOutput,
    mcp,
};
use rmcp::model::{MetaObject, Role, TextContent};
use serde_json::{Map, Value, json};
use sqlx::PgPool;
use std::time::Duration;

use tokio::time::{Instant, timeout_at};
use tokio_util::sync::CancellationToken;
use tracing::warn;

use crate::gateway::fit_result;

pub(crate) const TOOL_NAME: &str = "skill";
use patina_execution::skill::{MANIFEST as SKILL_MD, MAX_PATH_BYTES as PATH_MAX};
const CATALOG_BYTES: usize = mcp::MODEL_BYTES - 1024;
const CATALOG_OPEN: &str = "<skill_catalog>";
const CATALOG_CLOSE: &str = "</skill_catalog>";
const CATALOG_MARKER: &str = "patina/skill_catalog";
pub(crate) const NO_SKILLS: &str = "No skills are available in this run.";
const MAX_INSTALL_DURATION: Duration = Duration::from_secs(120);
const UNAVAILABLE: &str = "The skill file is unavailable.";

pub(crate) fn announce(user: &mut Message, history: &[Vec<Message>], listing: Option<&str>) {
    if let Some(MessageContentBlock::Text(prompt)) = user.content.first_mut()
        && prompt.text.contains("skill_catalog")
    {
        prompt.text = escape_catalog_tags(&prompt.text);
    }
    let previous = history.iter().flatten().rev().find_map(|message| {
        let MessageContentBlock::Text(block) = message.content.first()? else {
            return None;
        };
        (message.role == Role::User
            && block.meta.as_ref()?.get(CATALOG_MARKER)?.as_bool()?
            && block.text.starts_with(CATALOG_OPEN)
            && block.text.ends_with(CATALOG_CLOSE))
        .then_some(block.text.as_str())
    });
    if listing.is_none() && previous.is_none() {
        return;
    }
    let body = listing.unwrap_or(NO_SKILLS);
    let text = format!("{CATALOG_OPEN}\n{body}\n{CATALOG_CLOSE}");
    if previous != Some(&text) {
        let mut meta = MetaObject::new();
        meta.insert(CATALOG_MARKER.into(), Value::Bool(true));
        let block = TextContent::new(text).with_meta(meta);
        user.content.insert(0, MessageContentBlock::Text(block));
    }
}

fn escape_catalog_tags(text: &str) -> String {
    text.replace("<skill_catalog", "&lt;skill_catalog")
        .replace("</skill_catalog", "&lt;/skill_catalog")
}

/// The skill versions a run pinned at acceptance, offered to the model through one tool.
pub(crate) struct SkillTools<'a> {
    pool: &'a PgPool,
    objects: Option<&'a dyn ObjectStore>,
    application: ApplicationId,
    run: RunId,
    skills: Vec<RunSkill>,
    installation: Installation,
    harness: Option<&'a HarnessSettings>,
}

enum Installation {
    Partial(Vec<String>),
    NoBox,
    Available,
    Unavailable,
}

impl<'a> SkillTools<'a> {
    pub(crate) fn new(
        pool: &'a PgPool,
        objects: Option<&'a dyn ObjectStore>,
        application: ApplicationId,
        run: RunId,
        skills: Vec<RunSkill>,
        harness: Option<&'a HarnessSettings>,
    ) -> Option<Self> {
        (!skills.is_empty()).then_some(Self {
            pool,
            objects,
            application,
            run,
            skills,
            harness,
            installation: Installation::NoBox,
        })
    }

    pub(crate) async fn install(
        &mut self,
        tools: &patina_worker::box_tools::BoxTools<'_>,
        deadline: Option<Instant>,
        cancel: &CancellationToken,
    ) {
        let now = Instant::now();
        // Leave time for the model call if the install stalls.
        let install_by = now
            + deadline.map_or(MAX_INSTALL_DURATION, |at| {
                (at.saturating_duration_since(now) / 2).min(MAX_INSTALL_DURATION)
            });
        self.installation = self
            .install_files(tools, install_by, cancel)
            .await
            .unwrap_or(Installation::Unavailable);
        if matches!(
            self.installation,
            Installation::Unavailable | Installation::Partial(_)
        ) {
            warn!("some pinned skill files are unavailable");
        }
    }

    async fn install_files(
        &self,
        tools: &patina_worker::box_tools::BoxTools<'_>,
        deadline: Instant,
        cancel: &CancellationToken,
    ) -> Option<Installation> {
        let objects = self.objects?;
        let files = tokio::select! {
            () = cancel.cancelled() => return None,
            files = timeout_at(deadline, run_skill_files(self.pool, self.application, self.run)) => files.ok()?.ok()?,
        };
        let mut remaining = skill::MAX_PACKAGE_BYTES;
        let mut failed = Vec::new();
        // Older sandbox templates can reject a namespaced descriptor.
        let mut ordered: Vec<_> = self.skills.iter().collect();
        ordered.sort_by_key(|s| s.name.contains(':'));
        for pinned in ordered {
            let package = files.iter().filter(|f| f.skill_id == pinned.skill_id);
            if !package.clone().any(|file| file.path == SKILL_MD) {
                failed.push(pinned.name.clone());
                continue;
            }
            for file in package {
                if Self::deliver_file(file, objects, tools, &mut remaining, deadline, cancel)
                    .await
                    .is_none()
                {
                    failed.push(pinned.name.clone());
                    break;
                }
            }
        }
        Some(if failed.is_empty() {
            Installation::Available
        } else if failed.len() == self.skills.len() {
            Installation::Unavailable
        } else {
            Installation::Partial(failed)
        })
    }

    async fn deliver_file(
        file: &PinnedSkillFile,
        objects: &dyn ObjectStore,
        tools: &patina_worker::box_tools::BoxTools<'_>,
        remaining: &mut usize,
        deadline: Instant,
        cancel: &CancellationToken,
    ) -> Option<()> {
        let descriptor = skill::SkillFile {
            name: file.name.clone(),
            path: file.path.clone(),
            size_bytes: usize::try_from(file.size_bytes).ok()?,
            sha256: file.sha256.as_slice().try_into().ok()?,
        };
        if !descriptor.is_valid() || descriptor.size_bytes > *remaining {
            return None;
        }
        let key = skill_object_key(file.skill_id, &descriptor.sha256);
        let bytes = tokio::select! {
            () = cancel.cancelled() => return None,
            bytes = timeout_at(deadline, objects.get(&key)) => bytes.ok()?.ok()??,
        };
        if bytes.len() != descriptor.size_bytes {
            return None;
        }
        let outcome = tools
            .install_skill_file(descriptor, bytes.to_vec(), deadline, cancel)
            .await
            .ok()?;
        if outcome != OperationOutcome::ResultDelivered {
            return None;
        }
        *remaining -= bytes.len();
        Some(())
    }

    pub(crate) fn catalog(neutral: bool) -> Result<Catalog, CatalogError> {
        let mut schema = Map::new();
        schema.insert("type".into(), json!("object"));
        schema.insert(
            "properties".into(),
            json!({
                "name": { "type": "string", "minLength": 1 },
                "path": {
                    "type": "string",
                    "minLength": 1,
                    "maxLength": PATH_MAX,
                    "description": "A file inside the skill, relative to its root. Defaults to SKILL.md."
                }
            }),
        );
        schema.insert("additionalProperties".into(), json!(false));
        Catalog::new([Definition::new(
            TOOL_NAME.to_owned(),
            if neutral {
                "Lists available skills and installation details with {}. A name returns the skill instructions. A name and path return a supporting file."
            } else {
                "Call with {} to list available skills and installation details. Before starting a matching task, call with name to load its instructions. Supply name and path to read supporting files."
            }.into(),
            schema,
            false,
            ResultBudget::new(mcp::MODEL_BYTES, 256)?,
        )?])
    }

    pub(crate) fn pinned_listing(&self) -> String {
        let pins = self
            .skills
            .iter()
            .map(|skill| format!("{} (v{})", skill.name, skill.version))
            .collect::<Vec<_>>()
            .join(", ");
        let listing = escape_catalog_tags(&sanitize_unicode_tags(&self.listing()));
        format!("Pinned versions for the skill tool: {pins}\n{listing}")
    }

    fn listing(&self) -> String {
        let mut description = catalog_description(&self.skills, self.harness);
        match self.installation {
            Installation::NoBox => {}
            Installation::Partial(ref names) => {
                use std::fmt::Write as _;
                let _ = write!(description, "\n\nSkill scripts are unavailable for {}. Skill text is available. Other skill files are installed read-only at {RESULTS_PARENT}/{}/<name>/ with workspace alias {}/<name>/.", names.join(", "), skill::DIRECTORY, skill::ALIAS);
            }
            Installation::Available if self.harness.is_some() => {
                use std::fmt::Write as _;
                let _ = write!(description,"\n\nRead-only skill files are installed at {RESULTS_PARENT}/{}/<name>/ with workspace alias {}/<name>/.",skill::DIRECTORY,skill::ALIAS);
            }
            Installation::Unavailable if self.harness.is_some() => description.push_str("\n\nSkill text is available. Skill scripts are unavailable."),
            Installation::Available => {
                use std::fmt::Write as _;
                let _ = write!(
                    description,
                    "\n\nFiles are also installed read-only at {RESULTS_PARENT}/{}/<name>/. \
                     When Bash is available, pass the absolute path to the script's interpreter. \
                     Use {}/<name>/ with Read, Glob, and Grep.",
                    skill::DIRECTORY,
                    skill::ALIAS,
                );
            }
            Installation::Unavailable => description.push_str("\n\nSkill scripts are unavailable in this run. Use this tool to read skill text files."),
        }
        description
    }

    pub(crate) fn offers(&self, name: &str) -> bool {
        name == TOOL_NAME && !self.skills.is_empty()
    }

    pub(crate) fn permits(&self, name: &str, input: &Value) -> bool {
        self.offers(name)
            && (input.as_object().is_some_and(Map::is_empty) || self.requested(input).is_some())
    }

    pub(crate) async fn dispatch(
        &self,
        name: &str,
        input: &Value,
        context: &DispatchContext<'_>,
        delivery: Option<&patina_worker::box_tools::BoxTools<'_>>,
    ) -> DispatchOutcome {
        if !self.offers(name) {
            return DispatchOutcome::Rejected;
        }
        if input.as_object().is_some_and(Map::is_empty) {
            return DispatchOutcome::Succeeded(ToolOutput::text(self.listing(), None));
        }
        let Some((skill, path)) = self.requested(input) else {
            return DispatchOutcome::Rejected;
        };
        let file =
            match run_skill_file(self.pool, self.application, self.run, &skill.name, path).await {
                Ok(Some(file)) => file,
                Ok(None) => {
                    return DispatchOutcome::Failed(ToolOutput::text(
                        format!("The skill {} has no file {path}.", skill.name),
                        None,
                    ));
                }
                Err(_) => {
                    warn!("skill file lookup failed");
                    return unavailable();
                }
            };
        let Some(objects) = self.objects else {
            return unavailable();
        };
        let Ok(Some(bytes)) = objects.get(&file.object_key).await else {
            warn!("skill file object is unavailable");
            return unavailable();
        };
        let Ok(text) = String::from_utf8(bytes.to_vec()) else {
            return DispatchOutcome::Failed(ToolOutput::text(
                format!("{path} in the skill {} is not a text file.", skill.name),
                None,
            ));
        };
        if text.contains('\0') {
            return DispatchOutcome::Failed(ToolOutput::text(
                format!("{path} in the skill {} contains a NUL byte.", skill.name),
                None,
            ));
        }
        let model = if path == SKILL_MD {
            format!(
                "Skill {} (version {}). Read files it refers to with {TOOL_NAME}(name, path).\n\n{text}",
                skill.name, skill.version
            )
        } else {
            text
        };
        fit_result(model, context, delivery).await
    }

    fn requested<'i>(&self, input: &'i Value) -> Option<(&RunSkill, &'i str)> {
        let name = input.get("name").and_then(Value::as_str)?;
        let skill = self.skills.iter().find(|skill| skill.name == name)?;
        let path = match input.get("path") {
            None => SKILL_MD,
            Some(path) => path.as_str()?.trim_start_matches("./"),
        };
        Some((skill, path))
    }
}

fn unavailable() -> DispatchOutcome {
    DispatchOutcome::Failed(ToolOutput::text(UNAVAILABLE.to_owned(), None))
}

fn catalog_description(skills: &[RunSkill], harness: Option<&HarnessSettings>) -> String {
    let full: usize = skills
        .iter()
        .map(|skill| skill.name.len() + skill.description.len())
        .sum();
    let per_skill = (CATALOG_BYTES / skills.len().max(1)).max(64);
    let mut text = String::from(if harness.is_some() {
        "Available skills"
    } else {
        "Load a skill: instructions for a particular kind of task. When the task matches a \
         skill's description, call this tool with its name before starting and follow the \
         instructions it returns. Pass path to read a file those instructions refer to.\n\n\
         Available skills:"
    });
    for skill in skills {
        let description = if full > CATALOG_BYTES {
            shorten(
                &skill.description,
                per_skill.saturating_sub(skill.name.len()),
            )
        } else {
            skill.description.as_str()
        };
        text.push_str("\n- ");
        if harness
            .and_then(|h| h.mandatory_skills.as_ref())
            .is_some_and(|names| names.contains(&skill.name))
        {
            text.push_str("Required for matching tasks by the application — ");
        }
        text.push_str(&skill.name);
        text.push_str(": ");
        text.push_str(description);
    }
    text
}

fn shorten(text: &str, max: usize) -> &str {
    if text.len() <= max {
        return text;
    }
    let mut end = max;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

#[cfg(test)]
mod tests {
    #[test]
    fn worker_builtins_are_published() {
        use patina_contracts::v1::{ToolDeclaration, builtin_tool};
        assert_eq!(
            builtin_tool(super::TOOL_NAME).map(|tool| tool.declared),
            Some(ToolDeclaration::Always)
        );
        assert!(builtin_tool(crate::gateway::platform::MODEL_TOOL_NAME).is_some());
        let resources = crate::agent::resources::definition().unwrap();
        assert!(builtin_tool(resources.name()).is_some());
    }

    use super::*;
    use uuid::Uuid;

    fn skill(name: &str, description: &str) -> RunSkill {
        RunSkill {
            skill_id: Uuid::now_v7(),
            version: 1,
            name: name.to_owned(),
            description: description.to_owned(),
        }
    }

    #[test]
    fn catalog_lists_every_skill_and_stays_within_budget() {
        let small = catalog_description(&[skill("a", "first"), skill("b", "second")], None);
        assert!(small.ends_with("\n- a: first\n- b: second"));

        let many: Vec<RunSkill> = (0..64)
            .map(|index| skill(&format!("skill-{index}"), &"ç".repeat(512)))
            .collect();
        let shortened = catalog_description(&many, None);
        assert!(shortened.len() < CATALOG_BYTES + 1024);
        assert!(
            many.iter()
                .all(|skill| shortened.contains(&format!("- {}: ", skill.name)))
        );
    }
}
