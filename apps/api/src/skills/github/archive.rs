use std::{
    collections::BTreeSet,
    io::{self, Read},
    ops::ControlFlow::{self, Break, Continue},
};

use axum::body::Bytes;
use flate2::bufread::MultiGzDecoder;
use patina_tools::skill::{
    MAX_ENTRIES, MAX_FILE_BYTES, MAX_PACKAGE_BYTES, MAX_SKILL_MD_BYTES, PackageError, SkillPackage,
};
use tar::{Archive, EntryType};

use super::GitHubError;

const SKILL_MD: &str = "SKILL.md";
const LOCATIONS: [&str; 4] = ["", "skills/", ".claude/skills/", ".agents/skills/"];

pub(super) fn extract(
    bytes: &[u8],
    path: Option<&str>,
    skill: Option<&str>,
    limit: u64,
) -> Result<(SkillPackage, String), GitHubError> {
    // Replay the compressed bytes after discovery so unselected files are never retained.
    let mut budget = Budget {
        remaining: limit,
        exceeded: false,
    };
    let directory = match path {
        Some(path) => path.to_owned(),
        None => find_directory(bytes, skill, &mut budget)?,
    };
    let prefix = if directory.is_empty() {
        String::new()
    } else {
        format!("{directory}/")
    };
    let mut files = Vec::new();
    let mut remaining = MAX_PACKAGE_BYTES;
    walk(bytes, &mut budget, |path, kind, size, data| {
        let Some(path) = path.strip_prefix(prefix.as_bytes()) else {
            return Ok(Continue(()));
        };
        if !is_file_or_link(kind) {
            return Ok(Continue(()));
        }
        let path = str::from_utf8(path).map_err(|_| PackageError::InvalidPathEncoding)?;
        if kind.is_symlink() || kind.is_hard_link() {
            return Err(PackageError::Symlink { path: path.into() }.into());
        }
        if files.len() == MAX_ENTRIES {
            return Err(PackageError::TooManyEntries.into());
        }
        let contents = read_file(data, path, size, remaining)?;
        remaining -= contents.len();
        files.push((path.to_owned(), contents));
        Ok(Continue(()))
    })?;
    if !files.iter().any(|(path, _)| path == SKILL_MD) {
        return Err(GitHubError::SkillNotFound);
    }
    let package = SkillPackage::from_files(files)?;
    if skill.is_some_and(|name| name != package.manifest().name().as_str()) {
        return Err(GitHubError::NameMismatch);
    }
    Ok((package, directory))
}

pub(crate) type PluginFiles = std::collections::BTreeMap<String, Bytes>;

const PLUGIN_MANIFEST: &str = ".claude-plugin/plugin.json";
const MAX_PLUGIN_ENTRIES: usize = 16 * MAX_ENTRIES;

#[derive(Default)]
pub(crate) struct PluginPaths {
    pub configs: BTreeSet<String>,
    pub skills: BTreeSet<String>,
}

impl PluginPaths {
    fn selected(&self, path: &str) -> bool {
        path == ".mcp.json"
            || self.configs.contains(path)
            || path
                .match_indices('/')
                .any(|(i, _)| self.skills.contains(&path[..i]))
    }
}

fn archive_budget() -> Budget {
    Budget {
        remaining: super::MAX_DECOMPRESSED_BYTES,
        exceeded: false,
    }
}

pub(crate) fn plugin(
    bytes: &[u8],
    directory: &str,
    select: impl FnOnce(&PluginFiles) -> PluginPaths,
) -> Result<PluginFiles, GitHubError> {
    let mut files = PluginFiles::new();
    let prefix = if directory.is_empty() {
        String::new()
    } else {
        format!("{directory}/")
    };
    let mut count = 0;
    // The manifest can come last. Discover its paths before retaining any skill contents.
    walk(bytes, &mut archive_budget(), |path, kind, size, data| {
        let Some(path) = path.strip_prefix(prefix.as_bytes()) else {
            return Ok(Continue(()));
        };
        count += 1;
        if count > MAX_PLUGIN_ENTRIES {
            return Err(PackageError::TooManyEntries.into());
        }
        if path == PLUGIN_MANIFEST.as_bytes() {
            if !kind.is_file() {
                return Err(PackageError::Symlink {
                    path: PLUGIN_MANIFEST.into(),
                }
                .into());
            }
            let manifest = read_file(data, PLUGIN_MANIFEST, size, MAX_FILE_BYTES)?;
            if files.insert(PLUGIN_MANIFEST.into(), manifest).is_some() {
                return Err(PackageError::DuplicatePath.into());
            }
        }
        Ok(Continue(()))
    })?;
    if count == 0 {
        return Err(GitHubError::RepositoryNotFound);
    }
    let paths = select(&files);
    walk(bytes, &mut archive_budget(), |path, kind, size, data| {
        let Some(path) = path.strip_prefix(prefix.as_bytes()) else {
            return Ok(Continue(()));
        };
        if kind.is_dir() || path == PLUGIN_MANIFEST.as_bytes() {
            return Ok(Continue(()));
        }
        let path = str::from_utf8(path).map_err(|_| GitHubError::InvalidArchive)?;
        let contents = if paths.selected(path) {
            if !kind.is_file() {
                return Err(PackageError::Symlink { path: path.into() }.into());
            }
            let name = path.rsplit('/').next().unwrap_or(path);
            read_file(data, name, size, MAX_FILE_BYTES)?
        } else if kind.is_file()
            && (path == ".lsp.json"
                || matches!(
                    path.split('/').next(),
                    Some("commands" | "agents" | "hooks" | "lspServers" | "bin")
                ))
        {
            // Unsupported components only need a path for the preview counts.
            Bytes::new()
        } else {
            return Ok(Continue(()));
        };
        if path.contains('\\') || path.split('/').any(|p| matches!(p, "" | "." | "..")) {
            return Err(GitHubError::InvalidArchive);
        }
        if files.insert(path.into(), contents).is_some() {
            return Err(PackageError::DuplicatePath.into());
        }
        Ok(Continue(()))
    })?;
    Ok(files)
}

fn find_directory(
    bytes: &[u8],
    skill: Option<&str>,
    budget: &mut Budget,
) -> Result<String, GitHubError> {
    let preferred = skill.map(|name| LOCATIONS.map(|prefix| format!("{prefix}{name}")));
    let mut best = None;
    let mut root_matches = false;
    let mut candidates = BTreeSet::new();
    walk(bytes, budget, |path, kind, size, data| {
        if !is_file_or_link(kind) {
            return Ok(Continue(()));
        }
        let directory = if path == SKILL_MD.as_bytes() {
            ""
        } else if let Some(directory) = path
            .strip_suffix(b"/SKILL.md")
            .and_then(|path| str::from_utf8(path).ok())
        {
            directory
        } else {
            return Ok(Continue(()));
        };
        if let Some(preferred) = &preferred {
            if let Some(rank) = preferred.iter().position(|name| name == directory) {
                best = Some(best.map_or(rank, |previous: usize| previous.min(rank)));
                if rank == 0 {
                    return Ok(Break(()));
                }
            } else if directory.is_empty() && kind.is_file() && size <= MAX_SKILL_MD_BYTES as u64 {
                let manifest = read_file(data, SKILL_MD, size, MAX_PACKAGE_BYTES)?;
                root_matches = SkillPackage::from_files([(SKILL_MD.into(), manifest)])
                    .is_ok_and(|package| Some(package.manifest().name().as_str()) == skill);
            }
        } else if directory.is_empty() {
            root_matches = true;
            return Ok(Break(()));
        } else if candidates.len() < 20
            && LOCATIONS.iter().any(|prefix| {
                directory
                    .strip_prefix(prefix)
                    .is_some_and(|name| !matches!(name, "" | "." | "..") && !name.contains('/'))
            })
        {
            candidates.insert(directory.to_owned());
        }
        Ok(Continue(()))
    })?;

    if let (Some(rank), Some(directories)) = (best, preferred) {
        return Ok(directories[rank].clone());
    }
    if root_matches {
        return Ok(String::new());
    }
    match candidates.len() {
        0 => Err(GitHubError::SkillNotFound),
        1 => candidates
            .into_iter()
            .next()
            .ok_or(GitHubError::SkillNotFound),
        _ => Err(GitHubError::Ambiguous(
            candidates.into_iter().collect::<Vec<_>>().join(", "),
        )),
    }
}

fn is_file_or_link(kind: EntryType) -> bool {
    kind.is_file() || kind.is_symlink() || kind.is_hard_link()
}

fn read_file(
    data: &mut dyn Read,
    path: &str,
    size: u64,
    remaining: usize,
) -> Result<Bytes, GitHubError> {
    let limit = if path == SKILL_MD {
        MAX_SKILL_MD_BYTES
    } else {
        MAX_FILE_BYTES
    };
    let size = usize::try_from(size)
        .ok()
        .filter(|&size| size <= limit)
        .ok_or_else(|| PackageError::FileTooLarge { path: path.into() })?;
    if size > remaining {
        return Err(PackageError::PackageTooLarge.into());
    }
    let mut contents = vec![0; size];
    data.read_exact(&mut contents)
        .map_err(|_| GitHubError::InvalidArchive)?;
    Ok(Bytes::from(contents))
}

fn walk(
    bytes: &[u8],
    budget: &mut Budget,
    mut visit: impl FnMut(&[u8], EntryType, u64, &mut dyn Read) -> Result<ControlFlow<()>, GitHubError>,
) -> Result<(), GitHubError> {
    let result = (|| {
        let mut archive = Archive::new(Bounded {
            decoder: MultiGzDecoder::new(bytes),
            budget,
        });
        let mut root = None;
        let invalid = |_| GitHubError::InvalidArchive;
        for entry in archive.entries().map_err(invalid)? {
            let mut entry = entry.map_err(invalid)?;
            let kind = entry.header().entry_type();
            if !is_file_or_link(kind) && !kind.is_dir() {
                continue;
            }
            let path = entry.path_bytes().into_owned();
            let mut parts = path.splitn(2, |&byte| byte == b'/');
            let top = parts.next().unwrap_or_default();
            if matches!(top, b"" | b"." | b"..")
                || root.get_or_insert_with(|| top.to_vec()).as_slice() != top
            {
                return Err(GitHubError::InvalidArchive);
            }
            let relative = parts.next().unwrap_or_default();
            if relative.is_empty() && kind.is_dir() {
                continue;
            }
            if relative.is_empty() {
                return Err(GitHubError::InvalidArchive);
            }
            if visit(relative, kind, entry.size(), &mut entry)?.is_break() {
                return Ok(());
            }
        }
        // Tar may stop at its end marker before the gzip body and checksum are exhausted.
        io::copy(&mut archive.into_inner(), &mut io::sink()).map_err(invalid)?;
        Ok(())
    })();
    if budget.exceeded {
        Err(GitHubError::ArchiveTooLarge)
    } else {
        result
    }
}

struct Budget {
    remaining: u64,
    exceeded: bool,
}

struct Bounded<'a> {
    decoder: MultiGzDecoder<&'a [u8]>,
    budget: &'a mut Budget,
}

impl Read for Bounded<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        if self.budget.remaining == 0 {
            if self.decoder.read(&mut [0])? == 0 {
                return Ok(0);
            }
            self.budget.exceeded = true;
            return Err(io::Error::other(
                "GitHub archive exceeds decompression limit",
            ));
        }
        let limit = buf
            .len()
            .min(usize::try_from(self.budget.remaining).unwrap_or(usize::MAX));
        let read = self.decoder.read(&mut buf[..limit])?;
        self.budget.remaining -= read as u64;
        Ok(read)
    }
}

#[cfg(test)]
mod tests {
    use flate2::{Compression, write::GzEncoder};
    use tar::{Builder, EntryType, Header};

    use patina_tools::skill::SkillFile;

    use super::{GitHubError, PackageError, extract};

    const ROOT: &str = "---\nname: root-skill\ndescription: Root skill\n---\nInstructions.\n";
    const CHILD: &str = "---\nname: child\ndescription: Child skill\n---\nInstructions.\n";

    fn tarball(files: &[(&str, &str)], link: Option<(&str, EntryType)>) -> Vec<u8> {
        let mut archive = Builder::new(GzEncoder::new(Vec::new(), Compression::fast()));
        for (path, data) in files {
            let mut header = Header::new_gnu();
            header.set_mode(0o644);
            header.set_size(data.len() as u64);
            header.set_cksum();
            archive
                .append_data(&mut header, format!("repo-sha/{path}"), data.as_bytes())
                .unwrap();
        }
        if let Some((path, kind)) = link {
            let mut header = Header::new_gnu();
            header.set_entry_type(kind);
            header.set_size(0);
            archive
                .append_link(&mut header, format!("repo-sha/{path}"), "SKILL.md")
                .unwrap();
        }
        archive.into_inner().unwrap().finish().unwrap()
    }

    #[test]
    fn plugin_archive_skips_unrelated_files_and_refuses_links_in_skills() {
        let select = |_: &super::PluginFiles| super::PluginPaths {
            skills: super::BTreeSet::from(["skills".to_owned()]),
            ..Default::default()
        };
        let files = [
            ("skills/child/SKILL.md", CHILD),
            ("unrelated.bin", "ignored"),
        ];
        for kind in [EntryType::Symlink, EntryType::Link] {
            let bytes = tarball(&files, Some(("CLAUDE.md", kind)));
            let kept = super::plugin(&bytes, "", select).unwrap();
            assert_eq!(kept.len(), 1);
            assert!(kept.contains_key("skills/child/SKILL.md"));
            let bytes = tarball(&files, Some(("skills/child/link", kind)));
            assert!(matches!(
                super::plugin(&bytes, "", select),
                Err(GitHubError::Package(PackageError::Symlink { .. }))
            ));
        }
    }

    #[test]
    fn plugin_archive_bounds_entries_and_selected_file_sizes() {
        let oversized = "a".repeat(super::MAX_SKILL_MD_BYTES + 1);
        let bytes = tarball(&[("skills/child/SKILL.md", &oversized)], None);
        assert!(matches!(
            super::plugin(&bytes, "", |_| super::PluginPaths {
                skills: super::BTreeSet::from(["skills".to_owned()]),
                ..Default::default()
            }),
            Err(GitHubError::Package(PackageError::FileTooLarge { .. }))
        ));
        let bytes = tarball(&vec![("ignored", ""); super::MAX_PLUGIN_ENTRIES + 1], None);
        assert!(matches!(
            super::plugin(&bytes, "", |_| super::PluginPaths::default()),
            Err(GitHubError::Package(PackageError::TooManyEntries))
        ));
    }

    #[test]
    fn skill_archive_prefers_root_and_can_match_its_manifest_name() {
        let bytes = tarball(
            &[("skills/child/SKILL.md", CHILD), ("SKILL.md", ROOT)],
            None,
        );
        for name in [None, Some("root-skill")] {
            let (package, path) = extract(&bytes, None, name, 16_384).unwrap();
            assert!(path.is_empty());
            assert_eq!(package.manifest().name().as_str(), "root-skill");
        }
    }

    #[test]
    fn skill_archive_only_collects_files_under_the_selected_directory() {
        let bytes = tarball(
            &[
                ("outside.txt", "ignored"),
                ("skills/child/SKILL.md", CHILD),
                ("skills/child/references/a.txt", "kept"),
            ],
            Some(("skills/child-extra/link", EntryType::Symlink)),
        );
        let (package, path) = extract(&bytes, None, Some("child"), 16_384).unwrap();
        assert_eq!(path, "skills/child");
        assert_eq!(
            package
                .files()
                .iter()
                .map(SkillFile::path)
                .collect::<Vec<_>>(),
            ["SKILL.md", "references/a.txt"]
        );
    }

    #[test]
    fn skill_archive_reports_ambiguous_candidates() {
        let bytes = tarball(
            &[
                ("skills/child/SKILL.md", CHILD),
                (".agents/skills/root-skill/SKILL.md", ROOT),
            ],
            None,
        );
        assert!(matches!(
            extract(&bytes, None, None, 16_384),
            Err(GitHubError::Ambiguous(names)) if names == ".agents/skills/root-skill, skills/child"
        ));
    }

    #[test]
    fn skill_archive_refuses_symlinks_and_hard_links_inside_the_directory() {
        for kind in [EntryType::Symlink, EntryType::Link] {
            let bytes = tarball(
                &[("skills/child/SKILL.md", CHILD)],
                Some(("skills/child/link", kind)),
            );
            assert!(matches!(
                extract(&bytes, Some("skills/child"), None, 16_384),
                Err(GitHubError::Package(PackageError::Symlink { path })) if path == "link"
            ));
        }
    }

    #[test]
    fn skill_archive_counts_skipped_files_and_trailing_padding_against_decompression_limit() {
        let data = "a".repeat(2048);
        let bytes = tarball(
            &[("skills/child/SKILL.md", CHILD), ("outside.txt", &data)],
            None,
        );
        for cap in [2048, 4500] {
            assert!(matches!(
                extract(&bytes, Some("skills/child"), None, cap),
                Err(GitHubError::ArchiveTooLarge)
            ));
        }
        assert!(extract(&bytes, Some("skills/child"), None, 16_384).is_ok());
    }
}
