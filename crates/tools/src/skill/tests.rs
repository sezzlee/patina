use std::io::Write;

use zip::{DateTime, ZipWriter, write::SimpleFileOptions};

use super::*;

const DEMO: &[u8] = b"---\nname: demo\ndescription: Example skill\n---\n# Instructions\n";
const LOCAL_HEADER: &[u8] = b"PK\x03\x04";
const CENTRAL_HEADER: &[u8] = b"PK\x01\x02";
const ZERO_CHUNK: &[u8] = &[0; 8192];

fn zip_with(write: impl FnOnce(&mut ZipWriter<Cursor<Vec<u8>>>)) -> Vec<u8> {
    let mut zip = ZipWriter::new(Cursor::new(Vec::new()));
    write(&mut zip);
    zip.finish().unwrap().into_inner()
}

fn add_file(
    zip: &mut ZipWriter<Cursor<Vec<u8>>>,
    path: &str,
    bytes: &[u8],
    options: SimpleFileOptions,
) {
    zip.start_file(path, options).unwrap();
    zip.write_all(bytes).unwrap();
}

fn stored(files: &[(&str, &[u8])]) -> Vec<u8> {
    zip_with(|zip| {
        let options = SimpleFileOptions::default().compression_method(CompressionMethod::Stored);
        for (path, bytes) in files {
            add_file(zip, path, bytes, options);
        }
    })
}

fn header_offsets(zip: &[u8], signature: &[u8]) -> Vec<usize> {
    zip.windows(signature.len())
        .enumerate()
        .filter_map(|(offset, window)| (window == signature).then_some(offset))
        .collect()
}

fn one_file_error(bytes: &[u8]) -> PackageError {
    SkillPackage::from_zip(&stored(&[("SKILL.md", bytes)])).unwrap_err()
}

#[test]
fn root_package_preserves_body_and_original_files() {
    let archive = stored(&[("scripts/demo.sh", b"echo demo"), ("SKILL.md", DEMO)]);
    let package = SkillPackage::from_zip(&archive).unwrap();
    assert_eq!(package.manifest().name().as_str(), "demo");
    assert_eq!(package.manifest().description(), "Example skill");
    assert_eq!(package.body(), "# Instructions\n");
    assert_eq!(package.files()[0].path(), "SKILL.md");
    assert_eq!(package.files()[0].bytes().as_ref(), DEMO);
    assert_eq!(package.files()[1].path(), "scripts/demo.sh");
}

#[test]
fn rejects_regular_file_ancestors_in_either_order() {
    let mut files = [
        ("SKILL.md", DEMO),
        ("scripts", &b"file"[..]),
        ("scripts/check.sh", &b"check"[..]),
    ];
    for _ in 0..2 {
        assert!(SkillPackage::from_zip(&stored(&files)).is_err());
        assert!(
            SkillPackage::from_files(
                files.map(|(path, bytes)| { (path.to_owned(), Bytes::from_static(bytes)) })
            )
            .is_err()
        );
        files.swap(1, 2);
    }
}

#[test]
fn wrapped_package_discards_directory_entries_and_macos_noise() {
    let archive = zip_with(|zip| {
        let options = SimpleFileOptions::default();
        zip.add_directory("demo/", options).unwrap();
        zip.add_directory("empty/", options).unwrap();
        add_file(zip, "demo/SKILL.md", DEMO, options);
        add_file(zip, "demo/data.txt", b"data", options);
        add_file(zip, "demo/.DS_Store", b"noise", options);
        add_file(zip, "__MACOSX/demo/._SKILL.md", b"noise", options);
    });
    let package = SkillPackage::from_zip(&archive).unwrap();
    let equivalent = SkillPackage::from_files([
        ("data.txt".into(), Bytes::from_static(b"data")),
        ("SKILL.md".into(), Bytes::from_static(DEMO)),
        ("__MACOSX/._SKILL.md".into(), Bytes::from_static(b"noise")),
    ])
    .unwrap();
    assert_eq!(
        package
            .files()
            .iter()
            .map(SkillFile::path)
            .collect::<Vec<_>>(),
        ["SKILL.md", "data.txt"]
    );
    assert_eq!(package.digest(), equivalent.digest());
}

#[test]
fn parses_folded_and_literal_scalars_with_bom_and_crlf() {
    let document = concat!(
        "\u{feff}---\r\n",
        "name: demo\r\ndescription: >-\r\n  Explain this\r\n  example.\r\n",
        "license: MIT\r\ncompatibility: |-\r\n  Linux\r\n  macOS\r\n",
        "metadata:\r\n  revision: '2'\r\nallowed-tools: Read Grep\r\n",
        "disable-model-invocation: true\r\ncustom: {nested: [1, 2]}\r\n",
        "---\r\n\r\n# Example\r\n",
    );
    let package = SkillPackage::from_zip(&stored(&[("SKILL.md", document.as_bytes())])).unwrap();
    let manifest = package.manifest();
    assert_eq!(manifest.description(), "Explain this example.");
    assert_eq!(manifest.license(), Some("MIT"));
    assert_eq!(manifest.compatibility(), Some("Linux\nmacOS"));
    assert_eq!(
        manifest.metadata(),
        &BTreeMap::from([("revision".into(), "2".into())])
    );
    assert_eq!(manifest.allowed_tools(), Some("Read Grep"));
    assert_eq!(package.body(), "\r\n# Example\r\n");
}

#[test]
fn digest_uses_canonical_encoding_across_zip_order_compression_and_timestamps() {
    let stored_options = SimpleFileOptions::default().compression_method(CompressionMethod::Stored);
    let deflated = SimpleFileOptions::default()
        .compression_method(CompressionMethod::Deflated)
        .last_modified_time(DateTime::from_date_and_time(2025, 1, 1, 0, 0, 0).unwrap());
    let first = zip_with(|zip| {
        add_file(zip, "z", b"two", stored_options);
        add_file(zip, "SKILL.md", DEMO, stored_options);
        add_file(zip, "a", b"one", stored_options);
    });
    let second = zip_with(|zip| {
        add_file(zip, "a", b"one", deflated);
        add_file(zip, "z", b"two", deflated);
        add_file(zip, "SKILL.md", DEMO, deflated);
    });
    let first = SkillPackage::from_zip(&first).unwrap();
    let second = SkillPackage::from_zip(&second).unwrap();
    assert_eq!(first.digest(), second.digest());
    assert_eq!(
        hex::encode(first.digest()),
        "1ceb78e8bf73efa9b92e4c2a87db672131ab1aa3e814ed90bd422d4775776eb9"
    );
    assert_eq!(
        hex::encode(first.files()[1].sha256()),
        "7692c3ad3540bb803c020b3aee66cd8887123234ea0c6e7143c0add73ff431ed"
    );
}

#[test]
fn rejects_invalid_zip_and_oversized_upload() {
    assert!(matches!(
        SkillPackage::from_zip(b"not zip"),
        Err(PackageError::InvalidZip)
    ));
    assert!(matches!(
        SkillPackage::from_zip(&vec![0; MAX_ZIP_BYTES + 1]),
        Err(PackageError::ZipTooLarge)
    ));
}

#[test]
fn rejects_zip_entry_and_file_counts_above_their_limits() {
    let archive = zip_with(|zip| {
        for index in 0..=MAX_ENTRIES {
            zip.add_directory(format!("dir{index}/"), SimpleFileOptions::default())
                .unwrap();
        }
    });
    assert!(matches!(
        SkillPackage::from_zip(&archive),
        Err(PackageError::TooManyEntries)
    ));
    let archive = zip_with(|zip| {
        add_file(zip, "SKILL.md", DEMO, SimpleFileOptions::default());
        for index in 0..MAX_FILES {
            zip.start_file(format!("file{index}"), SimpleFileOptions::default())
                .unwrap();
        }
    });
    assert!(matches!(
        SkillPackage::from_zip(&archive),
        Err(PackageError::TooManyFiles)
    ));
}

#[test]
fn rejects_oversized_uncompressed_file_even_with_forged_header_sizes() {
    let mut archive = zip_with(|zip| {
        add_file(zip, "SKILL.md", DEMO, SimpleFileOptions::default());
        let deflated = SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);
        zip.start_file("large", deflated).unwrap();
        for _ in 0..(MAX_PACKAGE_BYTES * 2 / ZERO_CHUNK.len()) {
            zip.write_all(ZERO_CHUNK).unwrap();
        }
    });
    assert!(archive.len() < 64 * 1024);
    let error = SkillPackage::from_zip(&archive).unwrap_err();
    assert!(
        matches!(&error, PackageError::FileTooLarge { path } if path == "large"),
        "{error}"
    );
    let local = header_offsets(&archive, LOCAL_HEADER)[1];
    let central = header_offsets(&archive, CENTRAL_HEADER)[1];
    archive[local + 22..local + 26].copy_from_slice(&1_u32.to_le_bytes());
    archive[central + 24..central + 28].copy_from_slice(&1_u32.to_le_bytes());
    let error = SkillPackage::from_zip(&archive).unwrap_err();
    assert!(
        matches!(&error, PackageError::UnreadableEntry { path } if path == "large"),
        "{error}"
    );
}

#[test]
fn rejects_uncompressed_total_even_when_each_file_fits() {
    let archive = zip_with(|zip| {
        let deflated = SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);
        add_file(zip, "SKILL.md", DEMO, deflated);
        for path in ["a", "b"] {
            zip.start_file(path, deflated).unwrap();
            for _ in 0..(MAX_FILE_BYTES / ZERO_CHUNK.len()) {
                zip.write_all(ZERO_CHUNK).unwrap();
            }
        }
    });
    assert!(matches!(
        SkillPackage::from_zip(&archive),
        Err(PackageError::PackageTooLarge)
    ));
}

#[test]
fn applies_skill_markdown_limit_to_wrapped_manifest() {
    let oversized = vec![b' '; MAX_SKILL_MD_BYTES + 1];
    let archive = stored(&[("demo/SKILL.md", &oversized)]);
    assert!(matches!(
        SkillPackage::from_zip(&archive),
        Err(PackageError::SkillMdTooLarge)
    ));
}

#[test]
fn rejects_invalid_paths_for_both_inputs() {
    let long_path = "é".repeat(128);
    for path in [
        "../x",
        "/abs",
        "a\\b",
        "a//b",
        "./b",
        "C:/abs",
        "a\u{0085}b",
        &long_path,
    ] {
        let archive = stored(&[("SKILL.md", DEMO), (path, b"")]);
        assert!(matches!(
            SkillPackage::from_zip(&archive),
            Err(PackageError::InvalidPath { path: rejected }) if rejected == path
        ));
        assert!(matches!(
            SkillPackage::from_files([
                ("SKILL.md".into(), Bytes::from_static(DEMO)),
                (path.into(), Bytes::new()),
            ]),
            Err(PackageError::InvalidPath { path: rejected }) if rejected == path
        ));
    }
}

#[test]
fn rejects_non_utf8_zip_paths() {
    let mut archive = stored(&[("x", b"")]);
    let local = header_offsets(&archive, LOCAL_HEADER)[0];
    let central = header_offsets(&archive, CENTRAL_HEADER)[0];
    archive[local + 30] = 0xff;
    archive[central + 46] = 0xff;
    assert!(matches!(
        SkillPackage::from_zip(&archive),
        Err(PackageError::InvalidPathEncoding)
    ));
}

#[test]
fn rejects_duplicate_zip_names_and_duplicate_paths_from_files() {
    let mut archive = stored(&[("SKILL.md", DEMO), ("a", b"one"), ("b", b"two")]);
    let local = header_offsets(&archive, LOCAL_HEADER)[2];
    let central = header_offsets(&archive, CENTRAL_HEADER)[2];
    archive[local + 30] = b'a';
    archive[central + 46] = b'a';
    assert!(matches!(
        SkillPackage::from_zip(&archive),
        Err(PackageError::DuplicatePath)
    ));
    assert!(matches!(
        SkillPackage::from_files([
            ("demo/SKILL.md".into(), Bytes::from_static(DEMO)),
            ("demo/SKILL.md".into(), Bytes::new()),
        ]),
        Err(PackageError::DuplicatePath)
    ));
}

#[test]
fn rejects_zip_symlinks_and_special_file_types() {
    let archive = zip_with(|zip| {
        add_file(zip, "SKILL.md", DEMO, SimpleFileOptions::default());
        zip.add_symlink("link", "SKILL.md", SimpleFileOptions::default())
            .unwrap();
    });
    assert!(matches!(
        SkillPackage::from_zip(&archive),
        Err(PackageError::Symlink { path }) if path == "link"
    ));
    let mut archive = stored(&[("SKILL.md", DEMO), ("fifo", b"")]);
    let central = header_offsets(&archive, CENTRAL_HEADER)[1];
    archive[central + 5] = 3;
    archive[central + 40..central + 42].copy_from_slice(&0o010_644_u16.to_le_bytes());
    assert!(matches!(
        SkillPackage::from_zip(&archive),
        Err(PackageError::UnsupportedFileType { path }) if path == "fifo"
    ));
}

#[test]
fn rejects_encrypted_and_unsupported_zip_compression() {
    let original = stored(&[("SKILL.md", DEMO)]);
    let central = header_offsets(&original, CENTRAL_HEADER)[0];
    let mut encrypted = original.clone();
    encrypted[6] |= 1;
    encrypted[central + 8] |= 1;
    assert!(matches!(
        SkillPackage::from_zip(&encrypted),
        Err(PackageError::EncryptedEntry { path }) if path == "SKILL.md"
    ));
    let mut unsupported = original;
    unsupported[8..10].copy_from_slice(&12_u16.to_le_bytes());
    unsupported[central + 10..central + 12].copy_from_slice(&12_u16.to_le_bytes());
    assert!(matches!(
        SkillPackage::from_zip(&unsupported),
        Err(PackageError::UnsupportedCompression { path }) if path == "SKILL.md"
    ));
}

#[test]
fn rejects_zip_data_with_incorrect_checksum() {
    let mut archive = stored(&[("SKILL.md", DEMO)]);
    let start = archive
        .windows(DEMO.len())
        .position(|bytes| bytes == DEMO)
        .unwrap();
    archive[start] ^= 1;
    assert!(matches!(
        SkillPackage::from_zip(&archive),
        Err(PackageError::UnreadableEntry { path }) if path == "SKILL.md"
    ));
}

#[test]
fn rejects_missing_ambiguous_and_mismatched_package_roots() {
    assert!(matches!(
        SkillPackage::from_zip(&stored(&[("demo/data", b"")])),
        Err(PackageError::MissingSkillMd)
    ));
    assert!(matches!(
        SkillPackage::from_zip(&stored(&[("demo/SKILL.md", DEMO), ("other/data", b"")])),
        Err(PackageError::AmbiguousRoot)
    ));
    assert!(matches!(
        SkillPackage::from_zip(&stored(&[("other/SKILL.md", DEMO)])),
        Err(PackageError::NameDirectoryMismatch)
    ));
}

#[test]
fn rejects_bad_markdown_encoding_and_frontmatter() {
    assert!(matches!(
        one_file_error(b"\xff"),
        PackageError::InvalidSkillMdEncoding
    ));
    for document in [b"# Example\n".as_slice(), b"---\nname: demo\n"] {
        assert!(matches!(
            one_file_error(document),
            PackageError::MissingFrontmatter
        ));
    }
    for document in [b"---\n[demo, example]\n---\n".as_slice(), b"---\n[\n---\n"] {
        assert!(matches!(
            one_file_error(document),
            PackageError::InvalidFrontmatter
        ));
    }
}

#[test]
fn rejects_missing_required_frontmatter_fields() {
    for (yaml, expected) in [
        ("description: Example", "name"),
        ("name: demo", "description"),
    ] {
        let document = format!("---\n{yaml}\n---");
        assert!(matches!(
            one_file_error(document.as_bytes()),
            PackageError::MissingField { field } if field == expected
        ));
    }
}

#[test]
fn rejects_invalid_names() {
    let too_long = "a".repeat(65);
    for name in [
        "",
        "Upper",
        "-start",
        "end-",
        "two--hyphens",
        "under_score",
        "é",
        &too_long,
    ] {
        let document = format!("---\nname: '{name}'\ndescription: Example\n---");
        assert!(matches!(
            one_file_error(document.as_bytes()),
            PackageError::InvalidField { field: "name" }
        ));
    }
}

#[test]
fn rejects_blank_descriptions_and_counts_unicode_field_lengths() {
    let description = "é".repeat(1024);
    let compatibility = "é".repeat(500);
    let document =
        format!("---\nname: demo\ndescription: {description}\ncompatibility: {compatibility}\n---");
    SkillPackage::from_zip(&stored(&[("SKILL.md", document.as_bytes())])).unwrap();
    for (description, compatibility, expected) in [
        ("'  '".into(), compatibility.clone(), "description"),
        (
            format!("{description}é"),
            compatibility.clone(),
            "description",
        ),
        (description, format!("{compatibility}é"), "compatibility"),
    ] {
        let document = format!(
            "---\nname: demo\ndescription: {description}\ncompatibility: {compatibility}\n---"
        );
        assert!(matches!(
            one_file_error(document.as_bytes()),
            PackageError::InvalidField { field } if field == expected
        ));
    }
}

#[test]
fn rejects_yaml_values_that_are_not_the_declared_field_type() {
    for (field, value) in [
        ("license", "null"),
        ("compatibility", "true"),
        ("allowed-tools", "[Read, Grep]"),
        ("metadata", "null"),
        ("metadata", "{version: 2}"),
        ("metadata", "{flag: false}"),
        ("metadata", "{value: null}"),
        ("metadata", "{2: version}"),
    ] {
        let document = format!("---\nname: demo\ndescription: Example\n{field}: {value}\n---");
        let error = one_file_error(document.as_bytes());
        assert!(
            matches!(error, PackageError::InvalidField { field: rejected } if rejected == field),
            "{field}: {value} returned {error:?}"
        );
    }
}

#[test]
fn plugin_skill_segments_match_contract_validation() {
    for name in [
        "finance:invoice",
        "1-2:3-4",
        "solo",
        "a:",
        ":b",
        "A:b",
        "a:b:c",
        "a--b:c",
        "x:../",
    ] {
        let valid = matches!(name, "finance:invoice" | "1-2:3-4" | "solo");
        assert_eq!(patina_contracts::v1::valid_skill_name(name), valid);
        assert_eq!(SkillName::parse(name.into()).is_ok(), valid);
    }
}
