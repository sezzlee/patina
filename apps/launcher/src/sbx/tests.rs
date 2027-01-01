use std::{
    fs,
    os::unix::{fs::PermissionsExt, net::UnixListener},
    sync::Arc,
};

use tokio::time::{Instant, sleep};
use uuid::Uuid;

use super::*;
use crate::{
    backend::BoxShape,
    config::{Limits, TemplateDigest},
    lease::{CreateError, CreateLease, Leases},
};

const DIGEST: &str = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const ALLOW: &str = r#"{"rules":[{"resource_type":"network","decision":"allow","resources":["elsewhere.invalid"]}]}"#;

struct Fixture {
    directory: PathBuf,
    backend: Arc<SbxBackend>,
    _socket: UnixListener,
}

impl Fixture {
    fn new() -> Self {
        let directory = PathBuf::from("/tmp").join(format!("air-sbx-{}", Uuid::new_v4().simple()));
        fs::create_dir(&directory).unwrap();
        let binary = directory.join("sbx");
        let socket = directory.join("daemon.sock");
        let listener = UnixListener::bind(&socket).unwrap();
        fs::write(&binary, include_bytes!("fake-sbx.sh")).unwrap();
        fs::set_permissions(&binary, fs::Permissions::from_mode(0o700)).unwrap();
        let mut backend = SbxBackend::new(binary, socket, &deployment());
        backend.cli_timeout = Duration::from_secs(2);
        backend.environment = vec![("FIXTURE", directory.clone().into_os_string())];
        let fixture = Self {
            directory,
            backend: Arc::new(backend),
            _socket: listener,
        };
        fixture.write("check_exit", "1");
        fixture.write("inventory", "[]");
        fixture.write(
            "templates",
            &format!(
                r#"[{{"repository":"docker.io/library/sandbox-kit-assembled","tag":"0b42","digest":"{DIGEST}"}},
                    {{"repository":"docker.io/library/patina-sbx-template","tag":"new","digest":"{DIGEST}"}}]"#
            ),
        );
        fixture.write("remove_mode", "remove");
        fixture.write("ssh_forwarding", "false");
        fixture
    }

    fn write(&self, file: &str, data: &str) {
        fs::write(self.directory.join(file), data).unwrap();
    }

    fn args(&self, verb: &str) -> Vec<String> {
        fs::read_to_string(self.directory.join(format!("{verb}.args")))
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.directory).unwrap();
    }
}

fn deployment() -> Deployment {
    Deployment::parse("main").unwrap()
}

#[test]
fn longest_deployment_fits_lease_and_session_box_names() {
    let prefix = Deployment::parse(&"a".repeat(19)).unwrap().box_prefix();
    assert_eq!(prefix, "patina-aaaaaaaaaaaaaaaaaaa-");
    assert_eq!(format!("{prefix}{}", Uuid::now_v7()).len(), 63);
    let session = patina_execution::launcher::SessionBoxKey {
        session_id: Uuid::now_v7(),
        generation: Uuid::now_v7(),
        previous_policy: None,
    };
    assert_eq!(session.name(&prefix, Uuid::now_v7()).len(), 63);
    assert!(Deployment::parse(&"a".repeat(20)).is_none());
}

fn spec() -> BoxSpec {
    let lease_id = Uuid::now_v7();
    BoxSpec {
        name: format!("{}{lease_id}", deployment().box_prefix()),
        shape: BoxShape {
            template: TemplateDigest::parse(DIGEST).unwrap(),
            cpu_millis: 1000,
            memory_mib: 1024,
        },
        network_hosts: Vec::new(),
    }
}

fn limits() -> Limits {
    Limits {
        templates: [TemplateDigest::parse(DIGEST).unwrap()].into(),
        named_network: false,
        slots: 1,
        warm_slots: 0,
        stopped_session_boxes: 2,
        cpu_millis: 1000,
        memory_mib: 1024,
        lifetime_ms: 30_000,
    }
}

fn request() -> CreateLease {
    CreateLease {
        application_id: Uuid::now_v7(),
        run_id: Uuid::now_v7(),
        fence: 1,
        template_digest: DIGEST.to_owned(),
        network_hosts: Vec::new(),
        cpu_millis: 1000,
        memory_mib: 1024,
        lifetime_ms: 30_000,
        remaining_deadline_ms: 30_000,
        heartbeat_ms: None,
    }
}

#[tokio::test]
async fn starts_cold_and_rechecks_policy_at_attachment() {
    use tokio::io::AsyncWriteExt;

    let fixture = Fixture::new();
    let backend = &fixture.backend;
    let first = spec();
    backend.preflight().await.unwrap();
    let running = backend.create(&first).await.unwrap();
    assert_eq!(
        fs::read_to_string(fixture.directory.join("kit.yaml")).unwrap(),
        "schemaVersion: \"2\"\nkind: sandbox\nname: patina-shell\nsandbox:\n  \
         entrypoint: [bash]\n  image: \"docker.io/library/patina-sbx-template:new\"\n",
    );
    let create = fixture.args("create");
    assert!(!PathBuf::from(&create[1]).exists());
    assert_eq!(
        create[2..],
        [
            "--pull",
            "never",
            "--name",
            &first.name,
            "--cpus",
            "1",
            "--memory",
            "1024m",
            "--skills",
            "off",
            "--no-progress",
            "--no-input",
            "--deny-network",
            "**",
        ],
    );
    let mut runner = backend.attach(&first.name).await.unwrap();
    runner.stdin.write_all(b"hello").await.unwrap();
    let mut echoed = [0; 5];
    runner.stdout.read_exact(&mut echoed).await.unwrap();
    assert_eq!(&echoed, b"hello");
    assert_eq!(
        fixture.args("exec"),
        [
            "exec",
            "--interactive",
            "--user",
            "root",
            "--workdir",
            "/home/run",
            &first.name,
            "/usr/local/bin/patina-runner",
        ],
    );
    drop(runner);
    timeout(Duration::from_secs(2), running.exited.cancelled())
        .await
        .unwrap();
    backend.remove(&first.name).await.unwrap();

    let spec = spec();
    backend.create(&spec).await.unwrap();
    fixture.write("effective", ALLOW);
    assert!(matches!(
        backend.attach(&spec.name).await,
        Err(BackendError::Policy)
    ));
    backend.remove(&spec.name).await.unwrap();
}

#[tokio::test]
async fn preflight_refuses_a_daemon_that_forwards_the_ssh_agent() {
    let fixture = Fixture::new();
    fixture.write("ssh_forwarding", "true");
    assert!(matches!(
        fixture.backend.preflight().await,
        Err(SbxError::SshForwarding)
    ));
}

#[tokio::test]
async fn template_tag_moved_to_another_image_creates_no_box() {
    let fixture = Fixture::new();
    fixture.write(
        "templates",
        &format!(
            r#"[{{"repository":"docker.io/library/patina-sbx-template","tag":"new","digest":"sha256:{}"}}]"#,
            "f".repeat(64)
        ),
    );
    assert!(matches!(
        fixture.backend.create(&spec()).await,
        Err(BackendError::Create)
    ));
    assert!(fixture.args("create").is_empty());
}

#[tokio::test]
async fn stopped_session_box_rechecks_policy_before_and_after_starting_runner() {
    use tokio::io::AsyncWriteExt;

    let fixture = Fixture::new();
    let backend = &fixture.backend;
    let spec = spec();
    backend.create(&spec).await.unwrap();
    let mut previous = backend.attach(&spec.name).await.unwrap();
    previous.stdin.write_all(&[42]).await.unwrap();
    assert_eq!(previous.stdout.read_u8().await.unwrap(), 42);
    drop(previous);
    backend.stop(&spec.name).await.unwrap();
    assert!(backend.is_stopped(&spec.name).await.unwrap());
    fs::remove_file(fixture.directory.join("exec.args")).unwrap();
    fixture.write("effective", ALLOW);
    assert!(matches!(
        backend.restart(&spec).await,
        Err(BackendError::Policy)
    ));
    assert!(fixture.args("exec").is_empty());
    fs::remove_file(fixture.directory.join("effective")).unwrap();
    fixture.write("policy-after-start", ALLOW);
    assert!(matches!(
        backend.restart(&spec).await,
        Err(BackendError::Policy)
    ));
    backend.stop(&spec.name).await.unwrap();
    fs::remove_file(fixture.directory.join("policy-after-start")).unwrap();
    fs::remove_file(fixture.directory.join("effective")).unwrap();
    backend.restart(&spec).await.unwrap();
    let mut runner = backend.attach(&spec.name).await.unwrap();
    runner.stdin.write_all(b"new runner").await.unwrap();
    let mut echo = [0; 10];
    runner.stdout.read_exact(&mut echo).await.unwrap();
    assert_eq!(&echo, b"new runner");
    drop(runner);
    backend.stop(&spec.name).await.unwrap();
}

#[tokio::test]
async fn warm_runner_is_unusable_until_policy_is_rechecked_and_it_is_activated() {
    use tokio::io::AsyncWriteExt;

    let fixture = Fixture::new();
    let backend = &fixture.backend;
    let spec = spec();
    let running = backend.prewarm(&spec).await.unwrap();
    assert_eq!(
        fixture.args("exec").last().map(String::as_str),
        Some("--wait-for-lease")
    );
    assert!(matches!(
        backend.attach(&spec.name).await,
        Err(BackendError::Attach)
    ));
    fixture.write("effective", ALLOW);
    assert!(matches!(
        backend.promote(&spec).await,
        Err(BackendError::Policy)
    ));
    assert!(!running.exited.is_cancelled());
    fs::remove_file(fixture.directory.join("effective")).unwrap();
    backend.promote(&spec).await.unwrap();
    let mut runner = backend.attach(&spec.name).await.unwrap();
    runner.stdin.write_all(&[42]).await.unwrap();
    assert_eq!(runner.stdout.read_u8().await.unwrap(), 42);
    drop(runner);
    backend.remove(&spec.name).await.unwrap();
}

#[tokio::test]
async fn launcher_network_requires_exactly_one_sandbox_allow_per_https_host() {
    let fixture = Fixture::new();
    let name = spec().name;
    let hosts = ["example.com".to_owned(), "another.example".to_owned()];
    assert!(
        fixture
            .backend
            .verify_isolation(&name, &hosts)
            .await
            .is_err()
    );
    fixture.backend.allow_hosts(&name, &hosts).await.unwrap();
    assert_eq!(
        fs::read_to_string(fixture.directory.join("network_allows")).unwrap(),
        "example.com:443\nanother.example:443\n",
    );
    fixture
        .backend
        .verify_isolation(&name, &hosts)
        .await
        .unwrap();
    assert!(fixture.backend.verify_isolation(&name, &[]).await.is_err());

    for rules in [
        r#"{"rules":[{"resource_type":"network","decision":"allow","resources":["example.com:443","another.example:443"]}]}"#,
        r#"{"rules":[{"resource_type":"network","decision":"allow","resources":["example.com:80"]}]}"#,
        r#"{"rules":[{"resource_type":"network","decision":"allow","resources":["example.com:443"]},{"resource_type":"network","decision":"allow","resources":["example.com:443"]},{"resource_type":"network","decision":"allow","resources":["another.example:443"]}]}"#,
    ] {
        fixture.write("effective", rules);
        assert!(
            fixture
                .backend
                .verify_isolation(&name, &hosts)
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn sbx_0541_accepts_filesystem_allows_and_real_canary_denials() {
    let fixture = Fixture::new();
    let name = spec().name;
    fixture.backend.preflight().await.unwrap();
    fixture.backend.verify_isolation(&name, &[]).await.unwrap();

    fixture.write(
        "effective_check",
        r#"{"allowed":false,"action":"net:connect:tcp","target":"patina-canary.invalid:443","deny_kind":"implicit"}"#,
    );
    fixture.backend.verify_isolation(&name, &[]).await.unwrap();
}

#[tokio::test]
async fn refuses_extra_rules_and_unverified_denials_before_starting_runner() {
    let spec = spec();
    let cases = [
        ("global", ALLOW),
        ("effective", ALLOW),
        (
            "effective",
            r#"{"rules":[{"resource_type":"http","decision":"allow","resources":["**"]}]}"#,
        ),
        (
            "effective",
            r#"{"rules":[{"resource_type":"future","decision":"allow","resources":["**"]}]}"#,
        ),
        ("effective", "malformed"),
        (
            "effective",
            r#"{"rules":[{"resource_type":"network","decision":"unknown","resources":["**"]}]}"#,
        ),
        ("global", r#"{"rules":[],"organization_unavailable":true}"#),
        ("effective", r#"{"rules":[],"governance_blocked":true}"#),
        ("global_check", r#"{"allowed":false}"#),
        (
            "global_check",
            r#"{"allowed":false,"action":"net:connect:tcp","target":"patina-canary.invalid:443","deny_kind":"explicit"}"#,
        ),
        (
            "effective_check",
            r#"{"allowed":true,"action":"net:connect:tcp","target":"patina-canary.invalid:443","deny_kind":"explicit"}"#,
        ),
        (
            "effective_check",
            r#"{"allowed":false,"action":"net:connect:tcp","target":"wrong.invalid:443","deny_kind":"explicit"}"#,
        ),
        (
            "effective_check",
            r#"{"allowed":false,"action":"net:connect:tcp","target":"patina-canary.invalid:443","deny_kind":"explicit","governance":{"blocked":true}}"#,
        ),
        ("effective_check", "policy unavailable"),
        ("check_exit", "0"),
        ("check_exit", "2"),
    ];
    for (file, value) in cases {
        let fixture = Fixture::new();
        fixture.write(file, value);
        assert!(
            fixture.backend.create(&spec).await.is_err(),
            "{file} accepted {value}"
        );
        assert!(fixture.args("exec").is_empty());
    }
}

#[tokio::test]
async fn accounts_for_cli_rounding_before_admitting_a_lease() {
    let fixture = Fixture::new();
    assert_eq!(fixture.backend.resources(1, 1), Some((1000, 512)));
    for (cpu, memory, max_cpu, max_memory) in [(1001, 512, 1500, 1024), (1000, 500, 1000, 511)] {
        let leases = Leases::start(
            fixture.backend.clone(),
            deployment(),
            Limits {
                cpu_millis: max_cpu,
                memory_mib: max_memory,
                ..limits()
            },
        )
        .await
        .unwrap();
        let request = CreateLease {
            cpu_millis: cpu,
            memory_mib: memory,
            ..request()
        };
        assert!(matches!(
            leases.create(request, Instant::now()).await,
            Err(CreateError::Invalid)
        ));
        leases.shutdown().await.unwrap();
    }
    assert!(fixture.args("create").is_empty());
}

#[tokio::test]
async fn remove_requires_a_valid_inventory_even_after_timeout_or_ambiguous_output() {
    let mut fixture = Fixture::new();
    Arc::get_mut(&mut fixture.backend).unwrap().cli_timeout = Duration::from_millis(200);
    let name = spec().name;
    for mode in ["timeout", "ambiguous"] {
        fixture.write("remove_mode", mode);
        fixture.write("inventory", &format!(r#"[{{"name":"{name}"}}]"#));
        assert!(matches!(
            fixture.backend.remove(&name).await,
            Err(BackendError::Remove)
        ));
        fixture.write("inventory", "incomplete");
        assert!(matches!(
            fixture.backend.remove(&name).await,
            Err(BackendError::Remove)
        ));
        fixture.write("inventory", "[]");
        fixture.backend.remove(&name).await.unwrap();
    }
    fixture.write("inventory", &format!(r#"[{{"name":"{name}"}}]"#));
    // A zero exit is also insufficient if the box survives it.
    fixture.write("remove_mode", "success_without_removal");
    assert!(matches!(
        fixture.backend.remove(&name).await,
        Err(BackendError::Remove)
    ));
}

#[tokio::test]
async fn failed_removal_quarantines_capacity_until_inventory_confirms_absence() {
    let fixture = Fixture::new();
    let leases = Leases::start(fixture.backend.clone(), deployment(), limits())
        .await
        .unwrap();
    let mut pending = leases.create(request(), Instant::now()).await.unwrap();
    let lease = pending.ready().await.unwrap();
    let name = format!("{}{}", deployment().box_prefix(), lease.identity.lease_id);
    fixture.write("inventory", &format!(r#"[{{"name":"{name}"}}]"#));
    fixture.write("remove_mode", "ambiguous");
    drop(pending);
    timeout(Duration::from_secs(4), async {
        while leases.health().await.quarantined_slots != 1 {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(leases.health().await.reserved_slots, 1);
    fixture.write("inventory", "[]");
    leases.shutdown().await.unwrap();
    assert_eq!(leases.health().await.reserved_slots, 0);
}

#[tokio::test]
async fn startup_reconciles_only_canonical_names_for_this_deployment() {
    let fixture = Fixture::new();
    let name = spec().name;
    let other = format!("patina-other-{}", Uuid::now_v7());
    let impostor = format!("{}impostor", deployment().box_prefix());
    fixture.write(
        "inventory",
        &format!(r#"[{{"name":"{name}"}},{{"name":"{other}"}},{{"name":"{impostor}"}}]"#),
    );
    let leases = Leases::start(fixture.backend.clone(), deployment(), limits())
        .await
        .unwrap();
    assert_eq!(fixture.args("rm"), ["rm", "--force", "--no-input", &name]);
    let names = fixture.backend.list().await.unwrap();
    assert_eq!(
        names.into_iter().collect::<HashSet<_>>(),
        [other, impostor].into()
    );
    leases.shutdown().await.unwrap();
}
