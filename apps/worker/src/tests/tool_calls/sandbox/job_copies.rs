use super::{
    jobs::{runner, start},
    *,
};
use crate::tests::MemoryObjects;
use patina_execution::{
    ClientMessage, DIAGNOSTIC_STDERR, DIAGNOSTIC_STDOUT, FrameCodec, LeaseIdentity, LeaseToken,
    OperationOutcome, OutputChunk, ServerMessage,
    launcher::{ATTACHMENT_PROTOCOL, CreateLease, CreatedLease, LEASES_PATH},
    receive, send,
    workspace::{Builder, WORKSPACE_CONTENT_TYPE, WORKSPACE_LISTING},
};
use patina_store::box_capacity::{BoxBudget, BoxCandidate};
use patina_worker::{
    box_tools::BoxTools,
    launcher::{LauncherClient, capacity::LauncherCapacity},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, split},
    net::{UnixListener, UnixStream},
    time::Instant,
};
use tokio_util::codec::{FramedRead, FramedWrite};

async fn accept(listener: &UnixListener) -> (BufReader<UnixStream>, String) {
    let mut socket = BufReader::new(listener.accept().await.unwrap().0);
    let mut head = String::new();
    while !head.ends_with("\r\n\r\n") {
        assert_ne!(socket.read_line(&mut head).await.unwrap(), 0);
    }
    (socket, head)
}

async fn reply(mut socket: BufReader<UnixStream>, status: &str, kind: &str, body: &[u8]) {
    let head = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {kind}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    socket.write_all(head.as_bytes()).await.unwrap();
    socket.write_all(body).await.unwrap();
}

async fn serve_probe(mut socket: BufReader<UnixStream>, identity: LeaseIdentity, until: Instant) {
    let head = format!(
        "HTTP/1.1 101 Switching Protocols\r\nConnection: upgrade\r\nUpgrade: {ATTACHMENT_PROTOCOL}\r\n\r\n"
    );
    socket.write_all(head.as_bytes()).await.unwrap();
    let (read, write) = split(socket);
    let mut reader = FramedRead::new(read, FrameCodec::default());
    let mut writer = FramedWrite::new(write, FrameCodec::default());
    while let Ok(message) = receive(&mut reader, identity, until).await {
        let replies = match message {
            ClientMessage::Hello { .. } => vec![ServerMessage::Ready],
            ClientMessage::Execute { operation_id, .. } => vec![
                ServerMessage::Accepted { operation_id },
                ServerMessage::Stdout {
                    operation_id,
                    sequence: 0,
                    data: OutputChunk::new(DIAGNOSTIC_STDOUT.into()).unwrap(),
                },
                ServerMessage::Stderr {
                    operation_id,
                    sequence: 1,
                    data: OutputChunk::new(DIAGNOSTIC_STDERR.into()).unwrap(),
                },
                ServerMessage::Result {
                    operation_id,
                    sequence: 2,
                    outcome: OperationOutcome::Exited { code: 0 },
                    truncated: false,
                },
            ],
            _ => vec![],
        };
        for message in replies {
            send(&mut writer, identity, message, until).await.unwrap();
        }
    }
}

/// Fails every copy but the last one, and returns how many were requested.
async fn launcher(listener: UnixListener, last_copy_works: bool, until: Instant) -> usize {
    let mut identity = None;
    let mut copies = 0;
    loop {
        let (mut socket, head) = accept(&listener).await;
        if head.starts_with("GET /v1/health ") {
            let body = json!({
                "launcher_incarnation": Uuid::nil(), "free_slots": 1, "free_cpu_millis": 1000,
                "free_memory_mib": 1024, "max_lifetime_ms": 180_000, "named_network": false,
                "renewable": true, "deadline_limited": true
            });
            reply(
                socket,
                "200 OK",
                "application/json",
                body.to_string().as_bytes(),
            )
            .await;
        } else if head.starts_with(&format!("POST {LEASES_PATH} ")) {
            let field = |name: &str| head.lines().find_map(|line| line.strip_prefix(name));
            let length = field("content-length: ").unwrap().parse().unwrap();
            let mut body = vec![0; length];
            socket.read_exact(&mut body).await.unwrap();
            let lease: CreateLease = serde_json::from_slice(&body).unwrap();
            let created = CreatedLease {
                identity: LeaseIdentity {
                    launcher_incarnation: Uuid::nil(),
                    lease_id: field("x-patina-lease-id: ").unwrap().parse().unwrap(),
                    application_id: lease.application_id,
                    run_id: lease.run_id,
                    fence: lease.fence,
                },
                attachment: Uuid::new_v4(),
                execution_token: LeaseToken::new([9; 32]),
            };
            identity = Some(created.identity);
            let body = serde_json::to_vec(&created).unwrap();
            reply(socket, "201 Created", "application/json", &body).await;
        } else if head.contains("/attachments/") {
            tokio::spawn(serve_probe(socket, identity.unwrap(), until));
        } else if head.contains("/workspace ") {
            copies += 1;
            if copies == 2 && last_copy_works {
                let mut archive = Builder::default();
                archive.append(WORKSPACE_LISTING, &[]).unwrap();
                reply(socket, "200 OK", WORKSPACE_CONTENT_TYPE, &archive.finish()).await;
            } else {
                reply(
                    socket,
                    "500 Internal Server Error",
                    "application/json",
                    b"{}",
                )
                .await;
            }
        } else {
            assert!(head.starts_with("DELETE "), "{head}");
            reply(socket, "204 No Content", "application/json", &[]).await;
            return copies;
        }
    }
}

#[tokio::test]
async fn only_the_copy_after_the_last_job_decides_the_run() -> TestResult {
    for (last_copy_works, status) in [(true, "succeeded"), (false, "needs_attention")] {
        let (f, claim) = claim_box_tool_run("full").await?;
        let until = Instant::now() + Duration::from_secs(60);
        let path = std::path::PathBuf::from(format!("/tmp/air-copy-{}.sock", Uuid::now_v7()));
        let server = tokio::spawn(launcher(UnixListener::bind(&path)?, last_copy_works, until));
        let capacity = LauncherCapacity::new(
            LauncherClient::new(path.clone(), "worker-test-control-token")?,
            "test-template".into(),
            1000,
            1024,
        );
        let candidate = BoxCandidate {
            preparation_id: Uuid::now_v7(),
            identity: claim.fence,
            budget: BoxBudget::BeforeClaim(60_000),
            max_run_ms: 60_000,
            network_hosts: Vec::new(),
            session_box: None,
        };
        let incarnation = capacity.available().await.ok_or("no launcher")?.incarnation;
        let ready = capacity
            .prepare(
                &candidate,
                incarnation,
                None,
                false,
                &CancellationToken::new(),
            )
            .await?;
        let (client, task) = runner(claim.fence, until, Arc::default(), false).await?;
        let client = tokio::sync::Mutex::new(client);
        let provider = ProviderScript::new(
            &with_agent_tools(patina_tools::box_tools::catalog()?)?,
            [
                Ok(turn(&[
                    start("job"),
                    ("fg", "bash", json!({"command":"pwd"})),
                ])),
                Ok(Message::assistant().with_text("done")),
            ],
        );
        let objects = MemoryObjects::default();
        let tools = BoxTools::new(&client, until);
        let (p, ready_box, objects) = (&provider, &ready, &objects);
        f.worker_with_grace(None, Duration::from_secs(6))
            .supervise(&claim, &CancellationToken::new(), |mut agent| async move {
                agent.ready = Some(ready_box);
                agent.objects = Some(objects);
                agent
                    .execute_for_box(ModelSource::ApiKey(p), Some(&tools), RemoteTools::default())
                    .await
            })
            .await;
        drop(client);
        task.await?;
        ready.release().await;
        capacity.finish_cleanup().await;
        let copies = server.await?;
        std::fs::remove_file(path)?;
        assert_eq!(f.snapshot(claim.fence.run_id).await?.status, status);
        assert_eq!(copies, 2);
    }
    Ok(())
}
