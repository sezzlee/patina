use super::*;
use crate::gateway::tasks::pinned;

#[cfg(test)]
impl<'a> ExternalTools<'a> {
    pub(crate) fn fixture(pool: &'a PgPool, run: RunFence, server: Uuid, name: &str) -> Self {
        Self::fixture_of(pool, run, server, name, ToolKind::Call)
    }

    pub(crate) fn write_fixture(pool: &'a PgPool, run: RunFence, server: Uuid, name: &str) -> Self {
        Self::fixture_of(pool, run, server, name, ToolKind::Write)
    }

    pub(crate) fn with_connector(mut self, server: &LiveExternalServer, connect: Connect) -> Self {
        for tool in self.tools.values_mut() {
            tool.url.clone_from(&server.url);
            tool.connection = connection(server);
            tool.generation = server.grant_generation;
        }
        self.connect = connect;
        self
    }

    fn fixture_of(
        pool: &'a PgPool,
        run: RunFence,
        server: Uuid,
        name: &str,
        kind: ToolKind,
    ) -> Self {
        let definition = serde_json::from_value(serde_json::json!({
            "description": "Search", "inputSchema": {"type": "object"},
            "readOnly": kind != ToolKind::Write,
        }))
        .unwrap_or_else(|_| unreachable!());
        Self {
            pool,
            run,
            deadline: Some(Instant::now() + Duration::from_secs(15)),
            timeout: Duration::from_secs(15),
            limits: HashMap::from([(server, Arc::new(ExternalLimit::new(1)))]),
            cooldowns: Mutex::default(),
            attached: Vec::new(),
            lists: Arc::default(),
            unavailable: BTreeMap::new(),
            failures: Mutex::default(),
            tools: HashMap::from([(
                name.to_owned(),
                ExternalTool {
                    server,
                    server_name: "docs".into(),
                    connection: None,
                    generation: None,
                    url: "https://mcp.example/mcp".into(),
                    original_name: "search".into(),
                    kind,
                    definition,
                },
            )]),
            connect: pinned,
        }
    }
}

#[tokio::test]
async fn shrinking_a_limit_admits_nothing_until_the_old_permits_return() {
    let limit = ExternalLimit::new(2);
    let far = Instant::now() + Duration::from_secs(5);
    let first = limit
        .acquire(far)
        .await
        .unwrap_or_else(|_| panic!("free slot"));
    let second = limit
        .acquire(far)
        .await
        .unwrap_or_else(|_| panic!("free slot"));
    limit.resize(1);
    let soon = || Instant::now() + Duration::from_millis(20);
    drop(first);
    assert!(limit.acquire(soon()).await.is_err());
    drop(second);
    let third = limit.acquire(soon()).await;
    assert!(third.is_ok());
    assert!(limit.acquire(soon()).await.is_err());
    drop(third);
    limit.resize(3);
    let held: Vec<_> = [soon(), soon(), soon()].into_iter().collect();
    let mut permits = Vec::new();
    for deadline in held {
        permits.push(limit.acquire(deadline).await);
    }
    assert!(permits.iter().all(Result::is_ok));
    assert!(limit.acquire(soon()).await.is_err());
}
