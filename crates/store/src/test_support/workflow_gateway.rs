use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

pub struct Gateway {
    pub url: String,
    pub digest: String,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Gateway {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Gateway {
    pub async fn start() -> Result<Self> {
        let ip = if let Ok(address) = std::env::var("TEST_GATEWAY_BIND_IP") {
            address.parse()?
        } else {
            let route = std::net::UdpSocket::bind("0.0.0.0:0")?;
            route.connect("10.0.0.1:9")?;
            route.local_addr()?.ip()
        };
        let listener = TcpListener::bind((ip, 0)).await?;
        let url = format!("http://{}/mcp", listener.local_addr()?);
        let tool = serde_json::from_value(
            json!({"sourceId":"orders","connectionId":"one","authorizationRevision":"1","name":"cancel_order","effect":"write","description":"Cancel","inputSchema":{"type":"object"}}),
        )?;
        let digest = patina_contracts::v1::gateway_catalog_digest(&[tool])?;
        let reply = digest.clone();
        let task = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let digest = reply.clone();
                tokio::spawn(async move {
                    let _ = serve(socket, &digest).await;
                });
            }
        });
        Ok(Self { url, digest, task })
    }
}

async fn serve(socket: TcpStream, digest: &str) -> Result<()> {
    let mut io = BufReader::new(socket);
    let mut len = 0;
    loop {
        let mut line = String::new();
        if io.read_line(&mut line).await? == 0 {
            return Ok(());
        }
        if line.trim().is_empty() {
            break;
        }
        if let Some(n) = line.to_ascii_lowercase().strip_prefix("content-length:") {
            len = n.trim().parse::<usize>()?.min(65_536);
        }
    }
    let mut bytes = vec![0; len];
    io.read_exact(&mut bytes).await?;
    let request: Value = serde_json::from_slice(&bytes)?;
    let result = match request["method"].as_str() {
        Some("initialize") => {
            json!({"protocolVersion":"2025-11-25","capabilities":{"tools":{}},"serverInfo":{"name":"orders","version":"1"}})
        }
        Some("tools/list") => {
            let meta = &request["params"]["_meta"]["patina/gateway"];
            let confirm = meta["confirmOnly"] == true;
            let tools = if confirm {
                json!([])
            } else {
                json!([{"name":"cancel_order","description":"Cancel","inputSchema":{"type":"object"},
                "_meta":{"patina/gateway":{"sourceId":"orders","connectionId":"one","authorizationRevision":"1","effect":"write"}}}])
            };
            json!({"tools":tools,"_meta":{"patina/gateway":{"catalogDigest":digest,"confirmed":confirm}}})
        }
        _ => {
            io.write_all(
                b"HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            )
            .await?;
            return Ok(());
        }
    };
    let body = json!({"jsonrpc":"2.0","id":request["id"],"result":result}).to_string();
    io.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await?;
    Ok(())
}
