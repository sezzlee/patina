use std::{
    convert::Infallible,
    sync::{Arc, Mutex},
};

use http_body_util::{BodyExt as _, Full};
use hyper::{
    Request, Response, StatusCode,
    body::{Bytes, Incoming},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use serde_json::Value;
use tokio::{net::TcpListener, task::JoinHandle};

pub(crate) struct Reply {
    pub(crate) status: StatusCode,
    pub(crate) content_type: &'static str,
    pub(crate) body: String,
    pub(crate) retry_after: Option<&'static str>,
}

impl Reply {
    pub(crate) fn json(status: StatusCode, body: &Value) -> Self {
        Self {
            status,
            content_type: "application/json",
            body: body.to_string(),
            retry_after: None,
        }
    }

    pub(crate) fn sse(chunks: &[Value]) -> Self {
        let body = chunks
            .iter()
            .map(|chunk| ["data: ", &chunk.to_string(), "\n\n"].concat())
            .collect();
        Self {
            status: StatusCode::OK,
            content_type: "text/event-stream",
            body,
            retry_after: None,
        }
    }
}

#[derive(Clone)]
pub(crate) struct Seen {
    pub(crate) path: String,
    pub(crate) authorization: String,
    pub(crate) user_agent: String,
    pub(crate) beta: String,
    pub(crate) body: Value,
}

pub(crate) struct Server {
    pub(crate) base: String,
    seen: Arc<Mutex<Vec<Seen>>>,
    task: JoinHandle<()>,
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Server {
    pub(crate) async fn start(reply: impl Fn(&str) -> Reply + Send + Sync + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let seen = Arc::new(Mutex::new(Vec::new()));
        let reply = Arc::new(reply);
        let task = tokio::spawn({
            let seen = Arc::clone(&seen);
            async move {
                while let Ok((socket, _)) = listener.accept().await {
                    let (reply, seen) = (Arc::clone(&reply), Arc::clone(&seen));
                    tokio::spawn(async move {
                        let service = service_fn(move |request: Request<Incoming>| {
                            let (reply, seen) = (Arc::clone(&reply), Arc::clone(&seen));
                            async move {
                                let (parts, body) = request.into_parts();
                                let body = body.collect().await.unwrap().to_bytes();
                                let header = |name: &str| {
                                    parts.headers.get(name).map_or_else(String::new, |value| {
                                        value.to_str().unwrap().to_owned()
                                    })
                                };
                                let path = parts.uri.path_and_query().unwrap().to_string();
                                seen.lock().unwrap().push(Seen {
                                    path: path.clone(),
                                    authorization: header("authorization"),
                                    user_agent: header("user-agent"),
                                    beta: header("anthropic-beta"),
                                    body: serde_json::from_slice(&body).unwrap_or(Value::Null),
                                });
                                let reply = reply(&path);
                                let mut response = Response::builder()
                                    .status(reply.status)
                                    .header("content-type", reply.content_type);
                                if let Some(retry_after) = reply.retry_after {
                                    response = response.header("retry-after", retry_after);
                                }
                                Ok::<_, Infallible>(
                                    response.body(Full::new(Bytes::from(reply.body))).unwrap(),
                                )
                            }
                        });
                        let _ = http1::Builder::new()
                            .serve_connection(TokioIo::new(socket), service)
                            .await;
                    });
                }
            }
        });
        Self { base, seen, task }
    }

    pub(crate) fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }
}
