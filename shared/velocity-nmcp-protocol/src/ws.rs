//! NMCP WebSocket Server — remote access via WebSocket with NMCP framing.
//!
//! Wraps each WebSocket message in an NMCP frame (16-byte binary header + payload).
//! Generic over the dispatch trait, allowing any flavor's router to handle frames.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::handshake::server::{
    Callback, ErrorResponse, Request, Response,
};
use tokio_tungstenite::tungstenite::http::{header, HeaderValue, StatusCode};
use tokio_tungstenite::tungstenite::Message;

use crate::frame::{NmcpDispatch, NmcpFrame};

/// Constant-time byte comparison for credential checks.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for i in 0..a.len() {
        diff |= a[i] ^ b[i];
    }
    diff == 0
}

/// WebSocket handshake callback enforcing API-key auth.
///
/// With an empty token list every handshake is accepted (development mode).
/// Otherwise the client must present `Authorization: Bearer <key>` or
/// `X-API-Key: <key>` matching one of the configured tokens; mismatches are
/// rejected with HTTP 401 before the WebSocket session is established.
struct AuthCallback {
    tokens: Arc<Vec<String>>,
}

impl Callback for AuthCallback {
    fn on_request(self, request: &Request, response: Response) -> Result<Response, ErrorResponse> {
        if self.tokens.is_empty() {
            return Ok(response);
        }
        let matches = |candidate: &str| {
            self.tokens
                .iter()
                .any(|k| constant_time_eq(candidate.as_bytes(), k.as_bytes()))
        };
        let authorized = request
            .headers()
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| {
                v.strip_prefix("Bearer ")
                    .or_else(|| v.strip_prefix("bearer "))
            })
            .map(|t| matches(t))
            .unwrap_or(false)
            || request
                .headers()
                .get("x-api-key")
                .and_then(|v| v.to_str().ok())
                .map(|t| matches(t))
                .unwrap_or(false);

        if authorized {
            Ok(response)
        } else {
            tracing::warn!(
                target: "velocity_audit",
                event = "nmcp_ws_auth_denied",
                remote = %request.uri(),
                "NMCP WebSocket handshake rejected: missing or invalid API key"
            );
            let mut resp =
                ErrorResponse::new(Some("unauthorized: valid API key required".to_string()));
            *resp.status_mut() = StatusCode::UNAUTHORIZED;
            Err(resp)
        }
    }
}

// ─── WebSocket Server ────────────────────────────────────────────────────────

/// NMCP WebSocket Server — accepts remote connections and dispatches NMCP frames.
///
/// Generic over the dispatch trait, allowing any flavor's router to handle frames.
/// Supports optional TLS via `tokio-rustls` — when configured, TCP streams are
/// wrapped with TLS before the WebSocket handshake.
pub struct NmcpWebSocketServer<D: NmcpDispatch> {
    router: Arc<D>,
    listen_addr: String,
    max_connections: usize,
    running: AtomicBool,
    active_connections: AtomicUsize,
    tls_acceptor: Option<tokio_rustls::TlsAcceptor>,
    auth_tokens: Arc<Vec<String>>,
}

impl<D: NmcpDispatch> NmcpWebSocketServer<D> {
    /// Create a new WebSocket server.
    pub fn new(router: Arc<D>, listen_addr: String) -> Self {
        Self {
            router,
            listen_addr,
            max_connections: 64,
            running: AtomicBool::new(true),
            active_connections: AtomicUsize::new(0),
            tls_acceptor: None,
            auth_tokens: Arc::new(Vec::new()),
        }
    }

    /// Set maximum concurrent connections.
    pub fn with_max_connections(mut self, max: usize) -> Self {
        self.max_connections = max;
        self
    }

    /// Enable TLS with the given acceptor.
    pub fn with_tls(mut self, acceptor: tokio_rustls::TlsAcceptor) -> Self {
        self.tls_acceptor = Some(acceptor);
        self
    }

    /// Require one of these API keys on the WebSocket handshake.
    /// Empty list (default) leaves the data plane open (development mode).
    pub fn with_auth_tokens(mut self, tokens: Vec<String>) -> Self {
        self.auth_tokens = Arc::new(tokens);
        self
    }

    /// Shut down the server.
    pub fn shutdown(&self) {
        self.running.store(false, Ordering::Relaxed);
    }

    /// Get the number of active connections.
    pub fn active_connections(&self) -> usize {
        self.active_connections.load(Ordering::Relaxed)
    }

    /// Run the WebSocket server.
    pub async fn run(&self) -> Result<(), String> {
        let listener = TcpListener::bind(&self.listen_addr)
            .await
            .map_err(|e| format!("WebSocket bind failed: {}", e))?;

        if let Ok(addr) = listener.local_addr() {
            let scheme = if self.tls_acceptor.is_some() {
                "wss"
            } else {
                "ws"
            };
            println!("  NMCP WebSocket: {}://{}", scheme, addr);
        }

        while self.running.load(Ordering::Relaxed) {
            let accept_result = tokio::select! {
                result = listener.accept() => result,
                _ = tokio::time::sleep(tokio::time::Duration::from_millis(100)) => continue,
            };

            let (stream, _peer_addr) = match accept_result {
                Ok(s) => s,
                Err(_) => continue,
            };

            // Check connection limit
            if self.active_connections.load(Ordering::Relaxed) >= self.max_connections {
                drop(stream);
                continue;
            }

            self.active_connections.fetch_add(1, Ordering::Relaxed);

            let router = self.router.clone();
            let active = &self.active_connections as *const AtomicUsize;
            // Safety: we only read the counter, and the server owns it
            let active_count = unsafe { &*active };
            let tls = self.tls_acceptor.clone();
            let tokens = self.auth_tokens.clone();

            tokio::spawn(async move {
                // Optionally wrap with TLS before WebSocket handshake
                if let Some(acceptor) = tls {
                    match acceptor.accept(stream).await {
                        Ok(tls_stream) => {
                            let cb = AuthCallback { tokens };
                            match tokio_tungstenite::accept_hdr_async(tls_stream, cb).await {
                                Ok(ws_stream) => handle_ws_messages(ws_stream, &router).await,
                                Err(_) => {}
                            }
                        }
                        Err(_) => {}
                    }
                } else {
                    let cb = AuthCallback { tokens };
                    match tokio_tungstenite::accept_hdr_async(stream, cb).await {
                        Ok(ws_stream) => handle_ws_messages(ws_stream, &router).await,
                        Err(_) => {}
                    }
                }
                active_count.fetch_sub(1, Ordering::Relaxed);
            });
        }

        Ok(())
    }
}

/// Handle WebSocket messages on an established connection.
///
/// Generic over the stream type — works with both plain TCP and TLS streams.
async fn handle_ws_messages<S>(ws_stream: S, router: &Arc<impl NmcpDispatch>)
where
    S: futures_util::Stream<Item = Result<Message, tokio_tungstenite::tungstenite::Error>>
        + futures_util::Sink<Message, Error = tokio_tungstenite::tungstenite::Error>
        + Unpin,
{
    let (mut writer, mut reader) = ws_stream.split();

    while let Some(Ok(msg)) = reader.next().await {
        match msg {
            Message::Binary(data) => {
                let request = match NmcpFrame::from_bytes(&data) {
                    Some(f) => f,
                    None => {
                        let err = NmcpFrame::error_response(0, 400, "invalid NMCP frame");
                        let _ = writer.send(Message::Binary(err.to_bytes())).await;
                        continue;
                    }
                };
                let response = router.dispatch(&request);
                let _ = writer.send(Message::Binary(response.to_bytes())).await;
            }
            Message::Text(text) => {
                let payload = text.into_bytes();
                let request = NmcpFrame::new(0, 0, payload);
                let response = router.dispatch(&request);
                let _ = writer.send(Message::Binary(response.to_bytes())).await;
            }
            Message::Close(_) => break,
            _ => {} // Ping/Pong handled by tungstenite
        }
    }
}

// ─── WebSocket Client ────────────────────────────────────────────────────────

/// NMCP WebSocket Client — connects to a remote NMCP WebSocket server.
pub struct NmcpWebSocketClient {
    ws_url: String,
    next_seq: std::sync::atomic::AtomicU32,
    auth_token: Option<String>,
}

impl NmcpWebSocketClient {
    /// Create a new WebSocket client.
    pub fn new(ws_url: String) -> Self {
        Self {
            ws_url,
            next_seq: std::sync::atomic::AtomicU32::new(1),
            auth_token: None,
        }
    }

    /// Create a client that presents `Authorization: Bearer <token>` on the
    /// WebSocket handshake for servers with API-key auth enabled.
    pub fn new_with_auth(ws_url: String, auth_token: String) -> Self {
        Self {
            ws_url,
            next_seq: std::sync::atomic::AtomicU32::new(1),
            auth_token: Some(auth_token),
        }
    }

    /// Send a request and receive a response.
    pub async fn call(&self, frame_type: u32, payload: Vec<u8>) -> Result<NmcpFrame, String> {
        let seq = self.next_seq.fetch_add(1, Ordering::Relaxed);
        let request_frame = NmcpFrame::new(frame_type, seq, payload);

        use tokio_tungstenite::tungstenite::client::IntoClientRequest;
        let mut request = self
            .ws_url
            .clone()
            .into_client_request()
            .map_err(|e| format!("invalid WebSocket URL: {}", e))?;
        if let Some(token) = &self.auth_token {
            let value = HeaderValue::from_str(&format!("Bearer {}", token))
                .map_err(|_| "invalid auth token".to_string())?;
            request.headers_mut().insert(header::AUTHORIZATION, value);
        }

        let (mut ws, _) = tokio_tungstenite::connect_async(request)
            .await
            .map_err(|e| format!("WebSocket connect failed: {}", e))?;

        ws.send(Message::Binary(request_frame.to_bytes()))
            .await
            .map_err(|e| format!("send failed: {}", e))?;

        while let Some(Ok(msg)) = ws.next().await {
            if let Message::Binary(data) = msg {
                return NmcpFrame::from_bytes(&data)
                    .ok_or_else(|| "invalid response frame".to_string());
            }
        }

        Err("connection closed before response".to_string())
    }
}

// ─── Tests ──────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    /// Router that echoes the frame payload back.
    struct EchoRouter;
    impl NmcpDispatch for EchoRouter {
        fn dispatch(&self, frame: &NmcpFrame) -> NmcpFrame {
            NmcpFrame::new(frame.frame_type, frame.sequence_id, frame.payload.clone())
        }
    }

    fn free_port() -> u16 {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    }

    async fn start_server(tokens: Vec<String>) -> String {
        let port = free_port();
        let server = NmcpWebSocketServer::new(Arc::new(EchoRouter), format!("127.0.0.1:{port}"))
            .with_auth_tokens(tokens);
        tokio::spawn(async move {
            let _ = server.run().await;
        });
        // Wait until the server is accepting TCP connections.
        for _ in 0..50 {
            if tokio::net::TcpStream::connect(("127.0.0.1", port))
                .await
                .is_ok()
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        format!("ws://127.0.0.1:{port}")
    }

    #[tokio::test]
    async fn test_ws_open_when_no_tokens_configured() {
        let url = start_server(vec![]).await;
        let client = NmcpWebSocketClient::new(url);
        let resp = client.call(1, b"hello".to_vec()).await.unwrap();
        assert_eq!(resp.payload, b"hello");
    }

    #[tokio::test]
    async fn test_ws_auth_rejects_missing_and_wrong_key() {
        let url = start_server(vec!["secret-key".to_string()]).await;
        let anon = NmcpWebSocketClient::new(url.clone());
        assert!(anon.call(1, b"x".to_vec()).await.is_err());
        let wrong = NmcpWebSocketClient::new_with_auth(url, "wrong-key".to_string());
        assert!(wrong.call(1, b"x".to_vec()).await.is_err());
    }

    #[tokio::test]
    async fn test_ws_auth_accepts_correct_key() {
        let url = start_server(vec!["secret-key".to_string()]).await;
        let client = NmcpWebSocketClient::new_with_auth(url, "secret-key".to_string());
        let resp = client.call(1, b"authed".to_vec()).await.unwrap();
        assert_eq!(resp.payload, b"authed");
    }
}
