//! NMCP MCP Tool Server
//!
//! A server that speaks the NMCP binary protocol over shared memory
//! and calls MCP tools via stdio JSON-RPC. This provides true end-to-end
//! NMCP binary protocol for MCP tool calls with durable execution.

use serde::{Deserialize, Serialize};
use std::io::{BufRead, BufReader, Write};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use velocity_nmcp_protocol::{NmcpDispatch, NmcpFrame, NmcpShmemServer};

// Custom frame type for MCP tool calls
const CALL_MCP_TOOL: u32 = 100;

#[derive(Serialize, Deserialize)]
struct McpToolRequest {
    tool_name: String,
    arguments: serde_json::Value,
}

#[derive(Serialize, Deserialize)]
struct McpToolResponse {
    success: bool,
    result: Option<serde_json::Value>,
    error: Option<String>,
}

struct McpServer {
    process: Child,
}

impl McpServer {
    fn new(server_path: &str) -> Result<Self, String> {
        let process = Command::new("node")
            .arg(server_path)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| format!("Failed to start MCP server: {}", e))?;

        Ok(Self { process })
    }

    fn call_tool(
        &mut self,
        tool_name: &str,
        arguments: &serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        let stdin = self.process.stdin.as_mut().ok_or("No stdin")?;
        let stdout = self.process.stdout.as_mut().ok_or("No stdout")?;

        // Send initialize if first call
        static INITIALIZED: std::sync::atomic::AtomicBool =
            std::sync::atomic::AtomicBool::new(false);
        if !INITIALIZED.load(std::sync::atomic::Ordering::SeqCst) {
            let init_request = serde_json::json!({
                "jsonrpc": "2.0",
                "method": "initialize",
                "params": {
                    "protocolVersion": "2024-11-05",
                    "capabilities": {},
                    "clientInfo": {"name": "nmcp-mcp-server", "version": "1.0.0"}
                },
                "id": 1
            });
            writeln!(stdin, "{}", init_request).map_err(|e| format!("Write error: {}", e))?;

            let mut reader = BufReader::new(&mut *stdout);
            let mut response = String::new();
            reader
                .read_line(&mut response)
                .map_err(|e| format!("Read error: {}", e))?;

            // Send initialized notification
            let initialized_notification = serde_json::json!({
                "jsonrpc": "2.0",
                "method": "notifications/initialized",
                "params": {}
            });
            writeln!(stdin, "{}", initialized_notification)
                .map_err(|e| format!("Write error: {}", e))?;

            INITIALIZED.store(true, std::sync::atomic::Ordering::SeqCst);
        }

        // Call the tool
        let request = serde_json::json!({
            "jsonrpc": "2.0",
            "method": "tools/call",
            "params": {
                "name": tool_name,
                "arguments": arguments
            },
            "id": 2
        });

        writeln!(stdin, "{}", request).map_err(|e| format!("Write error: {}", e))?;

        let mut reader = BufReader::new(stdout);
        let mut response = String::new();
        reader
            .read_line(&mut response)
            .map_err(|e| format!("Read error: {}", e))?;

        let response_json: serde_json::Value =
            serde_json::from_str(&response).map_err(|e| format!("Parse error: {}", e))?;

        Ok(response_json)
    }
}

struct NmcpMcpRouter {
    mcp_server: Arc<Mutex<McpServer>>,
}

impl NmcpMcpRouter {
    fn new(mcp_server: Arc<Mutex<McpServer>>) -> Self {
        Self { mcp_server }
    }
}

impl NmcpDispatch for NmcpMcpRouter {
    fn dispatch(&self, frame: &NmcpFrame) -> NmcpFrame {
        match frame.frame_type {
            CALL_MCP_TOOL => {
                let request: Result<McpToolRequest, _> = serde_json::from_slice(&frame.payload);

                let response = match request {
                    Ok(req) => {
                        let mut server = self.mcp_server.lock().unwrap();
                        match server.call_tool(&req.tool_name, &req.arguments) {
                            Ok(result) => McpToolResponse {
                                success: true,
                                result: Some(result),
                                error: None,
                            },
                            Err(e) => McpToolResponse {
                                success: false,
                                result: None,
                                error: Some(e),
                            },
                        }
                    }
                    Err(e) => McpToolResponse {
                        success: false,
                        result: None,
                        error: Some(format!("Invalid request: {}", e)),
                    },
                };

                let response_bytes = serde_json::to_vec(&response).unwrap_or_default();
                NmcpFrame::new(frame.frame_type, frame.sequence_id, response_bytes)
            }
            _ => {
                let error_response = serde_json::json!({
                    "success": false,
                    "error": format!("Unknown frame type: {}", frame.frame_type)
                });
                let response_bytes = serde_json::to_vec(&error_response).unwrap_or_default();
                NmcpFrame::new(frame.frame_type, frame.sequence_id, response_bytes)
            }
        }
    }
}

fn main() {
    println!("=== NMCP MCP Tool Server ===\n");

    let shmem_path = "/tmp/nmcp-mcp-server.nmcp";
    let mcp_server_path = "c:\\Users\\visse\\OneDrive\\Documents\\Velocity-workflow\\bench\\bench-suite\\mcp-bench\\server.js";

    println!("Starting MCP server: {}", mcp_server_path);
    let mcp_server = match McpServer::new(mcp_server_path) {
        Ok(s) => Arc::new(Mutex::new(s)),
        Err(e) => {
            eprintln!("Failed to start MCP server: {}", e);
            std::process::exit(1);
        }
    };

    println!("Creating NMCP router...");
    let router = Arc::new(NmcpMcpRouter::new(mcp_server));

    println!("Starting NMCP shmem server at: {}", shmem_path);
    let server = NmcpShmemServer::new(router, shmem_path.to_string());

    println!("\nNMCP MCP Server ready!");
    println!("  Shmem path: {}", shmem_path);
    println!("  Frame type: CALL_MCP_TOOL ({})", CALL_MCP_TOOL);
    println!("\nWaiting for connections...\n");

    server.run();
}
