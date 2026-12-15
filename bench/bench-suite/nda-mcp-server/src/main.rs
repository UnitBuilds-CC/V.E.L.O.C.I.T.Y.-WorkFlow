//! NDA-based MCP Tool Server (NO Durability)
//!
//! A pure Rust MCP server that executes tools using NDA binary format.
//! Zero-deserialization tax - tools execute directly in Rust with binary data.
//! No WAL, no workflow engine - just raw tool execution.

use std::sync::Arc;
use velocity_nmcp_protocol::{NmcpDispatch, NmcpFrame, NmcpShmemServer};

// Frame types
const NDA_TOOL_CALL: u32 = 200;

/// NDA-based tool request (binary format, no JSON)
#[repr(C)]
#[derive(Debug, Clone, Copy)]
struct NdaToolRequest {
    tool_id: u32,
    arg_count: u32,
    payload_offset: u32,
    payload_len: u32,
}

/// NDA-based tool response (binary format, no JSON)
#[repr(C)]
#[derive(Debug, Clone, Copy)]
struct NdaToolResponse {
    success: u32,
    result_offset: u32,
    result_len: u32,
}

/// Tool registry (pure Rust implementations)
struct NdaToolRegistry;

impl NdaToolRegistry {
    fn execute_tool(tool_id: u32, payload: &[u8]) -> Vec<u8> {
        match tool_id {
            0 => Self::tool_echo(payload),
            1 => Self::tool_db_query(payload),
            2 => Self::tool_api_call(payload),
            _ => Self::tool_error("Unknown tool ID"),
        }
    }

    fn tool_echo(payload: &[u8]) -> Vec<u8> {
        payload.to_vec()
    }

    fn tool_db_query(payload: &[u8]) -> Vec<u8> {
        if payload.len() < 8 {
            return Self::tool_error("Invalid payload");
        }
        let query_len =
            u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]) as usize;
        if payload.len() < 4 + query_len + 4 {
            return Self::tool_error("Invalid payload length");
        }
        let row_count = u32::from_le_bytes([
            payload[4 + query_len],
            payload[4 + query_len + 1],
            payload[4 + query_len + 2],
            payload[4 + query_len + 3],
        ]);

        // Simulate query execution (5ms delay)
        std::thread::sleep(std::time::Duration::from_millis(5));

        let mut result = Vec::with_capacity(4 + row_count as usize * 32);
        result.extend_from_slice(&row_count.to_le_bytes());
        for i in 0..row_count {
            result.extend_from_slice(&i.to_le_bytes());
            let name = format!("user_{}", i);
            let mut name_bytes = [0u8; 16];
            name_bytes[..name.len().min(16)].copy_from_slice(name.as_bytes());
            result.extend_from_slice(&name_bytes);
            result.extend_from_slice(&(i as u64 * 100).to_le_bytes());
            result.extend_from_slice(&(1700000000u64 + i as u64).to_le_bytes());
        }
        result
    }

    fn tool_api_call(payload: &[u8]) -> Vec<u8> {
        if payload.len() < 5 {
            return Self::tool_error("Invalid payload");
        }
        let url_len = u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]) as usize;
        if payload.len() < 4 + url_len {
            return Self::tool_error("Invalid payload length");
        }

        // Simulate API call (10ms delay)
        std::thread::sleep(std::time::Duration::from_millis(10));

        let mut result = Vec::with_capacity(128);
        result.extend_from_slice(&200u32.to_le_bytes());
        result.extend_from_slice(&42u32.to_le_bytes());
        result.extend_from_slice(&1700000000u64.to_le_bytes());
        result
    }

    fn tool_error(msg: &str) -> Vec<u8> {
        let mut result = Vec::with_capacity(4 + msg.len());
        result.extend_from_slice(&0u32.to_le_bytes());
        result.extend_from_slice(msg.as_bytes());
        result
    }
}

/// NMCP dispatcher (NO durability)
struct NdaMcpRouter;

impl NmcpDispatch for NdaMcpRouter {
    fn dispatch(&self, frame: &NmcpFrame) -> NmcpFrame {
        match frame.frame_type {
            NDA_TOOL_CALL => {
                if frame.payload.len() < std::mem::size_of::<NdaToolRequest>() {
                    return self.error_response(frame);
                }

                let req: NdaToolRequest =
                    unsafe { std::ptr::read(frame.payload.as_ptr() as *const NdaToolRequest) };

                let payload_start = req.payload_offset as usize;
                let payload_end = payload_start + req.payload_len as usize;
                let tool_payload = if payload_end <= frame.payload.len() {
                    &frame.payload[payload_start..payload_end]
                } else {
                    &[]
                };

                // Execute tool (pure Rust, zero-deserialization)
                let result = NdaToolRegistry::execute_tool(req.tool_id, tool_payload);

                // Build NDA response
                let resp = NdaToolResponse {
                    success: 1,
                    result_offset: std::mem::size_of::<NdaToolResponse>() as u32,
                    result_len: result.len() as u32,
                };

                let mut response_bytes =
                    Vec::with_capacity(std::mem::size_of::<NdaToolResponse>() + result.len());
                let resp_bytes = unsafe {
                    std::slice::from_raw_parts(
                        &resp as *const NdaToolResponse as *const u8,
                        std::mem::size_of::<NdaToolResponse>(),
                    )
                };
                response_bytes.extend_from_slice(resp_bytes);
                response_bytes.extend_from_slice(&result);

                NmcpFrame::new(frame.frame_type, frame.sequence_id, response_bytes)
            }
            _ => self.error_response(frame),
        }
    }
}

impl NdaMcpRouter {
    fn error_response(&self, frame: &NmcpFrame) -> NmcpFrame {
        let error_resp = NdaToolResponse {
            success: 0,
            result_offset: 0,
            result_len: 0,
        };
        let error_bytes = unsafe {
            std::slice::from_raw_parts(
                &error_resp as *const NdaToolResponse as *const u8,
                std::mem::size_of::<NdaToolResponse>(),
            )
        }
        .to_vec();
        NmcpFrame::new(frame.frame_type, frame.sequence_id, error_bytes)
    }
}

fn main() {
    println!("=== NDA-based MCP Tool Server (NO Durability) ===\n");
    println!("Pure Rust MCP server with NDA binary format");
    println!("Zero-deserialization tool execution\n");

    let shmem_path = "/dev/shm/nda-mcp-server.nmcp";

    println!("Starting NMCP shmem server at: {}", shmem_path);
    let router = Arc::new(NdaMcpRouter);
    let server = NmcpShmemServer::new(router, shmem_path.to_string());

    println!("\nNDA MCP Server ready!");
    println!("  Shmem path: {}", shmem_path);
    println!("  Frame type: NDA_TOOL_CALL ({})", NDA_TOOL_CALL);
    println!("  Durability: None (raw tool execution)");
    println!("  Tools:");
    println!("    - tool_echo (ID: 0) - Zero-copy echo");
    println!("    - tool_db_query (ID: 1) - Simulated DB query (5ms)");
    println!("    - tool_api_call (ID: 2) - Simulated API call (10ms)");
    println!("\nWaiting for connections...\n");

    server.run();
}
