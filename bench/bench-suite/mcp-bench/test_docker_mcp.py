"""Test MCP server initialization in Docker."""
import subprocess
import json
import sys

server_path = "/app/mcp-bench/server.js"
print(f"Starting MCP server: {server_path}")

proc = subprocess.Popen(
    ["node", server_path],
    stdin=subprocess.PIPE,
    stdout=subprocess.PIPE,
    stderr=subprocess.PIPE,
    text=True,
    bufsize=1,
    cwd="/app/mcp-bench",
)

# Send initialize request
req = json.dumps({
    "jsonrpc": "2.0",
    "id": 1,
    "method": "initialize",
    "params": {
        "protocolVersion": "2024-11-05",
        "capabilities": {},
        "clientInfo": {"name": "test", "version": "1.0"},
    },
}) + "\n"

print(f"Sending: {req.strip()}")
proc.stdin.write(req)
proc.stdin.flush()

# Try to read response
import select
ready, _, _ = select.select([proc.stdout], [], [], 5)
if ready:
    response = proc.stdout.readline()
    print(f"Response: {response.strip()}")
else:
    print("No response after 5s!")
    # Check stderr
    proc.kill()
    _, stderr = proc.communicate(timeout=2)
    print(f"Stderr: {stderr}")
    sys.exit(1)

proc.kill()
proc.wait()
print("Done!")
