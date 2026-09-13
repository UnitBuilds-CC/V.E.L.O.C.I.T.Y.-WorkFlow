#!/usr/bin/env python3
import subprocess
import sys

p = subprocess.Popen(
    ['node', '/app/mcp-bench/server.js'],
    stdin=subprocess.PIPE,
    stdout=subprocess.PIPE,
    stderr=subprocess.PIPE,
    text=True,
    cwd='/app/mcp-bench'
)

# Send initialize request
p.stdin.write('{"jsonrpc":"2.0","method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"test","version":"1.0"}},"id":1}\n')
p.stdin.flush()

# Read response
stdout_line = p.stdout.readline()
stderr_line = p.stderr.readline()

print(f"stdout: {stdout_line}")
print(f"stderr: {stderr_line}")

p.kill()
