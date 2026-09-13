#!/bin/sh
/app/nda-mcp-durable-server &
SERVER_PID=$!
sleep 2
/app/nda-mcp-durable-bench
kill $SERVER_PID
