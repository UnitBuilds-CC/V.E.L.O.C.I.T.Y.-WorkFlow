#!/bin/sh
/app/nda-mcp-server &
SERVER_PID=$!
sleep 2
/app/nda-mcp-bench
kill $SERVER_PID
