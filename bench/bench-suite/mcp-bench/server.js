/**
 * Standard JSON-RPC MCP Server for Durable Execution Benchmark
 *
 * Implements the Model Context Protocol over stdio using the official SDK.
 * Exposes benchmark tools with minimal work to isolate engine overhead.
 *
 * Tools:
 *   - bench_echo:      Returns input unchanged (zero work)
 *   - bench_transform:  Lightweight JSON transform (minimal work)
 *   - bench_validate:  Schema validation pass (light CPU work)
 *   - bench_compose:    Multi-field composition (moderate work)
 */

import { Server } from "@modelcontextprotocol/sdk/server/index.js";
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import {
  CallToolRequestSchema,
  ListToolsRequestSchema,
} from "@modelcontextprotocol/sdk/types.js";

const server = new Server(
  { name: "mcp-bench-server", version: "1.0.0" },
  { capabilities: { tools: {} } }
);

// ─── Tool Definitions ────────────────────────────────────────────────────────

server.setRequestHandler(ListToolsRequestSchema, async () => ({
  tools: [
    {
      name: "bench_echo",
      description:
        "Echo benchmark tool. Returns input unchanged. Measures pure round-trip overhead with zero application work.",
      inputSchema: {
        type: "object",
        properties: {
          message: { type: "string", description: "Message to echo back" },
        },
        required: ["message"],
      },
    },
    {
      name: "bench_transform",
      description:
        "Transform benchmark tool. Performs a lightweight JSON transform. Measures overhead with minimal CPU work.",
      inputSchema: {
        type: "object",
        properties: {
          items: {
            type: "array",
            items: { type: "string" },
            description: "Array of strings to transform",
          },
        },
        required: ["items"],
      },
    },
    {
      name: "bench_validate",
      description:
        "Validation benchmark tool. Validates a JSON object against expected schema. Measures overhead with light CPU work.",
      inputSchema: {
        type: "object",
        properties: {
          data: { type: "object", description: "Object to validate" },
          expectedKeys: {
            type: "array",
            items: { type: "string" },
            description: "Expected keys to check",
          },
        },
        required: ["data", "expectedKeys"],
      },
    },
    {
      name: "bench_compose",
      description:
        "Composition benchmark tool. Composes multiple fields into a structured result. Measures overhead with moderate work.",
      inputSchema: {
        type: "object",
        properties: {
          fields: {
            type: "object",
            description: "Key-value pairs to compose",
            additionalProperties: { type: "string" },
          },
          template: {
            type: "string",
            description: "Template pattern (e.g., '{key1}-{key2}')",
          },
        },
        required: ["fields", "template"],
      },
    },
    {
      name: "bench_db_query",
      description:
        "Simulates a database query with realistic latency and result set generation. Models SELECT queries with configurable row count.",
      inputSchema: {
        type: "object",
        properties: {
          query: { type: "string", description: "SQL-like query string" },
          rowCount: { type: "number", description: "Number of result rows to generate (default 10)" },
          delayMs: { type: "number", description: "Simulated I/O latency in ms (default 5)" },
        },
        required: ["query"],
      },
    },
    {
      name: "bench_api_call",
      description:
        "Simulates an external HTTP API call with realistic latency and response payload. Models REST API integrations.",
      inputSchema: {
        type: "object",
        properties: {
          endpoint: { type: "string", description: "API endpoint path" },
          method: { type: "string", description: "HTTP method (GET/POST/PUT)" },
          body: { type: "object", description: "Request body payload" },
          delayMs: { type: "number", description: "Simulated network latency in ms (default 10)" },
        },
        required: ["endpoint"],
      },
    },
    {
      name: "bench_file_process",
      description:
        "Simulates file/document processing with realistic payload sizes. Models document parsing, validation, and transformation.",
      inputSchema: {
        type: "object",
        properties: {
          content: { type: "string", description: "File content to process" },
          format: { type: "string", description: "File format (json/csv/xml)" },
          delayMs: { type: "number", description: "Simulated I/O latency in ms (default 3)" },
        },
        required: ["content", "format"],
      },
    },
  ],
}));

// ─── Tool Implementations ────────────────────────────────────────────────────

server.setRequestHandler(CallToolRequestSchema, async (request) => {
  const { name, arguments: args } = request.params;

  switch (name) {
    case "bench_echo": {
      // Zero work — pure round-trip
      return {
        content: [{ type: "text", text: args.message }],
      };
    }

    case "bench_transform": {
      // Light transform — map each item to { original, upper, length }
      const items = args.items;
      const transformed = items.map((item) => ({
        original: item,
        upper: item.toUpperCase(),
        length: item.length,
        hash: simpleHash(item),
      }));
      return {
        content: [{ type: "text", text: JSON.stringify(transformed) }],
      };
    }

    case "bench_validate": {
      // Light validation — check expected keys exist and have non-null values
      const data = args.data;
      const expectedKeys = args.expectedKeys;
      const missing = expectedKeys.filter((k) => !(k in data));
      const nulls = expectedKeys.filter((k) => data[k] === null || data[k] === undefined);
      const valid = missing.length === 0 && nulls.length === 0;
      return {
        content: [
          {
            type: "text",
            text: JSON.stringify({
              valid,
              checked: expectedKeys.length,
              missing,
              nulls,
              timestamp: Date.now(),
            }),
          },
        ],
      };
    }

    case "bench_compose": {
      // Moderate work — template substitution + assembly
      const fields = args.fields;
      const template = args.template;
      let result = template;
      for (const [key, value] of Object.entries(fields)) {
        result = result.replace(`{${key}}`, value);
      }
      // Add a checksum of all field values concatenated
      const checksum = simpleHash(Object.values(fields).join("|"));
      return {
        content: [
          {
            type: "text",
            text: JSON.stringify({
              composed: result,
              fieldCount: Object.keys(fields).length,
              checksum,
            }),
          },
        ],
      };
    }

    case "bench_db_query": {
      // Simulate a database query with realistic latency and result generation
      const query = args.query;
      const rowCount = args.rowCount || 10;
      const delayMs = args.delayMs ?? 5;
      const queryHash = simpleHash(query);

      await new Promise(resolve => setTimeout(resolve, delayMs));

      const rows = [];
      for (let i = 0; i < rowCount; i++) {
        const seed = queryHash + i;
        rows.push({
          id: 1000 + i,
          name: `user_${seed & 0xFFFF}`,
          email: `user${seed & 0xFFFF}@example.com`,
          score: Math.round(((seed * 7919) % 10000) / 100),
          active: (seed & 1) === 1,
          updated_at: new Date(Date.now() - (seed % 86400000)).toISOString(),
        });
      }
      return {
        content: [{
          type: "text",
          text: JSON.stringify({ rows, count: rows.length, query_time_ms: delayMs }),
        }],
      };
    }

    case "bench_api_call": {
      // Simulate an external API call with realistic latency
      const endpoint = args.endpoint;
      const method = args.method || "GET";
      const body = args.body || {};
      const delayMs = args.delayMs ?? 10;

      await new Promise(resolve => setTimeout(resolve, delayMs));

      return {
        content: [{
          type: "text",
          text: JSON.stringify({
            status: 200,
            endpoint,
            method,
            response_time_ms: delayMs,
            body: {
              success: true,
              data: { id: simpleHash(endpoint) & 0xFFFFFF, processed: Object.keys(body).length },
              timestamp: new Date().toISOString(),
            },
          }),
        }],
      };
    }

    case "bench_file_process": {
      // Simulate file/document processing
      const content = args.content;
      const format = args.format || "json";
      const delayMs = args.delayMs ?? 3;

      await new Promise(resolve => setTimeout(resolve, delayMs));

      // Parse based on format
      let parsed;
      try {
        if (format === "json") {
          parsed = JSON.parse(content);
        } else if (format === "csv") {
          parsed = content.split("\n").filter(l => l.trim()).map(l => l.split(","));
        } else {
          parsed = { raw: content.substring(0, 200) };
        }
      } catch {
        parsed = { raw: content.substring(0, 200) };
      }

      const stats = {
        lines: content.split("\n").length,
        chars: content.length,
        words: content.split(/\s+/).filter(w => w).length,
        format,
        processed_at: new Date().toISOString(),
      };
      return {
        content: [{
          type: "text",
          text: JSON.stringify({ stats, parsed_sample: Array.isArray(parsed) ? parsed.slice(0, 3) : parsed }),
        }],
      };
    }

    default:
      return {
        content: [{ type: "text", text: `Unknown tool: ${name}` }],
        isError: true,
      };
  }
});

// ─── Helpers ─────────────────────────────────────────────────────────────────

function simpleHash(str) {
  let hash = 0;
  for (let i = 0; i < str.length; i++) {
    const chr = str.charCodeAt(i);
    hash = (hash << 5) - hash + chr;
    hash |= 0; // Convert to 32-bit integer
  }
  return hash;
}

// ─── Start ───────────────────────────────────────────────────────────────────

async function main() {
  const transport = new StdioServerTransport();
  await server.connect(transport);
  // MCP servers communicate over stdio — no port needed
}

main().catch((err) => {
  console.error("MCP server fatal error:", err);
  process.exit(1);
});
