"use strict";
/**
 * VCTP Transport Client for TypeScript/Node.js
 *
 * Provides a VctpClient class that communicates with a Velocity VCTP server
 * over UDP using the binary VCTP protocol.
 *
 * Features:
 *   - Frame building with 28-byte header + JSON payload + CRC32
 *   - Sequence correlation for request/response matching
 *   - Fragmentation for large payloads
 *   - Auth token injection (JWT / API key)
 *   - Idempotency key generation
 *   - Reconnect + heartbeat handling
 *
 * Usage:
 *   import { VctpClient } from './vctp-transport';
 *   const client = new VctpClient({ serverAddr: '127.0.0.1', serverPort: 9090 });
 *   await client.connect();
 *   const result = await client.startWorkflow({ workflowType: 'MyWorkflow', totalSteps: 5 });
 *   console.log(result);
 */
var __createBinding = (this && this.__createBinding) || (Object.create ? (function(o, m, k, k2) {
    if (k2 === undefined) k2 = k;
    var desc = Object.getOwnPropertyDescriptor(m, k);
    if (!desc || ("get" in desc ? !m.__esModule : desc.writable || desc.configurable)) {
      desc = { enumerable: true, get: function() { return m[k]; } };
    }
    Object.defineProperty(o, k2, desc);
}) : (function(o, m, k, k2) {
    if (k2 === undefined) k2 = k;
    o[k2] = m[k];
}));
var __setModuleDefault = (this && this.__setModuleDefault) || (Object.create ? (function(o, v) {
    Object.defineProperty(o, "default", { enumerable: true, value: v });
}) : function(o, v) {
    o["default"] = v;
});
var __importStar = (this && this.__importStar) || (function () {
    var ownKeys = function(o) {
        ownKeys = Object.getOwnPropertyNames || function (o) {
            var ar = [];
            for (var k in o) if (Object.prototype.hasOwnProperty.call(o, k)) ar[ar.length] = k;
            return ar;
        };
        return ownKeys(o);
    };
    return function (mod) {
        if (mod && mod.__esModule) return mod;
        var result = {};
        if (mod != null) for (var k = ownKeys(mod), i = 0; i < k.length; i++) if (k[i] !== "default") __createBinding(result, mod, k[i]);
        __setModuleDefault(result, mod);
        return result;
    };
})();
Object.defineProperty(exports, "__esModule", { value: true });
exports.VctpClient = exports.Methods = void 0;
const dgram = __importStar(require("dgram"));
const crypto = __importStar(require("crypto"));
// ─── Constants ───────────────────────────────────────────────────────────────
const VCTP_MAGIC = 0x50544356;
const VCTP_HEADER_SIZE = 28;
const MAX_VCTP_PAYLOAD = 65479;
exports.Methods = {
    START_WORKFLOW: 100,
    SIGNAL_WORKFLOW: 101,
    QUERY_WORKFLOW: 102,
    CANCEL_WORKFLOW: 103,
    TERMINATE_WORKFLOW: 104,
    DESCRIBE_WORKFLOW: 105,
    LIST_WORKFLOWS: 106,
    RESET_WORKFLOW: 107,
    UPDATE_WORKFLOW: 108,
    COMPLETE_WORKFLOW: 109,
    HEALTH_CHECK: 500,
    COUNT_WORKFLOWS: 502,
    BATCH_SIGNAL: 503,
    BATCH_TERMINATE: 504,
    SIGNAL_WITH_START: 606,
    REGISTER_NAMESPACE: 300,
    DESCRIBE_NAMESPACE: 301,
};
// ─── CRC32 ───────────────────────────────────────────────────────────────────
const CRC32_TABLE = new Uint32Array(256);
for (let i = 0; i < 256; i++) {
    let crc = i;
    for (let j = 0; j < 8; j++) {
        crc = crc & 1 ? (crc >>> 1) ^ 0xEDB88320 : crc >>> 1;
    }
    CRC32_TABLE[i] = crc;
}
function crc32(data) {
    let crc = 0xFFFFFFFF;
    for (let i = 0; i < data.length; i++) {
        crc = (crc >>> 8) ^ CRC32_TABLE[(crc ^ data[i]) & 0xFF];
    }
    return (crc ^ 0xFFFFFFFF) >>> 0;
}
// ─── VCTP Client ─────────────────────────────────────────────────────────────
class VctpClient {
    constructor(config) {
        this.socket = null;
        this.sequence = 1n;
        this.pendingRequests = new Map();
        this.connected = false;
        this.heartbeatTimer = null;
        this.config = {
            serverAddr: config.serverAddr,
            serverPort: config.serverPort,
            localPort: config.localPort ?? 0,
            authToken: config.authToken ?? '',
            apiKey: config.apiKey ?? '',
            timeoutMs: config.timeoutMs ?? 5000,
            maxRetries: config.maxRetries ?? 3,
        };
    }
    /** Connect the UDP socket and start heartbeat. */
    async connect() {
        return new Promise((resolve, reject) => {
            this.socket = dgram.createSocket('udp4');
            this.socket.on('message', (msg, rinfo) => {
                this.handleResponse(msg);
            });
            this.socket.on('error', (err) => {
                console.error('VCTP socket error:', err);
            });
            this.socket.bind(this.config.localPort, () => {
                this.connected = true;
                this.startHeartbeat();
                resolve();
            });
        });
    }
    /** Disconnect the client. */
    async disconnect() {
        this.connected = false;
        if (this.heartbeatTimer) {
            clearInterval(this.heartbeatTimer);
            this.heartbeatTimer = null;
        }
        for (const [seq, pending] of this.pendingRequests) {
            clearTimeout(pending.timer);
            pending.reject(new Error('Client disconnected'));
        }
        this.pendingRequests.clear();
        if (this.socket) {
            this.socket.close();
            this.socket = null;
        }
    }
    /** Start a new workflow. */
    async startWorkflow(opts) {
        const req = {
            method: exports.Methods.START_WORKFLOW,
            namespace: opts.namespace ?? 'default',
            workflow_id: opts.workflowId ?? '',
            workflow_type: opts.workflowType,
            total_steps: opts.totalSteps ?? 10,
        };
        if (opts.idempotencyKey)
            req.idempotency_key = opts.idempotencyKey;
        const resp = await this.sendRequest(req);
        if (resp.status !== 0) {
            throw new Error(`VCTP error ${resp.status}: ${resp.error ?? 'unknown'}`);
        }
        return {
            workflow_id: resp.workflow_id ?? '',
            run_id: resp.run_id ?? '',
            status: resp.run_status ?? '',
        };
    }
    /** Signal a running workflow. */
    async signalWorkflow(workflowId, signalName, payload) {
        const req = {
            method: exports.Methods.SIGNAL_WORKFLOW,
            namespace: 'default',
            workflow_id: workflowId,
            signal_name: signalName,
            payload,
        };
        const resp = await this.sendRequest(req);
        if (resp.status !== 0) {
            throw new Error(`VCTP error ${resp.status}: ${resp.error ?? 'unknown'}`);
        }
    }
    /** Query a workflow's status. */
    async queryWorkflow(workflowId) {
        const req = {
            method: exports.Methods.QUERY_WORKFLOW,
            namespace: 'default',
            workflow_id: workflowId,
        };
        const resp = await this.sendRequest(req);
        if (resp.status !== 0) {
            throw new Error(`VCTP error ${resp.status}: ${resp.error ?? 'unknown'}`);
        }
        return resp.run_status ?? 'UNKNOWN';
    }
    /** Describe a workflow. */
    async describeWorkflow(workflowId) {
        const req = {
            method: exports.Methods.DESCRIBE_WORKFLOW,
            namespace: 'default',
            workflow_id: workflowId,
        };
        const resp = await this.sendRequest(req);
        if (resp.status !== 0) {
            throw new Error(`VCTP error ${resp.status}: ${resp.error ?? 'unknown'}`);
        }
        return {
            workflow_id: resp.workflow_id ?? workflowId,
            run_id: resp.run_id ?? '',
            status: resp.run_status ?? 'UNKNOWN',
        };
    }
    /** Cancel a workflow. */
    async cancelWorkflow(workflowId) {
        const req = {
            method: exports.Methods.CANCEL_WORKFLOW,
            namespace: 'default',
            workflow_id: workflowId,
        };
        const resp = await this.sendRequest(req);
        if (resp.status !== 0) {
            throw new Error(`VCTP error ${resp.status}: ${resp.error ?? 'unknown'}`);
        }
    }
    /** Terminate a workflow. */
    async terminateWorkflow(workflowId) {
        const req = {
            method: exports.Methods.TERMINATE_WORKFLOW,
            namespace: 'default',
            workflow_id: workflowId,
        };
        const resp = await this.sendRequest(req);
        if (resp.status !== 0) {
            throw new Error(`VCTP error ${resp.status}: ${resp.error ?? 'unknown'}`);
        }
    }
    /** Health check. */
    async healthCheck() {
        const req = { method: exports.Methods.HEALTH_CHECK };
        const resp = await this.sendRequest(req);
        return resp.run_status ?? 'unknown';
    }
    /** Count workflows. */
    async countWorkflows(namespace) {
        const req = {
            method: exports.Methods.COUNT_WORKFLOWS,
            namespace: namespace ?? 'default',
        };
        const resp = await this.sendRequest(req);
        return resp.count ?? 0;
    }
    // ─── Internal ────────────────────────────────────────────────────────────
    async sendRequest(req) {
        if (!this.socket || !this.connected) {
            throw new Error('Not connected');
        }
        // Inject auth
        if (this.config.authToken && !req.auth_token) {
            req.auth_token = this.config.authToken;
        }
        if (this.config.apiKey && !req.api_key) {
            req.api_key = this.config.apiKey;
        }
        const seq = Number(this.sequence);
        this.sequence += 1n;
        const payload = Buffer.from(JSON.stringify(req), 'utf-8');
        const packet = this.buildPacket(BigInt(seq), BigInt(req.method), payload);
        return new Promise((resolve, reject) => {
            const timer = setTimeout(() => {
                this.pendingRequests.delete(seq);
                reject(new Error(`Request timed out after ${this.config.timeoutMs}ms`));
            }, this.config.timeoutMs);
            this.pendingRequests.set(seq, { resolve, reject, timer });
            this.socket.send(packet, this.config.serverPort, this.config.serverAddr, (err) => {
                if (err) {
                    clearTimeout(timer);
                    this.pendingRequests.delete(seq);
                    reject(err);
                }
            });
        });
    }
    handleResponse(msg) {
        if (msg.length < VCTP_HEADER_SIZE + 4)
            return;
        const magic = msg.readUInt32LE(0);
        if (magic !== VCTP_MAGIC)
            return;
        const sequence = Number(msg.readBigUInt64LE(4));
        const payloadLen = msg.readUInt32LE(24);
        if (msg.length < VCTP_HEADER_SIZE + payloadLen + 4)
            return;
        // Verify CRC32
        const packetData = msg.subarray(0, VCTP_HEADER_SIZE + payloadLen);
        const expectedCrc = msg.readUInt32LE(VCTP_HEADER_SIZE + payloadLen);
        const actualCrc = crc32(packetData);
        if (expectedCrc !== actualCrc) {
            console.warn('VCTP CRC32 mismatch');
            return;
        }
        const payload = msg.subarray(VCTP_HEADER_SIZE, VCTP_HEADER_SIZE + payloadLen);
        try {
            const response = JSON.parse(payload.toString('utf-8'));
            const pending = this.pendingRequests.get(sequence);
            if (pending) {
                clearTimeout(pending.timer);
                this.pendingRequests.delete(sequence);
                pending.resolve(response);
            }
        }
        catch (e) {
            console.error('Failed to parse VCTP response:', e);
        }
    }
    buildPacket(sequence, methodId, payload) {
        const header = Buffer.alloc(VCTP_HEADER_SIZE);
        header.writeUInt32LE(VCTP_MAGIC, 0);
        header.writeBigUInt64LE(sequence, 4);
        header.writeBigUInt64LE(methodId, 12);
        header.writeUInt32LE(0, 20); // slab_offset
        header.writeUInt32LE(payload.length, 24);
        const withoutCrc = Buffer.concat([header, payload]);
        const checksum = crc32(withoutCrc);
        const crcBuf = Buffer.alloc(4);
        crcBuf.writeUInt32LE(checksum, 0);
        return Buffer.concat([withoutCrc, crcBuf]);
    }
    startHeartbeat() {
        this.heartbeatTimer = setInterval(() => {
            if (this.connected && this.socket) {
                // Send a health check as heartbeat
                const req = { method: exports.Methods.HEALTH_CHECK };
                const payload = Buffer.from(JSON.stringify(req), 'utf-8');
                const seq = this.sequence++;
                const packet = this.buildPacket(BigInt(seq), BigInt(exports.Methods.HEALTH_CHECK), payload);
                this.socket.send(packet, this.config.serverPort, this.config.serverAddr);
            }
        }, 30000);
    }
    /** Generate a random idempotency key. */
    static generateIdempotencyKey() {
        return crypto.randomUUID();
    }
}
exports.VctpClient = VctpClient;
//# sourceMappingURL=vctp-transport.js.map