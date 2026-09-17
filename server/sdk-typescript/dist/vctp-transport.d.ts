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
export declare const Methods: {
    readonly START_WORKFLOW: 100;
    readonly SIGNAL_WORKFLOW: 101;
    readonly QUERY_WORKFLOW: 102;
    readonly CANCEL_WORKFLOW: 103;
    readonly TERMINATE_WORKFLOW: 104;
    readonly DESCRIBE_WORKFLOW: 105;
    readonly LIST_WORKFLOWS: 106;
    readonly RESET_WORKFLOW: 107;
    readonly UPDATE_WORKFLOW: 108;
    readonly COMPLETE_WORKFLOW: 109;
    readonly HEALTH_CHECK: 500;
    readonly COUNT_WORKFLOWS: 502;
    readonly BATCH_SIGNAL: 503;
    readonly BATCH_TERMINATE: 504;
    readonly SIGNAL_WITH_START: 606;
    readonly REGISTER_NAMESPACE: 300;
    readonly DESCRIBE_NAMESPACE: 301;
};
export interface VctpClientConfig {
    serverAddr: string;
    serverPort: number;
    localPort?: number;
    authToken?: string;
    apiKey?: string;
    timeoutMs?: number;
    maxRetries?: number;
}
export interface VctpRpcRequest {
    method: number;
    namespace?: string;
    workflow_id?: string;
    payload?: Buffer;
    workflow_type?: string;
    signal_name?: string;
    query_type?: string;
    total_steps?: number;
    signal_count?: number;
    max_count?: number;
    metadata?: Record<string, string>;
    auth_token?: string;
    api_key?: string;
    idempotency_key?: string;
}
export interface VctpRpcResponse {
    status: number;
    sequence: number;
    payload?: Buffer;
    error?: string;
    workflow_id?: string;
    run_id?: string;
    run_status?: string;
    count?: number;
}
export interface StartWorkflowOptions {
    workflowType: string;
    workflowId?: string;
    namespace?: string;
    totalSteps?: number;
    idempotencyKey?: string;
}
export interface StartWorkflowResult {
    workflow_id: string;
    run_id: string;
    status: string;
}
export declare class VctpClient {
    private socket;
    private config;
    private sequence;
    private pendingRequests;
    private connected;
    private heartbeatTimer;
    constructor(config: VctpClientConfig);
    /** Connect the UDP socket and start heartbeat. */
    connect(): Promise<void>;
    /** Disconnect the client. */
    disconnect(): Promise<void>;
    /** Start a new workflow. */
    startWorkflow(opts: StartWorkflowOptions): Promise<StartWorkflowResult>;
    /** Signal a running workflow. */
    signalWorkflow(workflowId: string, signalName: string, payload?: Buffer): Promise<void>;
    /** Query a workflow's status. */
    queryWorkflow(workflowId: string): Promise<string>;
    /** Describe a workflow. */
    describeWorkflow(workflowId: string): Promise<{
        workflow_id: string;
        run_id: string;
        status: string;
    }>;
    /** Cancel a workflow. */
    cancelWorkflow(workflowId: string): Promise<void>;
    /** Terminate a workflow. */
    terminateWorkflow(workflowId: string): Promise<void>;
    /** Health check. */
    healthCheck(): Promise<string>;
    /** Count workflows. */
    countWorkflows(namespace?: string): Promise<number>;
    private sendRequest;
    private handleResponse;
    private buildPacket;
    private startHeartbeat;
    /** Generate a random idempotency key. */
    static generateIdempotencyKey(): string;
}
