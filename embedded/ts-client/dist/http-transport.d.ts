/**
 * HTTP Transport for Velocity Embedded SDK
 * Connects to the Velocity Engine REST API using DBOS-compatible patterns
 */
export interface EmbeddedRemoteConfig {
    baseUrl: string;
    timeoutMs?: number;
    headers?: Record<string, string>;
}
export interface RemoteWorkflowHandle<T = any> {
    workflowId: string;
    getStatus(): Promise<WorkflowStatusResult>;
    getResult(): Promise<T>;
}
export interface WorkflowStatusResult {
    status: 'PENDING' | 'RUNNING' | 'COMPLETED' | 'FAILED' | 'CANCELLED' | 'TERMINATED';
    workflowId: string;
    workflowName: string;
}
export declare class EmbeddedRemoteClient {
    private _baseUrl;
    private _timeoutMs;
    private _headers;
    constructor(config: EmbeddedRemoteConfig);
    private _request;
    /**
     * Start a workflow and return a handle to poll for results.
     * Maps to the engine's POST /api/workflows endpoint.
     */
    startWorkflow<T = any>(workflowName: string, workflowId: string, ...args: any[]): Promise<RemoteWorkflowHandle<T>>;
    /**
     * Resume an existing workflow handle by ID.
     */
    retrieveWorkflow<T = any>(workflowId: string, workflowName?: string): RemoteWorkflowHandle<T>;
    /**
     * List workflows with optional status filter.
     */
    listWorkflows(filter?: {
        status?: string;
        limit?: number;
    }): Promise<any[]>;
    /**
     * Send a message to a running workflow (signal).
     */
    sendMessage(workflowId: string, topic: string, value: any): Promise<void>;
    /**
     * Health check.
     */
    healthCheck(): Promise<boolean>;
    private _createHandle;
}
