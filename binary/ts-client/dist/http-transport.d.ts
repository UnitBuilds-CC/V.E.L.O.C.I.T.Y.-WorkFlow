/**
 * HTTP Transport Layer for Velocity Binary SDK
 * Connects to the Velocity Engine REST API
 */
import { WorkflowExecution, WorkflowStatus } from './index';
export interface HttpClientConfig {
    baseUrl: string;
    timeoutMs?: number;
    headers?: Record<string, string>;
}
export declare class VelocityHttpClient {
    private _baseUrl;
    private _timeoutMs;
    private _headers;
    constructor(config: HttpClientConfig);
    private _request;
    startWorkflow(workflowType: string, taskQueue: string, input?: any): Promise<{
        workflowId: string;
        runId: string;
    }>;
    signalWorkflow(workflowId: string, signalName: string, input?: any): Promise<void>;
    queryWorkflow(workflowId: string, queryType: string, input?: any): Promise<any>;
    terminateWorkflow(workflowId: string, reason?: string): Promise<void>;
    describeWorkflow(workflowId: string): Promise<any>;
    listWorkflows(filter?: {
        status?: string;
        limit?: number;
    }): Promise<any[]>;
    healthCheck(): Promise<boolean>;
}
/**
 * Remote Client that connects to Velocity Engine via HTTP
 */
export declare class RemoteClient {
    private _http;
    private _executions;
    constructor(baseUrl: string, headers?: Record<string, string>);
    startWorkflow(workflowId: string, workflowType: string, args: any[], options?: {
        taskQueue?: string;
    }): Promise<WorkflowExecution>;
    signal(workflowId: string, signalName: string, input: any): Promise<void>;
    query(workflowId: string, queryType: string, input?: any): Promise<any>;
    cancel(workflowId: string): Promise<void>;
    terminate(workflowId: string, reason?: string): Promise<void>;
    describe(workflowId: string): Promise<WorkflowExecution | undefined>;
    list(filter?: {
        status?: WorkflowStatus;
        workflowType?: string;
        limit?: number;
    }): Promise<WorkflowExecution[]>;
    healthCheck(): Promise<{
        status: string;
        checks: any[];
        timestamp: number;
    }>;
    private _mapStatus;
}
