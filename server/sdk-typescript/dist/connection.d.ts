/**
 * HTTP Connection to Velocity server
 */
export interface ConnectionOptions {
    address: string;
    tls?: boolean;
    headers?: Record<string, string>;
}
export declare class Connection {
    private baseUrl;
    private headers;
    constructor(options: ConnectionOptions);
    private request;
    startWorkflow(params: {
        namespace: string;
        workflowId: string;
        workflowType: string;
        taskQueue: string;
        input?: any;
    }): Promise<{
        workflowId: string;
        runId: string;
    }>;
    signalWorkflow(params: {
        namespace: string;
        workflowId: string;
        signalName: string;
        input?: any;
    }): Promise<void>;
    queryWorkflow(params: {
        namespace: string;
        workflowId: string;
        queryType: string;
        input?: any;
    }): Promise<any>;
    terminateWorkflow(params: {
        namespace: string;
        workflowId: string;
        reason?: string;
    }): Promise<void>;
    cancelWorkflow(params: {
        namespace: string;
        workflowId: string;
    }): Promise<void>;
    describeWorkflow(params: {
        namespace: string;
        workflowId: string;
    }): Promise<any>;
    getWorkflowHistory(params: {
        namespace: string;
        workflowId: string;
    }): Promise<any[]>;
    listWorkflows(namespace: string): Promise<any[]>;
    healthCheck(): Promise<boolean>;
    pollWorkflowTaskQueue(_params: {
        namespace: string;
        taskQueue: string;
    }): Promise<any>;
    pollActivityTaskQueue(_params: {
        namespace: string;
        taskQueue: string;
    }): Promise<any>;
    respondWorkflowTaskCompleted(_params: {
        taskToken: string;
        commands: any[];
    }): Promise<void>;
    respondActivityTaskCompleted(_params: {
        taskToken: string;
        result?: any;
    }): Promise<void>;
    respondActivityTaskFailed(_params: {
        taskToken: string;
        failure: string;
    }): Promise<void>;
    close(): void;
}
