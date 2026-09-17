/**
 * Advanced Temporal-parity features for V.E.L.O.C.I.T.Y.-WorkFlow TypeScript SDK.
 *
 * Provides: Update, Reset, ScheduleClient, SearchAttributesClient,
 * ContinueAsNewError, BatchOperationClient, and Saga orchestration.
 */
export interface UpdateOptions {
    updateName: string;
    args?: any;
    waitPolicy?: 'ACCEPTED' | 'COMPLETED';
}
export interface UpdateResult {
    updateId: string;
    status: 'ACCEPTED' | 'COMPLETED' | 'REJECTED';
    result?: any;
}
export interface ResetOptions {
    resetEventId: number;
    reason?: string;
}
export interface ScheduleOptions {
    scheduleId: string;
    workflowType: string;
    taskQueue: string;
    cronSchedule: string;
    input?: any;
    enabled?: boolean;
}
export interface ScheduleDescription {
    scheduleId: string;
    workflowType: string;
    state: 'ACTIVE' | 'PAUSED' | 'COMPLETED';
    cronSchedule: string;
    lastActionTime?: number;
}
export declare class ScheduleClient {
    private namespace;
    constructor(namespace: string);
    create(options: ScheduleOptions): Promise<string>;
    describe(scheduleId: string): Promise<ScheduleDescription>;
    list(): Promise<ScheduleDescription[]>;
    update(scheduleId: string, options: Partial<ScheduleOptions>): Promise<void>;
    delete(scheduleId: string): Promise<void>;
    pause(scheduleId: string): Promise<void>;
    unpause(scheduleId: string): Promise<void>;
}
export declare class SearchAttributesClient {
    private namespace;
    constructor(namespace: string);
    upsert(workflowId: string, attributes: Record<string, any>): Promise<void>;
    listWorkflows(query: string): Promise<any[]>;
    countWorkflows(query: string): Promise<number>;
}
export declare class ContinueAsNewError extends Error {
    readonly workflowType: string;
    readonly taskQueue: string;
    readonly input?: any;
    readonly runTimeout?: number;
    readonly taskTimeout?: number;
    readonly retryPolicy?: any;
    readonly memo?: Record<string, any>;
    constructor(options: {
        workflowType: string;
        taskQueue?: string;
        input?: any;
        runTimeout?: number;
        taskTimeout?: number;
        retryPolicy?: any;
        memo?: Record<string, any>;
    });
}
export interface BatchOperationOptions {
    operation: 'terminate' | 'cancel' | 'signal' | 'delete';
    query: string;
    signalName?: string;
    signalInput?: any;
    reason?: string;
}
export interface BatchOperationDescription {
    jobId: string;
    operation: string;
    status: 'RUNNING' | 'COMPLETED' | 'FAILED';
    totalWorkflows: number;
    succeeded: number;
    failed: number;
}
export declare class BatchOperationClient {
    private namespace;
    constructor(namespace: string);
    start(options: BatchOperationOptions): Promise<string>;
    describe(jobId: string): Promise<BatchOperationDescription>;
    list(): Promise<BatchOperationDescription[]>;
}
export interface SagaStep {
    name: string;
    execute: () => Promise<any> | any;
    compensate: () => Promise<void> | void;
}
/**
 * Saga orchestration for multi-step workflows with compensating transactions.
 * If any step fails, previously completed steps are rolled back in reverse order.
 */
export declare class Saga {
    private steps;
    private completed;
    private _results;
    addStep(name: string, execute: () => Promise<any> | any, compensate: () => Promise<void> | void): void;
    execute(): Promise<{
        results: any[];
        error: Error | null;
    }>;
    private compensate;
    get results(): any[];
}
