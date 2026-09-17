/**
 * Velocity Binary — Temporal-compatible durable workflow SDK for TypeScript.
 *
 * Production-grade SDK with:
 * - Workflows: Durable functions that orchestrate activities
 * - Activities: Side-effect-producing functions
 * - Worker: Polls for tasks and executes workflows/activities
 * - Client: Submits workflows and queries their status
 * - Error hierarchy with typed error codes
 * - Configuration management with validation
 * - Structured logging
 * - Metrics collection
 * - Health checks
 * - Graceful shutdown
 *
 * @example
 * ```typescript
 * import { Workflow, Activity, Worker, Client } from '@velocity-workflow/classic';
 *
 * class OrderWorkflow extends Workflow {
 *   async execute(orderId: string) {
 *     const charge = await this.executeActivity('chargeActivity', orderId);
 *     const ship = await this.executeActivity('shipActivity', orderId);
 *     return { charge, ship };
 *   }
 * }
 *
 * const worker = await Worker.create({ taskQueue: 'orders' });
 * worker.registerWorkflow(OrderWorkflow);
 * await worker.run();
 * ```
 */
export declare class VelocityClassicError extends Error {
    readonly code: string;
    readonly details: Record<string, any>;
    constructor(message: string, code?: string, details?: Record<string, any>);
}
export declare class WorkflowNotFoundError extends VelocityClassicError {
    readonly workflowId: string;
    constructor(workflowId: string);
}
export declare class WorkflowTypeError extends VelocityClassicError {
    readonly workflowType: string;
    constructor(workflowType: string);
}
export declare class ActivityTypeError extends VelocityClassicError {
    readonly activityType: string;
    constructor(activityType: string);
}
export declare class WorkerNotRunningError extends VelocityClassicError {
    constructor();
}
export declare class DuplicateRegistrationError extends VelocityClassicError {
    readonly typeName: string;
    constructor(typeName: string);
}
export declare class ContinueAsNewError extends VelocityClassicError {
    readonly workflowType: string;
    readonly args: any[];
    constructor(workflowType: string, args: any[]);
}
export declare class NexusOperationError extends VelocityClassicError {
    readonly namespace: string;
    readonly operation: string;
    constructor(namespace: string, operation: string);
}
export interface ClassicConfig {
    serverAddress: string;
    namespace: string;
    taskQueue: string;
    maxConcurrentWorkflows: number;
    maxConcurrentActivities: number;
    stickyQueues: boolean;
    identity: string;
    shutdownGracePeriodMs: number;
    logLevel: 'debug' | 'info' | 'warn' | 'error' | 'silent';
    enableMetrics: boolean;
    enableHealthChecks: boolean;
}
export declare function defaultConfig(): ClassicConfig;
export declare function createClassicConfig(overrides?: Partial<ClassicConfig>): ClassicConfig;
export interface ClassicLogger {
    debug(msg: string, ...args: any[]): void;
    info(msg: string, ...args: any[]): void;
    warn(msg: string, ...args: any[]): void;
    error(msg: string, ...args: any[]): void;
}
export declare function createClassicLogger(level?: string, prefix?: string): ClassicLogger;
export declare class ClassicMetrics {
    workflowsStarted: number;
    workflowsCompleted: number;
    workflowsFailed: number;
    workflowsCancelled: number;
    workflowsTerminated: number;
    activitiesExecuted: number;
    activitiesFailed: number;
    signalsSent: number;
    queriesHandled: number;
    private _startTime;
    recordWorkflowStarted(): void;
    recordWorkflowCompleted(): void;
    recordWorkflowFailed(): void;
    recordWorkflowCancelled(): void;
    recordWorkflowTerminated(): void;
    recordActivityExecuted(): void;
    recordActivityFailed(): void;
    recordSignalSent(): void;
    recordQueryHandled(): void;
    snapshot(): Record<string, any>;
    reset(): void;
}
export interface ClassicHealthResult {
    name: string;
    status: 'healthy' | 'degraded' | 'unhealthy';
    message?: string;
    latencyMs: number;
}
export interface ClassicHealthStatus {
    status: 'healthy' | 'degraded' | 'unhealthy';
    checks: ClassicHealthResult[];
    timestamp: number;
    uptimeSeconds: number;
}
export interface WorkflowExecution {
    workflowId: string;
    runId: string;
    workflowType: string;
    status: WorkflowStatus;
    startTime: number;
    closeTime?: number;
    result?: any;
    error?: string;
    errorCode?: string;
    searchAttributes?: SearchAttributes;
    memo?: Memo;
}
export declare enum WorkflowStatus {
    RUNNING = "running",
    COMPLETED = "completed",
    FAILED = "failed",
    CANCELLED = "cancelled",
    TERMINATED = "terminated",
    CONTINUING_AS_NEW = "continuingAsNew"
}
export interface RetryPolicy {
    initialIntervalMs: number;
    backoffCoefficient: number;
    maximumIntervalMs: number;
    maximumAttempts: number;
    nonRetryableErrorTypes: string[];
}
export interface SearchAttributes {
    [key: string]: any;
}
export interface Memo {
    [key: string]: any;
}
export interface Signal {
    signalName: string;
    input: any;
}
export interface Query {
    queryType: string;
    input: any;
}
export declare abstract class Workflow {
    static typeName: string;
    static version: string;
    /** @internal */ _worker: Worker | null;
    /** @internal */ _executionId: string;
    /** @internal */ _signals: Map<string, {
        resolve: (v: any) => void;
        value?: any;
    }[]>;
    /** @internal */ _signalBuffers: Map<string, any[]>;
    /** @internal */ _cancelled: boolean;
    /** @internal */ _cancellationWaiters: (() => void)[];
    /** @internal */ _sagaCompensations: (() => Promise<void>)[];
    abstract execute(...args: any[]): Promise<any>;
    executeActivity<T>(activityName: string, ...args: any[]): Promise<T>;
    executeChildWorkflow<T>(workflowType: string, ...args: any[]): Promise<T>;
    sleep(durationMs: number): Promise<void>;
    waitForSignal<T>(signalName: string): Promise<T>;
    getVersion(): string;
    patched<T>(version: string, currentFn: () => Promise<T>, oldFn?: () => Promise<T>): Promise<T>;
    isCancelled(): boolean;
    cancel(): Promise<void>;
    addCompensation(fn: () => Promise<void>): void;
    compensate(): Promise<void>;
    /** @internal — deliver a signal to this workflow */
    _deliverSignal(signalName: string, input: any): void;
    /** @internal */ _continueAsNew: {
        workflowType: string;
        args: any[];
    } | null;
    continueAsNew(workflowType: string, ...args: any[]): never;
    /** @internal */ _updateHandlers: Map<string, (input: any) => Promise<any>>;
    registerUpdate(updateType: string, handler: (input: any) => Promise<any>): void;
    handleUpdate(updateType: string, input: any): Promise<any>;
    handleQuery(queryType: string): any;
}
export declare abstract class Activity {
    static typeName: string;
    /** @internal */ _heartbeatCallback: ((detail: any) => void) | null;
    /** @internal */ _heartbeatInterval: ReturnType<typeof setInterval> | null;
    /** @internal */ _lastHeartbeat: number;
    /** @internal */ _cancelled: boolean;
    abstract execute(...args: any[]): Promise<any>;
    /** Report progress to the worker. If the worker detects a missed heartbeat, the activity can be retried. */
    heartbeat(detail?: any): void;
    /** Start automatic heartbeating at the given interval. */
    startHeartbeat(intervalMs?: number): void;
    stopHeartbeat(): void;
    isCancelled(): boolean;
    cancel(): void;
    get lastHeartbeat(): number;
}
export interface WorkflowHandle {
    executionId: string;
    workflowType: string;
    instance: Workflow;
    status: WorkflowStatus;
    result?: any;
    error?: string;
    startTime: number;
    closeTime?: number;
    promise: Promise<any>;
}
export declare class Worker {
    private _config;
    private _workflows;
    private _activities;
    private _running;
    private _logger;
    private _metrics;
    private _startTime;
    /** @internal */ _handles: Map<string, WorkflowHandle>;
    /** @internal */ _schedules: Map<string, {
        cron: string;
        workflowType: string;
        args: any[];
        interval: ReturnType<typeof setInterval>;
        nextRun: number;
    }>;
    /** @internal */ _searchAttributes: Map<string, Record<string, any>>;
    /** @internal */ _heartbeatMonitors: Map<string, {
        activity: Activity;
        interval: number;
        lastBeat: number;
        timer: ReturnType<typeof setInterval>;
    }>;
    /** @internal */ _stickyQueues: Map<string, string>;
    /** @internal */ _nexusEndpoints: Map<string, {
        url: string;
        namespace: string;
    }>;
    /** @internal */ _workflowHistory: Map<string, {
        events: any[];
        resetPoint: number;
    }>;
    private constructor();
    static create(config?: Partial<ClassicConfig>): Promise<Worker>;
    registerWorkflow(cls: typeof Workflow): this;
    registerActivity(cls: typeof Activity): this;
    get config(): ClassicConfig;
    get metrics(): ClassicMetrics;
    get workflowTypes(): string[];
    get activityTypes(): string[];
    get taskQueue(): string;
    get isRunning(): boolean;
    run(): Promise<void>;
    shutdown(): Promise<void>;
    createSchedule(scheduleId: string, cronExpression: string, workflowType: string, args?: any[]): Promise<void>;
    deleteSchedule(scheduleId: string): Promise<void>;
    listSchedules(): {
        scheduleId: string;
        cron: string;
        workflowType: string;
        nextRun: number;
    }[];
    private _parseCronToMs;
    batchStartWorkflows(workflows: {
        workflowId: string;
        workflowType: string;
        args: any[];
    }[]): Promise<WorkflowHandle[]>;
    batchSignal(workflowIds: string[], signalName: string, input: any): Promise<void>;
    batchCancel(workflowIds: string[]): Promise<void>;
    batchTerminate(workflowIds: string[]): Promise<void>;
    setWorkflowAttributes(workflowId: string, attributes: Record<string, any>): void;
    getWorkflowAttributes(workflowId: string): Record<string, any> | undefined;
    queryWorkflows(predicate: (attrs: Record<string, any>) => boolean): WorkflowHandle[];
    private _startHeartbeatMonitor;
    private _stopHeartbeatMonitor;
    /** @internal — Execute a workflow through this worker */
    _executeWorkflow(workflowId: string, workflowType: string, args: any[]): Promise<WorkflowHandle>;
    /** @internal — Execute an activity with retry */
    _executeActivityWithRetry<T>(activityName: string, args: any[]): Promise<T>;
    /** @internal — Execute an activity */
    _executeActivity<T>(activityName: string, args: any[]): Promise<T>;
    /** @internal — Execute a child workflow */
    _executeChildWorkflow<T>(workflowType: string, args: any[]): Promise<T>;
    /** @internal — Deliver a signal to a running workflow */
    _signalWorkflow(workflowId: string, signalName: string, input: any): void;
    /** @internal — Get a workflow handle */
    _getHandle(workflowId: string): WorkflowHandle | undefined;
    /** @internal — Handle continue-as-new: re-execute the workflow with new args */
    private _handleContinueAsNew;
    assignStickyQueue(workflowId: string, workerId: string): void;
    getStickyQueue(workflowId: string): string | undefined;
    registerNexusEndpoint(name: string, url: string, namespace: string): void;
    executeNexusOperation<T>(endpointName: string, operation: string, input?: any): Promise<T>;
    resetWorkflow(workflowId: string, eventId?: number): Promise<WorkflowHandle>;
    recordWorkflowEvent(workflowId: string, event: any): void;
    setResetPoint(workflowId: string, eventId: number): void;
    healthCheck(): Promise<ClassicHealthStatus>;
    getStats(): Record<string, any>;
}
export declare class Client {
    private _config;
    private _executions;
    private _logger;
    private _metrics;
    private _worker;
    constructor(config?: Partial<ClassicConfig>, worker?: Worker);
    get config(): ClassicConfig;
    get metrics(): ClassicMetrics;
    /** Connect this client to a Worker for actual workflow execution. */
    connectWorker(worker: Worker): void;
    startWorkflow(workflowId: string, workflowType: string, args: any[], options?: {
        taskQueue?: string;
        retryPolicy?: RetryPolicy;
        searchAttributes?: SearchAttributes;
        memo?: Memo;
        executionTimeoutMs?: number;
    }): Promise<WorkflowExecution>;
    signal(workflowId: string, signalName: string, input: any): Promise<void>;
    query(workflowId: string, queryType: string, input?: any): Promise<any>;
    describe(workflowId: string): Promise<WorkflowExecution | undefined>;
    list(filter?: {
        status?: WorkflowStatus;
        workflowType?: string;
        limit?: number;
    }): Promise<WorkflowExecution[]>;
    cancel(workflowId: string): Promise<void>;
    terminate(workflowId: string, reason?: string): Promise<void>;
    signalWithStart(workflowId: string, workflowType: string, signalName: string, signalInput: any, args?: any[], options?: {
        taskQueue?: string;
        searchAttributes?: SearchAttributes;
        memo?: Memo;
    }): Promise<WorkflowExecution>;
    update(workflowId: string, updateType: string, input: any): Promise<any>;
    reset(workflowId: string, eventId?: number): Promise<WorkflowExecution>;
    executeNexusOperation<T>(endpointName: string, operation: string, input?: any): Promise<T>;
    registerNexusEndpoint(name: string, url: string, namespace: string): void;
    assignStickyQueue(workflowId: string, workerId: string): void;
    batchStart(workflows: {
        workflowId: string;
        workflowType: string;
        args: any[];
    }[]): Promise<WorkflowExecution[]>;
    batchSignal(workflowIds: string[], signalName: string, input: any): Promise<void>;
    batchCancel(workflowIds: string[]): Promise<void>;
    batchTerminate(workflowIds: string[], reason?: string): Promise<void>;
    createSchedule(scheduleId: string, cronExpression: string, workflowType: string, args?: any[]): Promise<void>;
    deleteSchedule(scheduleId: string): Promise<void>;
    listSchedules(): {
        scheduleId: string;
        cron: string;
        workflowType: string;
        nextRun: number;
    }[];
    setWorkflowAttributes(workflowId: string, attributes: Record<string, any>): void;
    getWorkflowAttributes(workflowId: string): Record<string, any> | undefined;
    queryWorkflows(predicate: (attrs: Record<string, any>) => boolean): WorkflowExecution[];
    /** Simulate workflow completion (for testing). */
    completeWorkflow(workflowId: string, result?: any): void;
    /** Simulate workflow failure (for testing). */
    failWorkflow(workflowId: string, error: string): void;
    healthCheck(): Promise<ClassicHealthStatus>;
    getStats(): Record<string, any>;
}
export declare function featureMatrix(): Record<string, boolean>;
export { RemoteClient, VelocityHttpClient } from './http-transport';
export { FileJournalBackend, InMemoryJournalBackend } from './persistence';
export type { JournalEvent, WorkflowJournal, PersistenceConfig } from './persistence';
export { VelocityServer } from './server';
export type { ServerConfig, ApiResponse } from './server';
