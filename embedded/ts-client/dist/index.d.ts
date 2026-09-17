/**
 * Velocity Embedded — DBOS-compatible durable execution SDK for TypeScript.
 *
 * Production-grade SDK with:
 * - @Durable() decorator: Marks a class as containing durable functions
 * - @Transaction() decorator: Marks a method as a database transaction
 * - DurableContext: Context with ctx.run(), ctx.sleep(), ctx.getState/setState()
 * - TransactionContext: Context for transactional operations
 * - VelocityEmbedded: Engine that manages durable execution
 * - Error hierarchy with typed error codes
 * - Configuration management with validation
 * - Structured logging
 * - Metrics collection
 * - Health checks
 * - Graceful shutdown
 * - Retry policies
 *
 * @example
 * ```typescript
 * @Durable()
 * class OrderWorkflow {
 *   @Transaction()
 *   async process(ctx: DurableContext, orderId: string) {
 *     const charge = await ctx.run('charge', () => chargeCard(orderId));
 *     const ship = await ctx.run('ship', () => shipOrder(orderId));
 *     return { charge, ship };
 *   }
 * }
 * ```
 */
export declare class VelocityEmbeddedError extends Error {
    readonly code: string;
    readonly details: Record<string, any>;
    constructor(message: string, code?: string, details?: Record<string, any>);
}
export declare class ClassNotFoundError extends VelocityEmbeddedError {
    readonly className: string;
    constructor(className: string);
}
export declare class MethodNotFoundError extends VelocityEmbeddedError {
    readonly className: string;
    readonly methodName: string;
    constructor(className: string, methodName: string);
}
export declare class WorkflowNotFoundError extends VelocityEmbeddedError {
    readonly workflowId: string;
    constructor(workflowId: string);
}
export declare class WorkflowExecutionError extends VelocityEmbeddedError {
    readonly workflowId: string;
    readonly cause: Error;
    constructor(workflowId: string, cause: Error);
}
export declare class DuplicateRegistrationError extends VelocityEmbeddedError {
    readonly className: string;
    constructor(className: string);
}
export declare class EmbeddedShutdownError extends VelocityEmbeddedError {
    constructor();
}
export interface EmbeddedConfig {
    maxConcurrentWorkflows: number;
    defaultTimeoutMs: number;
    shutdownGracePeriodMs: number;
    maxRetries: number;
    retryBaseDelayMs: number;
    logLevel: 'debug' | 'info' | 'warn' | 'error' | 'silent';
    enableMetrics: boolean;
    enableHealthChecks: boolean;
    enableJournaling: boolean;
}
export declare const DEFAULT_EMBEDDED_CONFIG: EmbeddedConfig;
export declare function createEmbeddedConfig(overrides?: Partial<EmbeddedConfig>): EmbeddedConfig;
export interface EmbeddedLogger {
    debug(msg: string, ...args: any[]): void;
    info(msg: string, ...args: any[]): void;
    warn(msg: string, ...args: any[]): void;
    error(msg: string, ...args: any[]): void;
}
export declare function createEmbeddedLogger(level?: string, prefix?: string): EmbeddedLogger;
export declare class EmbeddedMetrics {
    readonly workflowsTotal: {
        value: number;
    };
    readonly workflowsCompleted: {
        value: number;
    };
    readonly workflowsFailed: {
        value: number;
    };
    readonly workflowDuration: {
        sum: number;
        count: number;
        min: number;
        max: number;
    };
    private _startTime;
    recordStart(): void;
    recordComplete(durationMs: number): void;
    recordFailure(): void;
    snapshot(): Record<string, any>;
    reset(): void;
}
export interface EmbeddedHealthResult {
    name: string;
    status: 'healthy' | 'degraded' | 'unhealthy';
    message?: string;
    latencyMs: number;
}
export interface EmbeddedHealthStatus {
    status: 'healthy' | 'degraded' | 'unhealthy';
    checks: EmbeddedHealthResult[];
    timestamp: number;
    uptimeSeconds: number;
}
export interface EmbeddedStoredJournal {
    workflowId: string;
    functionName: string;
    entries: JournalEntry[];
    state: Record<string, any>;
    output: any;
    error?: string;
    status: string;
    createdAt: number;
    completedAt: number;
}
export interface EmbeddedStorageBackend {
    saveJournal(journal: EmbeddedStoredJournal): void;
    loadJournal(workflowId: string): EmbeddedStoredJournal | null;
    loadAllJournals(): EmbeddedStoredJournal[];
    deleteJournal(workflowId: string): void;
    clear(): void;
}
export declare class EmbeddedInMemoryStorage implements EmbeddedStorageBackend {
    private _journals;
    saveJournal(journal: EmbeddedStoredJournal): void;
    loadJournal(workflowId: string): EmbeddedStoredJournal | null;
    loadAllJournals(): EmbeddedStoredJournal[];
    deleteJournal(workflowId: string): void;
    clear(): void;
}
export interface JournalEntry {
    sequence: number;
    stepName: string;
    input?: any;
    output?: any;
    error?: string;
    completed: boolean;
}
export interface WorkflowRecord {
    workflowId: string;
    functionName: string;
    status: WorkflowStatus;
    input?: any;
    output?: any;
    error?: string;
    errorCode?: string;
    journal: JournalEntry[];
    createdAt: number;
    updatedAt: number;
    startedAt: number;
    completedAt: number;
    attempts: number;
}
export declare enum WorkflowStatus {
    PENDING = "pending",
    RUNNING = "running",
    COMPLETED = "completed",
    FAILED = "failed"
}
export declare function Durable(): (target: any) => any;
export declare function Transaction(): (target: any, propertyKey: string, descriptor: PropertyDescriptor) => PropertyDescriptor;
export declare class DurableContext {
    readonly workflowId: string;
    private _journal;
    private _state;
    private _stepCounter;
    /** @internal */ _engine: VelocityEmbedded | null;
    /** @internal */ _messageWaiters: Map<string, {
        resolve: (v: any) => void;
    }[]>;
    /** @internal */ _messageBuffer: Map<string, any[]>;
    constructor(workflowId: string);
    run<T>(stepName: string, fn: () => T | Promise<T>): Promise<T>;
    sleep(durationMs: number): Promise<void>;
    getState<T>(key: string): T | undefined;
    setState(key: string, value: any): void;
    clearState(key: string): boolean;
    invoke<T>(targetClass: string, methodName: string, ...args: any[]): Promise<T>;
    recv<T>(topic?: string): Promise<T>;
    /** @internal — deliver a message to this workflow */
    _deliverMessage(topic: string, value: any): void;
    get journal(): ReadonlyArray<JournalEntry>;
    get stepCount(): number;
    get stateEntries(): [string, any][];
}
export declare class TransactionContext {
    readonly workflowId: string;
    private _operations;
    private _committed;
    constructor(workflowId: string);
    query<T>(sql: string, params?: any[]): Promise<T>;
    run<T>(fn: () => T | Promise<T>): Promise<T>;
    commit(): void;
    rollback(): void;
    get operations(): ReadonlyArray<string>;
    get committed(): boolean;
}
export declare class WorkflowHandle<T = any> {
    readonly workflowId: string;
    private _status;
    private _result?;
    private _error?;
    constructor(workflowId: string, status: WorkflowStatus, result?: T, error?: string);
    get status(): WorkflowStatus;
    get result(): T | undefined;
    get error(): string | undefined;
    get isCompleted(): boolean;
    get isFailed(): boolean;
    get isRunning(): boolean;
}
export declare class VelocityEmbedded {
    private _classes;
    private _workflows;
    private _contexts;
    private _config;
    private _logger;
    private _metrics;
    private _storage;
    private _shuttingDown;
    private _startTime;
    private _activeWorkflows;
    constructor(config?: Partial<EmbeddedConfig>, storage?: EmbeddedStorageBackend);
    get config(): EmbeddedConfig;
    get metrics(): EmbeddedMetrics;
    get storage(): EmbeddedStorageBackend;
    get isShuttingDown(): boolean;
    register(cls: any): this;
    execute<T>(className: string, methodName: string, workflowId: string, ...args: any[]): Promise<WorkflowHandle<T>>;
    getWorkflow(workflowId: string): WorkflowRecord | undefined;
    listWorkflows(filter?: {
        status?: WorkflowStatus;
        className?: string;
        limit?: number;
    }): WorkflowRecord[];
    listClasses(): string[];
    healthCheck(): Promise<EmbeddedHealthStatus>;
    getStats(): Record<string, any>;
    shutdown(gracePeriodMs?: number): Promise<void>;
    private _persistJournal;
    private _replayFromStorage;
    private _reexecuteIncompleteWorkflows;
    send(workflowId: string, topic: string, value: any): void;
}
export declare function createEmbedded(configOrClass?: Partial<EmbeddedConfig> | any, ...rest: any[]): VelocityEmbedded;
export { EmbeddedRemoteClient } from './http-transport';
export type { EmbeddedRemoteConfig, RemoteWorkflowHandle, WorkflowStatusResult } from './http-transport';
