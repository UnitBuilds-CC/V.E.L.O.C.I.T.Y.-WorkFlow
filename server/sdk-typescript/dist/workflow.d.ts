/**
 * Workflow definition API
 */
import { ActivityOptions, ChildWorkflowOptions } from './types';
export interface WorkflowContext {
    workflowId: string;
    runId: string;
    taskQueue: string;
    memo?: Record<string, any>;
    searchAttributes?: Record<string, any>;
    /** @internal Worker reference for in-workflow operations */
    _worker?: any;
}
export type WorkflowFunction<TInput = any, TOutput = any> = (ctx: WorkflowContext, input: TInput) => Promise<TOutput>;
export declare class Workflow {
    private static workflows;
    /**
     * Register a workflow function
     */
    static register<TInput = any, TOutput = any>(name: string, fn: WorkflowFunction<TInput, TOutput>): void;
    /**
     * Get a registered workflow function
     */
    static get(name: string): WorkflowFunction | undefined;
    /**
     * Check if a workflow is registered
     */
    static has(name: string): boolean;
    /**
     * Clear all registered workflows (for testing)
     */
    static clear(): void;
}
/**
 * Define a workflow
 */
export declare function defineWorkflow<TInput = any, TOutput = any>(name: string, fn: WorkflowFunction<TInput, TOutput>): void;
/**
 * Workflow context helpers — these delegate to the worker bound to the context.
 */
export declare class WorkflowHelpers {
    private static _currentContext;
    /** @internal Set the current workflow context for helpers */
    static setCurrentContext(ctx: WorkflowContext | null): void;
    /** @internal Get the current workflow context */
    static getCurrentContext(): WorkflowContext | null;
    /**
     * Schedule an activity — executes the activity locally on the same worker.
     */
    static executeActivity<TInput = any, TOutput = any>(options: ActivityOptions): Promise<TOutput>;
    /**
     * Sleep for a duration (milliseconds).
     */
    static sleep(durationMs: number): Promise<void>;
    /**
     * Start a child workflow — executes locally on the same worker.
     */
    static executeChildWorkflow<TInput = any, TOutput = any>(options: ChildWorkflowOptions): Promise<TOutput>;
    /**
     * Get current workflow info.
     */
    static getInfo(): WorkflowContext;
}
