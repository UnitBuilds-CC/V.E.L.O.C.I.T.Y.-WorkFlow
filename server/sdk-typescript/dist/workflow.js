"use strict";
/**
 * Workflow definition API
 */
Object.defineProperty(exports, "__esModule", { value: true });
exports.WorkflowHelpers = exports.Workflow = void 0;
exports.defineWorkflow = defineWorkflow;
class Workflow {
    /**
     * Register a workflow function
     */
    static register(name, fn) {
        Workflow.workflows.set(name, fn);
    }
    /**
     * Get a registered workflow function
     */
    static get(name) {
        return Workflow.workflows.get(name);
    }
    /**
     * Check if a workflow is registered
     */
    static has(name) {
        return Workflow.workflows.has(name);
    }
    /**
     * Clear all registered workflows (for testing)
     */
    static clear() {
        Workflow.workflows.clear();
    }
}
exports.Workflow = Workflow;
Workflow.workflows = new Map();
/**
 * Define a workflow
 */
function defineWorkflow(name, fn) {
    Workflow.register(name, fn);
}
/**
 * Workflow context helpers — these delegate to the worker bound to the context.
 */
class WorkflowHelpers {
    /** @internal Set the current workflow context for helpers */
    static setCurrentContext(ctx) {
        WorkflowHelpers._currentContext = ctx;
    }
    /** @internal Get the current workflow context */
    static getCurrentContext() {
        return WorkflowHelpers._currentContext;
    }
    /**
     * Schedule an activity — executes the activity locally on the same worker.
     */
    static async executeActivity(options) {
        const ctx = WorkflowHelpers._currentContext;
        if (ctx?._worker) {
            return ctx._worker.executeActivityLocal(options.activityType, options.input);
        }
        throw new Error('No worker bound to workflow context — use worker.executeWorkflow() for local execution');
    }
    /**
     * Sleep for a duration (milliseconds).
     */
    static async sleep(durationMs) {
        return new Promise(resolve => setTimeout(resolve, durationMs));
    }
    /**
     * Start a child workflow — executes locally on the same worker.
     */
    static async executeChildWorkflow(options) {
        const ctx = WorkflowHelpers._currentContext;
        if (ctx?._worker) {
            return ctx._worker.executeChildWorkflowLocal(options.workflowType, options.workflowId || `child-${ctx.workflowId}-${options.workflowType}`, options.input);
        }
        throw new Error('No worker bound to workflow context — use worker.executeWorkflow() for local execution');
    }
    /**
     * Get current workflow info.
     */
    static getInfo() {
        if (!WorkflowHelpers._currentContext) {
            throw new Error('No active workflow context — must be called from within a workflow');
        }
        return WorkflowHelpers._currentContext;
    }
}
exports.WorkflowHelpers = WorkflowHelpers;
WorkflowHelpers._currentContext = null;
//# sourceMappingURL=workflow.js.map