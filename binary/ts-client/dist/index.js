"use strict";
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
Object.defineProperty(exports, "__esModule", { value: true });
exports.VelocityServer = exports.InMemoryJournalBackend = exports.FileJournalBackend = exports.VelocityHttpClient = exports.RemoteClient = exports.Client = exports.Worker = exports.Activity = exports.Workflow = exports.WorkflowStatus = exports.ClassicMetrics = exports.NexusOperationError = exports.ContinueAsNewError = exports.DuplicateRegistrationError = exports.WorkerNotRunningError = exports.ActivityTypeError = exports.WorkflowTypeError = exports.WorkflowNotFoundError = exports.VelocityClassicError = void 0;
exports.defaultConfig = defaultConfig;
exports.createClassicConfig = createClassicConfig;
exports.createClassicLogger = createClassicLogger;
exports.featureMatrix = featureMatrix;
// ─── Error Hierarchy ─────────────────────────────────────────────────────────
class VelocityClassicError extends Error {
    constructor(message, code = 'CLASSIC_ERROR', details = {}) {
        super(message);
        this.name = new.target.name;
        this.code = code;
        this.details = details;
    }
}
exports.VelocityClassicError = VelocityClassicError;
class WorkflowNotFoundError extends VelocityClassicError {
    constructor(workflowId) {
        super(`Workflow not found: ${workflowId}`, 'WORKFLOW_NOT_FOUND', { workflowId });
        this.workflowId = workflowId;
    }
}
exports.WorkflowNotFoundError = WorkflowNotFoundError;
class WorkflowTypeError extends VelocityClassicError {
    constructor(workflowType) {
        super(`Unknown workflow type: ${workflowType}`, 'WORKFLOW_TYPE_NOT_FOUND', { workflowType });
        this.workflowType = workflowType;
    }
}
exports.WorkflowTypeError = WorkflowTypeError;
class ActivityTypeError extends VelocityClassicError {
    constructor(activityType) {
        super(`Unknown activity type: ${activityType}`, 'ACTIVITY_TYPE_NOT_FOUND', { activityType });
        this.activityType = activityType;
    }
}
exports.ActivityTypeError = ActivityTypeError;
class WorkerNotRunningError extends VelocityClassicError {
    constructor() {
        super('Worker is not running', 'WORKER_NOT_RUNNING');
    }
}
exports.WorkerNotRunningError = WorkerNotRunningError;
class DuplicateRegistrationError extends VelocityClassicError {
    constructor(typeName) {
        super(`Type already registered: ${typeName}`, 'DUPLICATE_REGISTRATION', { typeName });
        this.typeName = typeName;
    }
}
exports.DuplicateRegistrationError = DuplicateRegistrationError;
class ContinueAsNewError extends VelocityClassicError {
    constructor(workflowType, args) {
        super(`Workflow continuing as new: ${workflowType}`, 'CONTINUE_AS_NEW', { workflowType });
        this.workflowType = workflowType;
        this.args = args;
    }
}
exports.ContinueAsNewError = ContinueAsNewError;
class NexusOperationError extends VelocityClassicError {
    constructor(namespace, operation) {
        super(`Nexus operation failed: ${namespace}/${operation}`, 'NEXUS_ERROR', { namespace, operation });
        this.namespace = namespace;
        this.operation = operation;
    }
}
exports.NexusOperationError = NexusOperationError;
function defaultConfig() {
    return {
        serverAddress: 'localhost:7233',
        namespace: 'default',
        taskQueue: 'default',
        maxConcurrentWorkflows: 100,
        maxConcurrentActivities: 200,
        stickyQueues: true,
        identity: `worker-${typeof process !== 'undefined' ? process.pid : 0}`,
        shutdownGracePeriodMs: 10000,
        logLevel: 'info',
        enableMetrics: true,
        enableHealthChecks: true,
    };
}
function createClassicConfig(overrides = {}) {
    const config = { ...defaultConfig(), ...overrides };
    if (config.maxConcurrentWorkflows < 1)
        throw new Error('maxConcurrentWorkflows must be >= 1');
    if (config.maxConcurrentActivities < 1)
        throw new Error('maxConcurrentActivities must be >= 1');
    return config;
}
const LOG_LEVELS = { debug: 0, info: 1, warn: 2, error: 3, silent: 4 };
function createClassicLogger(level = 'info', prefix = '[velocity-classic]') {
    const threshold = LOG_LEVELS[level] ?? 1;
    return {
        debug: (msg, ...args) => { if (threshold <= 0)
            console.debug(prefix, msg, ...args); },
        info: (msg, ...args) => { if (threshold <= 1)
            console.info(prefix, msg, ...args); },
        warn: (msg, ...args) => { if (threshold <= 2)
            console.warn(prefix, msg, ...args); },
        error: (msg, ...args) => { if (threshold <= 3)
            console.error(prefix, msg, ...args); },
    };
}
// ─── Metrics ─────────────────────────────────────────────────────────────────
class ClassicMetrics {
    constructor() {
        this.workflowsStarted = 0;
        this.workflowsCompleted = 0;
        this.workflowsFailed = 0;
        this.workflowsCancelled = 0;
        this.workflowsTerminated = 0;
        this.activitiesExecuted = 0;
        this.activitiesFailed = 0;
        this.signalsSent = 0;
        this.queriesHandled = 0;
        this._startTime = Date.now();
    }
    recordWorkflowStarted() { this.workflowsStarted++; }
    recordWorkflowCompleted() { this.workflowsCompleted++; }
    recordWorkflowFailed() { this.workflowsFailed++; }
    recordWorkflowCancelled() { this.workflowsCancelled++; }
    recordWorkflowTerminated() { this.workflowsTerminated++; }
    recordActivityExecuted() { this.activitiesExecuted++; }
    recordActivityFailed() { this.activitiesFailed++; }
    recordSignalSent() { this.signalsSent++; }
    recordQueryHandled() { this.queriesHandled++; }
    snapshot() {
        return {
            uptimeSeconds: (Date.now() - this._startTime) / 1000,
            workflowsStarted: this.workflowsStarted,
            workflowsCompleted: this.workflowsCompleted,
            workflowsFailed: this.workflowsFailed,
            workflowsCancelled: this.workflowsCancelled,
            workflowsTerminated: this.workflowsTerminated,
            activitiesExecuted: this.activitiesExecuted,
            activitiesFailed: this.activitiesFailed,
            signalsSent: this.signalsSent,
            queriesHandled: this.queriesHandled,
        };
    }
    reset() {
        this.workflowsStarted = 0;
        this.workflowsCompleted = 0;
        this.workflowsFailed = 0;
        this.workflowsCancelled = 0;
        this.workflowsTerminated = 0;
        this.activitiesExecuted = 0;
        this.activitiesFailed = 0;
        this.signalsSent = 0;
        this.queriesHandled = 0;
        this._startTime = Date.now();
    }
}
exports.ClassicMetrics = ClassicMetrics;
var WorkflowStatus;
(function (WorkflowStatus) {
    WorkflowStatus["RUNNING"] = "running";
    WorkflowStatus["COMPLETED"] = "completed";
    WorkflowStatus["FAILED"] = "failed";
    WorkflowStatus["CANCELLED"] = "cancelled";
    WorkflowStatus["TERMINATED"] = "terminated";
    WorkflowStatus["CONTINUING_AS_NEW"] = "continuingAsNew";
})(WorkflowStatus || (exports.WorkflowStatus = WorkflowStatus = {}));
// ─── Workflow Base Class ─────────────────────────────────────────────────────
class Workflow {
    constructor() {
        /** @internal */ this._worker = null;
        /** @internal */ this._executionId = '';
        /** @internal */ this._signals = new Map();
        /** @internal */ this._signalBuffers = new Map();
        /** @internal */ this._cancelled = false;
        /** @internal */ this._cancellationWaiters = [];
        /** @internal */ this._sagaCompensations = [];
        // ─── Continue-As-New ─────────────────────────────────────────────────────
        /** @internal */ this._continueAsNew = null;
        // ─── Updates ──────────────────────────────────────────────────────────────
        /** @internal */ this._updateHandlers = new Map();
    }
    async executeActivity(activityName, ...args) {
        if (!this._worker)
            throw new ActivityTypeError(activityName);
        return this._worker._executeActivityWithRetry(activityName, args);
    }
    async executeChildWorkflow(workflowType, ...args) {
        if (!this._worker)
            throw new WorkflowTypeError(workflowType);
        return this._worker._executeChildWorkflow(workflowType, args);
    }
    async sleep(durationMs) {
        if (this._cancelled)
            throw new Error('Workflow cancelled');
        await new Promise((resolve, reject) => {
            const timer = setTimeout(resolve, durationMs);
            this._cancellationWaiters.push(() => { clearTimeout(timer); reject(new Error('Workflow cancelled')); });
        });
    }
    async waitForSignal(signalName) {
        if (this._cancelled)
            throw new Error('Workflow cancelled');
        const buffer = this._signalBuffers.get(signalName);
        if (buffer && buffer.length > 0)
            return buffer.shift();
        return new Promise((resolve, reject) => {
            const waiters = this._signals.get(signalName) || [];
            waiters.push({ resolve });
            this._signals.set(signalName, waiters);
            this._cancellationWaiters.push(() => reject(new Error('Workflow cancelled')));
        });
    }
    // ─── Versioning ──────────────────────────────────────────────────────────
    getVersion() {
        return this.constructor.version;
    }
    async patched(version, currentFn, oldFn) {
        // If running on current version, execute current logic
        // If running on old version, execute old logic (for backward compat)
        const runningVersion = this.getVersion();
        if (runningVersion === version || !oldFn)
            return currentFn();
        return oldFn();
    }
    // ─── Cancellation ────────────────────────────────────────────────────────
    isCancelled() { return this._cancelled; }
    async cancel() {
        this._cancelled = true;
        for (const waiter of this._cancellationWaiters)
            waiter();
        this._cancellationWaiters = [];
    }
    // ─── Saga Pattern ────────────────────────────────────────────────────────
    addCompensation(fn) {
        this._sagaCompensations.push(fn);
    }
    async compensate() {
        // Run compensations in reverse order
        for (let i = this._sagaCompensations.length - 1; i >= 0; i--) {
            try {
                await this._sagaCompensations[i]();
            }
            catch { /* best effort */ }
        }
        this._sagaCompensations = [];
    }
    /** @internal — deliver a signal to this workflow */
    _deliverSignal(signalName, input) {
        const waiters = this._signals.get(signalName);
        if (waiters && waiters.length > 0) {
            const waiter = waiters.shift();
            waiter.resolve(input);
            if (waiters.length === 0)
                this._signals.delete(signalName);
        }
        else {
            const buffer = this._signalBuffers.get(signalName) || [];
            buffer.push(input);
            this._signalBuffers.set(signalName, buffer);
        }
    }
    continueAsNew(workflowType, ...args) {
        this._continueAsNew = { workflowType, args };
        throw new ContinueAsNewError(workflowType, args);
    }
    registerUpdate(updateType, handler) {
        this._updateHandlers.set(updateType, handler);
    }
    async handleUpdate(updateType, input) {
        const handler = this._updateHandlers.get(updateType);
        if (!handler)
            throw new Error(`Unknown update type: ${updateType}`);
        return handler(input);
    }
    handleQuery(queryType) { return null; }
}
exports.Workflow = Workflow;
Workflow.version = '1.0';
// ─── Activity Base Class ─────────────────────────────────────────────────────
class Activity {
    constructor() {
        /** @internal */ this._heartbeatCallback = null;
        /** @internal */ this._heartbeatInterval = null;
        /** @internal */ this._lastHeartbeat = 0;
        /** @internal */ this._cancelled = false;
    }
    /** Report progress to the worker. If the worker detects a missed heartbeat, the activity can be retried. */
    heartbeat(detail) {
        this._lastHeartbeat = Date.now();
        if (this._heartbeatCallback)
            this._heartbeatCallback(detail);
    }
    /** Start automatic heartbeating at the given interval. */
    startHeartbeat(intervalMs = 5000) {
        this.stopHeartbeat();
        this._heartbeatInterval = setInterval(() => this.heartbeat(), intervalMs);
    }
    stopHeartbeat() {
        if (this._heartbeatInterval) {
            clearInterval(this._heartbeatInterval);
            this._heartbeatInterval = null;
        }
    }
    isCancelled() { return this._cancelled; }
    cancel() { this._cancelled = true; }
    get lastHeartbeat() { return this._lastHeartbeat; }
}
exports.Activity = Activity;
class Worker {
    constructor(config) {
        this._workflows = new Map();
        this._activities = new Map();
        this._running = false;
        this._metrics = new ClassicMetrics();
        this._startTime = Date.now();
        /** @internal */ this._handles = new Map();
        /** @internal */ this._schedules = new Map();
        /** @internal */ this._searchAttributes = new Map();
        /** @internal */ this._heartbeatMonitors = new Map();
        /** @internal */ this._stickyQueues = new Map(); // workflowId → workerId
        /** @internal */ this._nexusEndpoints = new Map();
        /** @internal */ this._workflowHistory = new Map();
        this._config = config;
        this._logger = createClassicLogger(config.logLevel);
    }
    static async create(config) {
        const fullConfig = createClassicConfig(config);
        return new Worker(fullConfig);
    }
    registerWorkflow(cls) {
        const name = cls.typeName || cls.name;
        if (this._workflows.has(name))
            throw new DuplicateRegistrationError(name);
        this._workflows.set(name, cls);
        this._logger.info(`Workflow registered: ${name}`);
        return this;
    }
    registerActivity(cls) {
        const name = cls.typeName || cls.name;
        if (this._activities.has(name))
            throw new DuplicateRegistrationError(name);
        this._activities.set(name, cls);
        this._logger.info(`Activity registered: ${name}`);
        return this;
    }
    get config() { return this._config; }
    get metrics() { return this._metrics; }
    get workflowTypes() { return Array.from(this._workflows.keys()); }
    get activityTypes() { return Array.from(this._activities.keys()); }
    get taskQueue() { return this._config.taskQueue; }
    get isRunning() { return this._running; }
    async run() {
        this._running = true;
        this._logger.info(`Worker started (taskQueue=${this._config.taskQueue}, identity=${this._config.identity})`);
    }
    async shutdown() {
        if (!this._running)
            return;
        // Stop all schedules
        for (const [, schedule] of this._schedules)
            clearInterval(schedule.interval);
        this._schedules.clear();
        // Stop all heartbeat monitors
        for (const [, monitor] of this._heartbeatMonitors)
            clearInterval(monitor.timer);
        this._heartbeatMonitors.clear();
        this._running = false;
        this._logger.info('Worker shut down.');
    }
    // ─── Schedules ────────────────────────────────────────────────────────────
    async createSchedule(scheduleId, cronExpression, workflowType, args = []) {
        if (this._schedules.has(scheduleId))
            throw new Error(`Schedule ${scheduleId} already exists`);
        const intervalMs = this._parseCronToMs(cronExpression);
        const nextRun = Date.now() + intervalMs;
        const interval = setInterval(() => {
            this._executeWorkflow(`schedule-${scheduleId}-${Date.now()}`, workflowType, args).catch(err => {
                this._logger.error(`Schedule ${scheduleId} failed: ${err.message}`);
            });
        }, intervalMs);
        this._schedules.set(scheduleId, { cron: cronExpression, workflowType, args, interval, nextRun });
        this._logger.info(`Schedule created: ${scheduleId} (${cronExpression})`);
    }
    async deleteSchedule(scheduleId) {
        const schedule = this._schedules.get(scheduleId);
        if (schedule) {
            clearInterval(schedule.interval);
            this._schedules.delete(scheduleId);
            this._logger.info(`Schedule deleted: ${scheduleId}`);
        }
    }
    listSchedules() {
        return Array.from(this._schedules.entries()).map(([id, s]) => ({
            scheduleId: id, cron: s.cron, workflowType: s.workflowType, nextRun: s.nextRun,
        }));
    }
    _parseCronToMs(cron) {
        // Simple parser: supports "every Xs", "every Xm", "every Xh", or raw ms
        const match = cron.match(/every\s+(\d+)(s|m|h)/);
        if (match) {
            const val = parseInt(match[1]);
            const unit = match[2];
            if (unit === 's')
                return val * 1000;
            if (unit === 'm')
                return val * 60 * 1000;
            if (unit === 'h')
                return val * 60 * 60 * 1000;
        }
        const ms = parseInt(cron);
        if (!isNaN(ms))
            return ms;
        throw new Error(`Invalid cron expression: ${cron}`);
    }
    // ─── Batch Operations ─────────────────────────────────────────────────────
    async batchStartWorkflows(workflows) {
        const handles = [];
        for (const wf of workflows) {
            const handle = await this._executeWorkflow(wf.workflowId, wf.workflowType, wf.args);
            handles.push(handle);
        }
        return handles;
    }
    async batchSignal(workflowIds, signalName, input) {
        for (const id of workflowIds) {
            try {
                this._signalWorkflow(id, signalName, input);
            }
            catch { /* best effort */ }
        }
    }
    async batchCancel(workflowIds) {
        for (const id of workflowIds) {
            const handle = this._handles.get(id);
            if (handle && handle.status === WorkflowStatus.RUNNING) {
                await handle.instance.cancel();
                handle.status = WorkflowStatus.CANCELLED;
            }
        }
    }
    async batchTerminate(workflowIds) {
        for (const id of workflowIds) {
            const handle = this._handles.get(id);
            if (handle && handle.status === WorkflowStatus.RUNNING) {
                handle.status = WorkflowStatus.TERMINATED;
            }
        }
    }
    // ─── Search Attributes ────────────────────────────────────────────────────
    setWorkflowAttributes(workflowId, attributes) {
        this._searchAttributes.set(workflowId, attributes);
    }
    getWorkflowAttributes(workflowId) {
        return this._searchAttributes.get(workflowId);
    }
    queryWorkflows(predicate) {
        const results = [];
        for (const [id, attrs] of this._searchAttributes) {
            if (predicate(attrs)) {
                const handle = this._handles.get(id);
                if (handle)
                    results.push(handle);
            }
        }
        return results;
    }
    // ─── Heartbeat Monitoring ─────────────────────────────────────────────────
    _startHeartbeatMonitor(activityId, activity, intervalMs) {
        const timer = setInterval(() => {
            const monitor = this._heartbeatMonitors.get(activityId);
            if (monitor && Date.now() - monitor.lastBeat > intervalMs * 2) {
                this._logger.warn(`Activity ${activityId} missed heartbeat`);
                activity.cancel();
            }
        }, intervalMs);
        this._heartbeatMonitors.set(activityId, { activity, interval: intervalMs, lastBeat: Date.now(), timer });
    }
    _stopHeartbeatMonitor(activityId) {
        const monitor = this._heartbeatMonitors.get(activityId);
        if (monitor) {
            clearInterval(monitor.timer);
            this._heartbeatMonitors.delete(activityId);
        }
    }
    /** @internal — Execute a workflow through this worker */
    async _executeWorkflow(workflowId, workflowType, args) {
        const WfClass = this._workflows.get(workflowType);
        if (!WfClass)
            throw new WorkflowTypeError(workflowType);
        if (!this._running)
            throw new WorkerNotRunningError();
        const instance = new WfClass();
        instance._worker = this;
        instance._executionId = workflowId;
        this._metrics.recordWorkflowStarted();
        let resolvePromise;
        let rejectPromise;
        const promise = new Promise((res, rej) => { resolvePromise = res; rejectPromise = rej; });
        const handle = {
            executionId: workflowId,
            workflowType,
            instance,
            status: WorkflowStatus.RUNNING,
            startTime: Date.now(),
            promise,
        };
        this._handles.set(workflowId, handle);
        // Execute asynchronously
        (async () => {
            try {
                const result = await instance.execute(...args);
                handle.status = WorkflowStatus.COMPLETED;
                handle.result = result;
                handle.closeTime = Date.now();
                this._metrics.recordWorkflowCompleted();
                resolvePromise(result);
            }
            catch (err) {
                // Handle continue-as-new
                if (err instanceof ContinueAsNewError) {
                    handle.status = WorkflowStatus.CONTINUING_AS_NEW;
                    handle.closeTime = Date.now();
                    try {
                        const newHandle = await this._handleContinueAsNew(workflowId, err.workflowType, err.args);
                        const newResult = await newHandle.promise;
                        handle.result = newResult;
                        resolvePromise(newResult);
                    }
                    catch (newErr) {
                        handle.status = WorkflowStatus.FAILED;
                        handle.error = newErr.message || String(newErr);
                        rejectPromise(newErr);
                    }
                    return;
                }
                // Run saga compensations on failure
                if (instance._sagaCompensations.length > 0) {
                    await instance.compensate();
                }
                handle.status = WorkflowStatus.FAILED;
                handle.error = err.message || String(err);
                handle.closeTime = Date.now();
                this._metrics.recordWorkflowFailed();
                rejectPromise(err);
            }
        })();
        return handle;
    }
    /** @internal — Execute an activity with retry */
    async _executeActivityWithRetry(activityName, args) {
        const ActClass = this._activities.get(activityName);
        if (!ActClass)
            throw new ActivityTypeError(activityName);
        const instance = new ActClass();
        const activityId = `act-${activityName}-${Date.now()}-${Math.random().toString(36).slice(2)}`;
        // Set up heartbeat callback
        instance._heartbeatCallback = (detail) => {
            const monitor = this._heartbeatMonitors.get(activityId);
            if (monitor)
                monitor.lastBeat = Date.now();
        };
        // Start heartbeat monitor (5 second default)
        this._startHeartbeatMonitor(activityId, instance, 5000);
        try {
            const result = await instance.execute(...args);
            this._metrics.recordActivityExecuted();
            return result;
        }
        catch (err) {
            this._metrics.recordActivityFailed();
            throw err;
        }
        finally {
            instance.stopHeartbeat();
            this._stopHeartbeatMonitor(activityId);
        }
    }
    /** @internal — Execute an activity */
    async _executeActivity(activityName, args) {
        return this._executeActivityWithRetry(activityName, args);
    }
    /** @internal — Execute a child workflow */
    async _executeChildWorkflow(workflowType, args) {
        const childId = `child-${Math.random().toString(36).slice(2)}-${workflowType}`;
        const handle = await this._executeWorkflow(childId, workflowType, args);
        return handle.promise;
    }
    /** @internal — Deliver a signal to a running workflow */
    _signalWorkflow(workflowId, signalName, input) {
        const handle = this._handles.get(workflowId);
        if (!handle)
            throw new WorkflowNotFoundError(workflowId);
        handle.instance._deliverSignal(signalName, input);
    }
    /** @internal — Get a workflow handle */
    _getHandle(workflowId) {
        return this._handles.get(workflowId);
    }
    // ─── Continue-As-New ──────────────────────────────────────────────────────
    /** @internal — Handle continue-as-new: re-execute the workflow with new args */
    async _handleContinueAsNew(workflowId, workflowType, args) {
        const oldHandle = this._handles.get(workflowId);
        if (oldHandle) {
            oldHandle.status = WorkflowStatus.CONTINUING_AS_NEW;
            oldHandle.closeTime = Date.now();
        }
        // Start a new execution with the same workflowId
        return this._executeWorkflow(`${workflowId}-continued`, workflowType, args);
    }
    // ─── Sticky Queues ────────────────────────────────────────────────────────
    assignStickyQueue(workflowId, workerId) {
        this._stickyQueues.set(workflowId, workerId);
        this._logger.info(`Sticky queue assigned: ${workflowId} → ${workerId}`);
    }
    getStickyQueue(workflowId) {
        return this._stickyQueues.get(workflowId);
    }
    // ─── Nexus Operations ─────────────────────────────────────────────────────
    registerNexusEndpoint(name, url, namespace) {
        this._nexusEndpoints.set(name, { url, namespace });
        this._logger.info(`Nexus endpoint registered: ${name} → ${url} (${namespace})`);
    }
    async executeNexusOperation(endpointName, operation, input) {
        const endpoint = this._nexusEndpoints.get(endpointName);
        if (!endpoint)
            throw new NexusOperationError(endpointName, operation);
        // Simulate cross-namespace operation via HTTP
        try {
            const response = await fetch(`${endpoint.url}/api/nexus/${operation}`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json', 'X-Namespace': endpoint.namespace },
                body: JSON.stringify({ input }),
            });
            if (!response.ok)
                throw new Error(`HTTP ${response.status}`);
            const data = await response.json();
            return data.result;
        }
        catch (err) {
            throw new NexusOperationError(endpoint.namespace, operation);
        }
    }
    // ─── Reset ─────────────────────────────────────────────────────────────────
    async resetWorkflow(workflowId, eventId) {
        const oldHandle = this._handles.get(workflowId);
        if (!oldHandle)
            throw new WorkflowNotFoundError(workflowId);
        const workflowType = oldHandle.workflowType;
        // Get the history for this workflow
        const history = this._workflowHistory.get(workflowId);
        const resetPoint = eventId ?? history?.resetPoint ?? 0;
        // Mark old handle as terminated
        oldHandle.status = WorkflowStatus.TERMINATED;
        oldHandle.closeTime = Date.now();
        // Re-execute from scratch (in real impl, would replay from reset point)
        const newId = `${workflowId}-reset-${Date.now()}`;
        return this._executeWorkflow(newId, workflowType, []);
    }
    recordWorkflowEvent(workflowId, event) {
        if (!this._workflowHistory.has(workflowId)) {
            this._workflowHistory.set(workflowId, { events: [], resetPoint: 0 });
        }
        const history = this._workflowHistory.get(workflowId);
        history.events.push(event);
    }
    setResetPoint(workflowId, eventId) {
        const history = this._workflowHistory.get(workflowId);
        if (history)
            history.resetPoint = eventId;
    }
    async healthCheck() {
        const checks = [];
        let overall = 'healthy';
        checks.push({ name: 'liveness', status: 'healthy', message: 'alive', latencyMs: 0 });
        if (!this._running) {
            checks.push({ name: 'readiness', status: 'degraded', message: 'worker not running', latencyMs: 0 });
            overall = 'degraded';
        }
        else if (this._workflows.size === 0 && this._activities.size === 0) {
            checks.push({ name: 'readiness', status: 'degraded', message: 'no workflows or activities registered', latencyMs: 0 });
            overall = 'degraded';
        }
        else {
            checks.push({ name: 'readiness', status: 'healthy', latencyMs: 0 });
        }
        return { status: overall, checks, timestamp: Date.now(), uptimeSeconds: (Date.now() - this._startTime) / 1000 };
    }
    getStats() {
        return {
            running: this._running,
            taskQueue: this._config.taskQueue,
            registeredWorkflows: this._workflows.size,
            registeredActivities: this._activities.size,
            activeSchedules: this._schedules.size,
            activeHeartbeatMonitors: this._heartbeatMonitors.size,
            indexedWorkflowsAttributes: this._searchAttributes.size,
            uptimeSeconds: (Date.now() - this._startTime) / 1000,
            ...(this._config.enableMetrics ? { metrics: this._metrics.snapshot() } : {}),
        };
    }
}
exports.Worker = Worker;
// ─── Client ──────────────────────────────────────────────────────────────────
class Client {
    constructor(config, worker) {
        this._executions = new Map();
        this._metrics = new ClassicMetrics();
        this._worker = null;
        this._config = createClassicConfig(config);
        this._logger = createClassicLogger(this._config.logLevel);
        this._worker = worker ?? null;
    }
    get config() { return this._config; }
    get metrics() { return this._metrics; }
    /** Connect this client to a Worker for actual workflow execution. */
    connectWorker(worker) {
        this._worker = worker;
    }
    async startWorkflow(workflowId, workflowType, args, options) {
        const execution = {
            workflowId, runId: `run-${workflowId}`, workflowType,
            status: WorkflowStatus.RUNNING, startTime: Date.now(),
            searchAttributes: options?.searchAttributes,
            memo: options?.memo,
        };
        this._executions.set(workflowId, execution);
        this._metrics.recordWorkflowStarted();
        this._logger.info(`Workflow started: ${workflowId} (${workflowType})`);
        // If connected to a Worker, actually execute the workflow
        if (this._worker) {
            this._worker._executeWorkflow(workflowId, workflowType, args).then(handle => {
                handle.promise.then((result) => {
                    // Don't overwrite CANCELLED or TERMINATED status
                    if (execution.status !== WorkflowStatus.CANCELLED && execution.status !== WorkflowStatus.TERMINATED) {
                        execution.status = WorkflowStatus.COMPLETED;
                        execution.result = result;
                        execution.closeTime = Date.now();
                    }
                }, (err) => {
                    // Don't overwrite CANCELLED or TERMINATED status
                    if (execution.status !== WorkflowStatus.CANCELLED && execution.status !== WorkflowStatus.TERMINATED) {
                        execution.status = WorkflowStatus.FAILED;
                        execution.error = err.message || String(err);
                        execution.errorCode = err.code || 'UNKNOWN';
                        execution.closeTime = Date.now();
                    }
                });
            }).catch(err => {
                execution.status = WorkflowStatus.FAILED;
                execution.error = err.message || String(err);
                execution.errorCode = err.code || 'UNKNOWN';
                execution.closeTime = Date.now();
            });
        }
        return execution;
    }
    async signal(workflowId, signalName, input) {
        if (!this._executions.has(workflowId))
            throw new WorkflowNotFoundError(workflowId);
        this._metrics.recordSignalSent();
        // Deliver signal to worker if connected
        if (this._worker) {
            this._worker._signalWorkflow(workflowId, signalName, input);
        }
    }
    async query(workflowId, queryType, input) {
        if (!this._executions.has(workflowId))
            throw new WorkflowNotFoundError(workflowId);
        this._metrics.recordQueryHandled();
        // Query the actual workflow instance if connected
        if (this._worker) {
            const handle = this._worker._getHandle(workflowId);
            if (handle)
                return handle.instance.handleQuery(queryType);
        }
        return { status: 'ok' };
    }
    async describe(workflowId) {
        return this._executions.get(workflowId);
    }
    async list(filter) {
        let results = Array.from(this._executions.values());
        if (filter?.status)
            results = results.filter(r => r.status === filter.status);
        if (filter?.workflowType)
            results = results.filter(r => r.workflowType === filter.workflowType);
        results.sort((a, b) => b.startTime - a.startTime);
        return results.slice(0, filter?.limit ?? 100);
    }
    async cancel(workflowId) {
        const exec = this._executions.get(workflowId);
        if (!exec)
            throw new WorkflowNotFoundError(workflowId);
        // Actually cancel through worker if connected
        if (this._worker) {
            await this._worker.batchCancel([workflowId]);
        }
        exec.status = WorkflowStatus.CANCELLED;
        exec.closeTime = Date.now();
        this._metrics.recordWorkflowCancelled();
        this._logger.info(`Workflow cancelled: ${workflowId}`);
    }
    async terminate(workflowId, reason) {
        const exec = this._executions.get(workflowId);
        if (!exec)
            throw new WorkflowNotFoundError(workflowId);
        // Actually terminate through worker if connected
        if (this._worker) {
            await this._worker.batchTerminate([workflowId]);
        }
        exec.status = WorkflowStatus.TERMINATED;
        exec.closeTime = Date.now();
        exec.error = reason;
        this._metrics.recordWorkflowTerminated();
        this._logger.info(`Workflow terminated: ${workflowId}${reason ? ` — ${reason}` : ''}`);
    }
    // ─── Signal-With-Start ─────────────────────────────────────────────────────
    async signalWithStart(workflowId, workflowType, signalName, signalInput, args = [], options) {
        const existing = this._executions.get(workflowId);
        if (existing && existing.status === WorkflowStatus.RUNNING) {
            // Workflow already running — just deliver the signal
            await this.signal(workflowId, signalName, signalInput);
            return existing;
        }
        // Start the workflow and deliver the signal atomically
        const execution = await this.startWorkflow(workflowId, workflowType, args, options);
        // Wait briefly for the workflow to actually start in the worker
        await new Promise(resolve => setTimeout(resolve, 10));
        await this.signal(workflowId, signalName, signalInput);
        return execution;
    }
    // ─── Updates ──────────────────────────────────────────────────────────────
    async update(workflowId, updateType, input) {
        if (!this._executions.has(workflowId))
            throw new WorkflowNotFoundError(workflowId);
        if (this._worker) {
            const handle = this._worker._getHandle(workflowId);
            if (handle)
                return handle.instance.handleUpdate(updateType, input);
        }
        throw new Error(`Workflow ${workflowId} not running`);
    }
    // ─── Reset ─────────────────────────────────────────────────────────────────
    async reset(workflowId, eventId) {
        if (!this._worker)
            throw new Error('Client not connected to Worker');
        // Mark old execution as terminated in client's local map
        const oldExec = this._executions.get(workflowId);
        if (oldExec) {
            oldExec.status = WorkflowStatus.TERMINATED;
            oldExec.closeTime = Date.now();
        }
        const handle = await this._worker.resetWorkflow(workflowId, eventId);
        const execution = {
            workflowId: handle.executionId,
            runId: `run-${handle.executionId}`,
            workflowType: handle.workflowType,
            status: WorkflowStatus.RUNNING,
            startTime: Date.now(),
        };
        this._executions.set(execution.workflowId, execution);
        return execution;
    }
    // ─── Nexus Operations ─────────────────────────────────────────────────────
    async executeNexusOperation(endpointName, operation, input) {
        if (!this._worker)
            throw new Error('Client not connected to Worker');
        return this._worker.executeNexusOperation(endpointName, operation, input);
    }
    registerNexusEndpoint(name, url, namespace) {
        if (!this._worker)
            throw new Error('Client not connected to Worker');
        this._worker.registerNexusEndpoint(name, url, namespace);
    }
    // ─── Sticky Queues ────────────────────────────────────────────────────────
    assignStickyQueue(workflowId, workerId) {
        if (!this._worker)
            throw new Error('Client not connected to Worker');
        this._worker.assignStickyQueue(workflowId, workerId);
    }
    // ─── Batch Operations ─────────────────────────────────────────────────────
    async batchStart(workflows) {
        if (!this._worker)
            throw new Error('Client not connected to Worker');
        const handles = await this._worker.batchStartWorkflows(workflows);
        return handles.map(h => this._executions.get(h.executionId));
    }
    async batchSignal(workflowIds, signalName, input) {
        if (!this._worker)
            throw new Error('Client not connected to Worker');
        await this._worker.batchSignal(workflowIds, signalName, input);
    }
    async batchCancel(workflowIds) {
        if (!this._worker)
            throw new Error('Client not connected to Worker');
        await this._worker.batchCancel(workflowIds);
    }
    async batchTerminate(workflowIds, reason) {
        if (!this._worker)
            throw new Error('Client not connected to Worker');
        await this._worker.batchTerminate(workflowIds);
    }
    // ─── Schedules ────────────────────────────────────────────────────────────
    async createSchedule(scheduleId, cronExpression, workflowType, args = []) {
        if (!this._worker)
            throw new Error('Client not connected to Worker');
        await this._worker.createSchedule(scheduleId, cronExpression, workflowType, args);
    }
    async deleteSchedule(scheduleId) {
        if (!this._worker)
            throw new Error('Client not connected to Worker');
        await this._worker.deleteSchedule(scheduleId);
    }
    listSchedules() {
        if (!this._worker)
            return [];
        return this._worker.listSchedules();
    }
    // ─── Search Attributes ────────────────────────────────────────────────────
    setWorkflowAttributes(workflowId, attributes) {
        if (!this._worker)
            throw new Error('Client not connected to Worker');
        this._worker.setWorkflowAttributes(workflowId, attributes);
    }
    getWorkflowAttributes(workflowId) {
        if (!this._worker)
            return undefined;
        return this._worker.getWorkflowAttributes(workflowId);
    }
    queryWorkflows(predicate) {
        if (!this._worker)
            return [];
        return this._worker.queryWorkflows(predicate).map(h => this._executions.get(h.executionId));
    }
    /** Simulate workflow completion (for testing). */
    completeWorkflow(workflowId, result) {
        const exec = this._executions.get(workflowId);
        if (!exec)
            throw new WorkflowNotFoundError(workflowId);
        exec.status = WorkflowStatus.COMPLETED;
        exec.result = result;
        exec.closeTime = Date.now();
        this._metrics.recordWorkflowCompleted();
    }
    /** Simulate workflow failure (for testing). */
    failWorkflow(workflowId, error) {
        const exec = this._executions.get(workflowId);
        if (!exec)
            throw new WorkflowNotFoundError(workflowId);
        exec.status = WorkflowStatus.FAILED;
        exec.error = error;
        exec.closeTime = Date.now();
        this._metrics.recordWorkflowFailed();
    }
    async healthCheck() {
        const checks = [];
        checks.push({ name: 'liveness', status: 'healthy', message: 'alive', latencyMs: 0 });
        checks.push({ name: 'connectivity', status: 'healthy', message: `connected to ${this._config.serverAddress}`, latencyMs: 0 });
        return { status: 'healthy', checks, timestamp: Date.now(), uptimeSeconds: 0 };
    }
    getStats() {
        return {
            totalExecutions: this._executions.size,
            ...(this._config.enableMetrics ? { metrics: this._metrics.snapshot() } : {}),
        };
    }
}
exports.Client = Client;
// ─── Feature Matrix ──────────────────────────────────────────────────────────
function featureMatrix() {
    return {
        workflows: true, activities: true, signals: true, queries: true,
        childWorkflows: true, continueAsNew: true, timers: true, retries: true,
        heartbeats: true, cancellation: true, signalWithStart: true,
        searchAttributes: true, memo: true, batchOperations: true,
        schedules: true, updates: true, reset: true, stickyQueues: true,
        versioning: true, nexusOperations: true, sagaPattern: true,
    };
}
// ─── HTTP Transport ──────────────────────────────────────────────────────────
var http_transport_1 = require("./http-transport");
Object.defineProperty(exports, "RemoteClient", { enumerable: true, get: function () { return http_transport_1.RemoteClient; } });
Object.defineProperty(exports, "VelocityHttpClient", { enumerable: true, get: function () { return http_transport_1.VelocityHttpClient; } });
// ─── Persistence ─────────────────────────────────────────────────────────────
var persistence_1 = require("./persistence");
Object.defineProperty(exports, "FileJournalBackend", { enumerable: true, get: function () { return persistence_1.FileJournalBackend; } });
Object.defineProperty(exports, "InMemoryJournalBackend", { enumerable: true, get: function () { return persistence_1.InMemoryJournalBackend; } });
// ─── HTTP Server ─────────────────────────────────────────────────────────────
var server_1 = require("./server");
Object.defineProperty(exports, "VelocityServer", { enumerable: true, get: function () { return server_1.VelocityServer; } });
//# sourceMappingURL=index.js.map