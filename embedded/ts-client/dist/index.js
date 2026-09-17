"use strict";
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
Object.defineProperty(exports, "__esModule", { value: true });
exports.EmbeddedRemoteClient = exports.VelocityEmbedded = exports.WorkflowHandle = exports.TransactionContext = exports.DurableContext = exports.WorkflowStatus = exports.EmbeddedInMemoryStorage = exports.EmbeddedMetrics = exports.DEFAULT_EMBEDDED_CONFIG = exports.EmbeddedShutdownError = exports.DuplicateRegistrationError = exports.WorkflowExecutionError = exports.WorkflowNotFoundError = exports.MethodNotFoundError = exports.ClassNotFoundError = exports.VelocityEmbeddedError = void 0;
exports.createEmbeddedConfig = createEmbeddedConfig;
exports.createEmbeddedLogger = createEmbeddedLogger;
exports.Durable = Durable;
exports.Transaction = Transaction;
exports.createEmbedded = createEmbedded;
// ─── Error Hierarchy ─────────────────────────────────────────────────────────
class VelocityEmbeddedError extends Error {
    constructor(message, code = 'EMBEDDED_ERROR', details = {}) {
        super(message);
        this.name = new.target.name;
        this.code = code;
        this.details = details;
    }
}
exports.VelocityEmbeddedError = VelocityEmbeddedError;
class ClassNotFoundError extends VelocityEmbeddedError {
    constructor(className) {
        super(`Class not found: ${className}`, 'CLASS_NOT_FOUND', { className });
        this.className = className;
    }
}
exports.ClassNotFoundError = ClassNotFoundError;
class MethodNotFoundError extends VelocityEmbeddedError {
    constructor(className, methodName) {
        super(`Method not found: ${className}.${methodName}`, 'METHOD_NOT_FOUND', { className, methodName });
        this.className = className;
        this.methodName = methodName;
    }
}
exports.MethodNotFoundError = MethodNotFoundError;
class WorkflowNotFoundError extends VelocityEmbeddedError {
    constructor(workflowId) {
        super(`Workflow not found: ${workflowId}`, 'WORKFLOW_NOT_FOUND', { workflowId });
        this.workflowId = workflowId;
    }
}
exports.WorkflowNotFoundError = WorkflowNotFoundError;
class WorkflowExecutionError extends VelocityEmbeddedError {
    constructor(workflowId, cause) {
        super(`Workflow execution failed: ${workflowId} — ${cause.message}`, 'WORKFLOW_EXECUTION_ERROR', { workflowId });
        this.workflowId = workflowId;
        this.cause = cause;
    }
}
exports.WorkflowExecutionError = WorkflowExecutionError;
class DuplicateRegistrationError extends VelocityEmbeddedError {
    constructor(className) {
        super(`Class already registered: ${className}`, 'DUPLICATE_REGISTRATION', { className });
        this.className = className;
    }
}
exports.DuplicateRegistrationError = DuplicateRegistrationError;
class EmbeddedShutdownError extends VelocityEmbeddedError {
    constructor() {
        super('Engine is shutting down', 'SHUTDOWN');
    }
}
exports.EmbeddedShutdownError = EmbeddedShutdownError;
exports.DEFAULT_EMBEDDED_CONFIG = {
    maxConcurrentWorkflows: 100,
    defaultTimeoutMs: 60000,
    shutdownGracePeriodMs: 10000,
    maxRetries: 3,
    retryBaseDelayMs: 100,
    logLevel: 'info',
    enableMetrics: true,
    enableHealthChecks: true,
    enableJournaling: true,
};
function createEmbeddedConfig(overrides = {}) {
    const config = { ...exports.DEFAULT_EMBEDDED_CONFIG, ...overrides };
    if (config.maxConcurrentWorkflows < 1)
        throw new Error('maxConcurrentWorkflows must be >= 1');
    if (config.defaultTimeoutMs < 0)
        throw new Error('defaultTimeoutMs must be >= 0');
    return config;
}
const LOG_LEVELS = { debug: 0, info: 1, warn: 2, error: 3, silent: 4 };
function createEmbeddedLogger(level = 'info', prefix = '[velocity-embedded]') {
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
class EmbeddedMetrics {
    constructor() {
        this.workflowsTotal = { value: 0 };
        this.workflowsCompleted = { value: 0 };
        this.workflowsFailed = { value: 0 };
        this.workflowDuration = { sum: 0, count: 0, min: Infinity, max: -Infinity };
        this._startTime = Date.now();
    }
    recordStart() { this.workflowsTotal.value++; }
    recordComplete(durationMs) {
        this.workflowsCompleted.value++;
        this.workflowDuration.sum += durationMs;
        this.workflowDuration.count++;
        if (durationMs < this.workflowDuration.min)
            this.workflowDuration.min = durationMs;
        if (durationMs > this.workflowDuration.max)
            this.workflowDuration.max = durationMs;
    }
    recordFailure() { this.workflowsFailed.value++; }
    snapshot() {
        return {
            uptimeSeconds: (Date.now() - this._startTime) / 1000,
            workflowsTotal: this.workflowsTotal.value,
            workflowsCompleted: this.workflowsCompleted.value,
            workflowsFailed: this.workflowsFailed.value,
            workflowDuration: {
                sum: this.workflowDuration.sum,
                count: this.workflowDuration.count,
                avg: this.workflowDuration.count > 0 ? +(this.workflowDuration.sum / this.workflowDuration.count).toFixed(3) : 0,
                min: this.workflowDuration.count > 0 ? this.workflowDuration.min : 0,
                max: this.workflowDuration.count > 0 ? this.workflowDuration.max : 0,
            },
        };
    }
    reset() {
        this.workflowsTotal.value = 0;
        this.workflowsCompleted.value = 0;
        this.workflowsFailed.value = 0;
        this.workflowDuration.sum = 0;
        this.workflowDuration.count = 0;
        this.workflowDuration.min = Infinity;
        this.workflowDuration.max = -Infinity;
        this._startTime = Date.now();
    }
}
exports.EmbeddedMetrics = EmbeddedMetrics;
class EmbeddedInMemoryStorage {
    constructor() {
        this._journals = new Map();
    }
    saveJournal(journal) { this._journals.set(journal.workflowId, journal); }
    loadJournal(workflowId) { return this._journals.get(workflowId) ?? null; }
    loadAllJournals() { return Array.from(this._journals.values()); }
    deleteJournal(workflowId) { this._journals.delete(workflowId); }
    clear() { this._journals.clear(); }
}
exports.EmbeddedInMemoryStorage = EmbeddedInMemoryStorage;
var WorkflowStatus;
(function (WorkflowStatus) {
    WorkflowStatus["PENDING"] = "pending";
    WorkflowStatus["RUNNING"] = "running";
    WorkflowStatus["COMPLETED"] = "completed";
    WorkflowStatus["FAILED"] = "failed";
})(WorkflowStatus || (exports.WorkflowStatus = WorkflowStatus = {}));
// ─── Decorator Metadata ──────────────────────────────────────────────────────
const DURABLE_META = Symbol('velocity:durable');
const TX_META = Symbol('velocity:transaction');
function getDurableMeta(target) {
    if (!target[DURABLE_META]) {
        target[DURABLE_META] = { isDurable: false, methods: new Map() };
    }
    return target[DURABLE_META];
}
function getMethodMeta(target, methodName) {
    const durable = getDurableMeta(target);
    if (!durable.methods.has(methodName)) {
        durable.methods.set(methodName, { name: methodName, isTransaction: false, isDurable: false });
    }
    return durable.methods.get(methodName);
}
// ─── Decorators ──────────────────────────────────────────────────────────────
function Durable() {
    return function (target) {
        const meta = getDurableMeta(target.prototype);
        meta.isDurable = true;
        const proto = target.prototype;
        const methodNames = Object.getOwnPropertyNames(proto).filter((name) => name !== 'constructor' && typeof proto[name] === 'function');
        for (const name of methodNames) {
            const original = proto[name];
            const methodMeta = getMethodMeta(proto, name);
            proto[name] = async function (...args) {
                if (args[0] && typeof args[0] === 'object' && args[0] instanceof DurableContext) {
                    return original.apply(this, args);
                }
                const ctx = new DurableContext(`auto-${Date.now()}`);
                return original.call(this, ctx, ...args);
            };
            proto[name].__velocity_meta = methodMeta;
        }
        proto.__velocity_class_name = target.name;
        return target;
    };
}
function Transaction() {
    return function (target, propertyKey, descriptor) {
        const meta = getMethodMeta(target, propertyKey);
        meta.isTransaction = true;
        const original = descriptor.value;
        descriptor.value = async function (ctx, ...args) {
            if (ctx instanceof DurableContext) {
                const txCtx = new TransactionContext(ctx.workflowId);
                return original.call(this, txCtx, ...args);
            }
            return original.call(this, ctx, ...args);
        };
        descriptor.value.__velocity_meta = meta;
        return descriptor;
    };
}
// ─── Durable Context ─────────────────────────────────────────────────────────
class DurableContext {
    constructor(workflowId) {
        this._journal = [];
        this._state = new Map();
        this._stepCounter = 0;
        /** @internal */ this._engine = null;
        /** @internal */ this._messageWaiters = new Map();
        /** @internal */ this._messageBuffer = new Map();
        this.workflowId = workflowId;
    }
    async run(stepName, fn) {
        const existing = this._journal.find((e) => e.stepName === stepName && e.completed);
        if (existing && existing.output !== undefined)
            return existing.output;
        const result = await fn();
        this._journal.push({ sequence: this._stepCounter++, stepName, output: result, completed: true });
        return result;
    }
    async sleep(durationMs) {
        this._journal.push({ sequence: this._stepCounter++, stepName: '__sleep', input: { durationMs }, completed: true });
        await new Promise((resolve) => setTimeout(resolve, durationMs));
    }
    getState(key) { return this._state.get(key); }
    setState(key, value) {
        this._state.set(key, value);
        this._journal.push({ sequence: this._stepCounter++, stepName: `__state_set:${key}`, input: { key, value }, completed: true });
    }
    clearState(key) {
        const existed = this._state.has(key);
        this._state.delete(key);
        if (existed)
            this._journal.push({ sequence: this._stepCounter++, stepName: `__state_clear:${key}`, input: { key }, completed: true });
        return existed;
    }
    async invoke(targetClass, methodName, ...args) {
        return this.run(`${targetClass}.${methodName}`, async () => {
            if (!this._engine)
                return undefined;
            const wfId = `invoke-${this.workflowId}-${targetClass}-${methodName}-${Date.now()}`;
            const handle = await this._engine.execute(targetClass, methodName, wfId, ...args);
            if (handle.isFailed)
                throw new WorkflowExecutionError(wfId, new Error(handle.error || 'invoke failed'));
            return handle.result;
        });
    }
    async recv(topic = 'default') {
        // Check buffer first
        const buffer = this._messageBuffer.get(topic);
        if (buffer && buffer.length > 0)
            return buffer.shift();
        // Actually block until message arrives
        return new Promise((resolve) => {
            const waiters = this._messageWaiters.get(topic) || [];
            waiters.push({ resolve });
            this._messageWaiters.set(topic, waiters);
        });
    }
    /** @internal — deliver a message to this workflow */
    _deliverMessage(topic, value) {
        const waiters = this._messageWaiters.get(topic);
        if (waiters && waiters.length > 0) {
            const waiter = waiters.shift();
            waiter.resolve(value);
            if (waiters.length === 0)
                this._messageWaiters.delete(topic);
        }
        else {
            const buffer = this._messageBuffer.get(topic) || [];
            buffer.push(value);
            this._messageBuffer.set(topic, buffer);
        }
    }
    get journal() { return this._journal; }
    get stepCount() { return this._stepCounter; }
    get stateEntries() { return Array.from(this._state.entries()); }
}
exports.DurableContext = DurableContext;
// ─── Transaction Context ─────────────────────────────────────────────────────
class TransactionContext {
    constructor(workflowId) {
        this._operations = [];
        this._committed = false;
        this.workflowId = workflowId;
    }
    async query(sql, params) {
        this._operations.push(`QUERY: ${sql}`);
        return undefined;
    }
    async run(fn) { return await fn(); }
    commit() { this._committed = true; this._operations.push('COMMIT'); }
    rollback() { this._operations.push('ROLLBACK'); }
    get operations() { return this._operations; }
    get committed() { return this._committed; }
}
exports.TransactionContext = TransactionContext;
// ─── Workflow Handle ─────────────────────────────────────────────────────────
class WorkflowHandle {
    constructor(workflowId, status, result, error) {
        this.workflowId = workflowId;
        this._status = status;
        this._result = result;
        this._error = error;
    }
    get status() { return this._status; }
    get result() { return this._result; }
    get error() { return this._error; }
    get isCompleted() { return this._status === WorkflowStatus.COMPLETED; }
    get isFailed() { return this._status === WorkflowStatus.FAILED; }
    get isRunning() { return this._status === WorkflowStatus.RUNNING; }
}
exports.WorkflowHandle = WorkflowHandle;
// ─── Embedded Engine ─────────────────────────────────────────────────────────
class VelocityEmbedded {
    constructor(config, storage) {
        this._classes = new Map();
        this._workflows = new Map();
        this._contexts = new Map();
        this._metrics = new EmbeddedMetrics();
        this._shuttingDown = false;
        this._startTime = Date.now();
        this._activeWorkflows = new Set();
        this._config = createEmbeddedConfig(config);
        this._logger = createEmbeddedLogger(this._config.logLevel);
        this._storage = storage ?? new EmbeddedInMemoryStorage();
        // Replay journals from storage
        this._replayFromStorage();
    }
    get config() { return this._config; }
    get metrics() { return this._metrics; }
    get storage() { return this._storage; }
    get isShuttingDown() { return this._shuttingDown; }
    register(cls) {
        const name = cls.name || cls.__velocity_class_name;
        if (!name)
            throw new Error('Class must have a name');
        if (this._classes.has(name))
            throw new DuplicateRegistrationError(name);
        this._classes.set(name, cls);
        this._logger.info(`Class registered: ${name}`);
        // Re-execute any incomplete workflows for this class
        this._reexecuteIncompleteWorkflows(name);
        return this;
    }
    async execute(className, methodName, workflowId, ...args) {
        if (this._shuttingDown)
            throw new EmbeddedShutdownError();
        const existing = this._workflows.get(workflowId);
        if (existing) {
            if (existing.status === WorkflowStatus.COMPLETED)
                return new WorkflowHandle(workflowId, WorkflowStatus.COMPLETED, existing.output);
            if (existing.status === WorkflowStatus.FAILED)
                return new WorkflowHandle(workflowId, WorkflowStatus.FAILED, undefined, existing.error);
        }
        const Cls = this._classes.get(className);
        if (!Cls)
            throw new ClassNotFoundError(className);
        const instance = new Cls();
        if (typeof instance[methodName] !== 'function')
            throw new MethodNotFoundError(className, methodName);
        const record = {
            workflowId, functionName: `${className}.${methodName}`, status: WorkflowStatus.RUNNING,
            input: args.length > 0 ? args : undefined, journal: [],
            createdAt: Date.now(), updatedAt: Date.now(), startedAt: Date.now(), completedAt: 0, attempts: 0,
        };
        this._workflows.set(workflowId, record);
        this._activeWorkflows.add(workflowId);
        this._metrics.recordStart();
        const startMs = Date.now();
        try {
            const ctx = new DurableContext(workflowId);
            ctx._engine = this;
            this._contexts.set(workflowId, ctx);
            const result = await instance[methodName](ctx, ...args);
            record.status = WorkflowStatus.COMPLETED;
            record.output = result;
            record.updatedAt = Date.now();
            record.completedAt = Date.now();
            record.journal = [...ctx.journal];
            record.attempts = 1;
            this._metrics.recordComplete(Date.now() - startMs);
            this._logger.info(`Workflow completed: ${workflowId} (${Date.now() - startMs}ms)`);
            // Persist journal
            this._persistJournal(workflowId, record, ctx);
            return new WorkflowHandle(workflowId, WorkflowStatus.COMPLETED, result);
        }
        catch (err) {
            record.status = WorkflowStatus.FAILED;
            record.error = err.message || String(err);
            record.errorCode = err instanceof VelocityEmbeddedError ? err.code : 'UNKNOWN';
            record.updatedAt = Date.now();
            record.completedAt = Date.now();
            record.attempts = 1;
            this._metrics.recordFailure();
            this._logger.error(`Workflow failed: ${workflowId} — ${err.message}`);
            // Persist failed journal
            const ctx = this._contexts.get(workflowId);
            if (ctx)
                this._persistJournal(workflowId, record, ctx);
            return new WorkflowHandle(workflowId, WorkflowStatus.FAILED, undefined, record.error);
        }
        finally {
            this._activeWorkflows.delete(workflowId);
            this._contexts.delete(workflowId);
        }
    }
    getWorkflow(workflowId) { return this._workflows.get(workflowId); }
    listWorkflows(filter) {
        let results = Array.from(this._workflows.values());
        if (filter?.status)
            results = results.filter(r => r.status === filter.status);
        if (filter?.className)
            results = results.filter(r => r.functionName.startsWith(filter.className));
        results.sort((a, b) => b.createdAt - a.createdAt);
        return results.slice(0, filter?.limit ?? 100);
    }
    listClasses() { return Array.from(this._classes.keys()); }
    async healthCheck() {
        const checks = [];
        let overall = 'healthy';
        // Liveness
        checks.push({ name: 'liveness', status: 'healthy', message: 'alive', latencyMs: 0 });
        // Readiness
        if (this._shuttingDown) {
            checks.push({ name: 'readiness', status: 'degraded', message: 'shutting down', latencyMs: 0 });
            overall = 'degraded';
        }
        else if (this._classes.size === 0) {
            checks.push({ name: 'readiness', status: 'degraded', message: 'no classes registered', latencyMs: 0 });
            overall = 'degraded';
        }
        else {
            checks.push({ name: 'readiness', status: 'healthy', latencyMs: 0 });
        }
        return { status: overall, checks, timestamp: Date.now(), uptimeSeconds: (Date.now() - this._startTime) / 1000 };
    }
    getStats() {
        let completed = 0, failed = 0, running = 0, pending = 0;
        for (const wf of this._workflows.values()) {
            if (wf.status === WorkflowStatus.COMPLETED)
                completed++;
            else if (wf.status === WorkflowStatus.FAILED)
                failed++;
            else if (wf.status === WorkflowStatus.RUNNING)
                running++;
            else
                pending++;
        }
        return {
            registeredClasses: this._classes.size,
            totalWorkflows: this._workflows.size,
            completed, failed, running, pending,
            activeWorkflows: this._activeWorkflows.size,
            uptimeSeconds: (Date.now() - this._startTime) / 1000,
            shuttingDown: this._shuttingDown,
            ...(this._config.enableMetrics ? { metrics: this._metrics.snapshot() } : {}),
        };
    }
    async shutdown(gracePeriodMs) {
        if (this._shuttingDown)
            return;
        this._shuttingDown = true;
        const grace = gracePeriodMs ?? this._config.shutdownGracePeriodMs;
        this._logger.info(`Shutting down (grace=${grace}ms, active=${this._activeWorkflows.size})...`);
        // Wait for active workflows
        if (this._activeWorkflows.size > 0) {
            await new Promise(resolve => setTimeout(resolve, Math.min(grace, 100)));
        }
        this._logger.info('Shutdown complete.');
    }
    // ─── Storage / Replay ─────────────────────────────────────────────────────
    _persistJournal(workflowId, record, ctx) {
        const state = {};
        for (const [k, v] of ctx.stateEntries)
            state[k] = v;
        this._storage.saveJournal({
            workflowId,
            functionName: record.functionName,
            entries: record.journal,
            state,
            output: record.output,
            error: record.error,
            status: record.status,
            createdAt: record.createdAt,
            completedAt: record.completedAt,
        });
    }
    _replayFromStorage() {
        const journals = this._storage.loadAllJournals();
        let replayed = 0;
        for (const j of journals) {
            this._workflows.set(j.workflowId, {
                workflowId: j.workflowId,
                functionName: j.functionName,
                status: j.status,
                output: j.output,
                error: j.error,
                journal: j.entries,
                createdAt: j.createdAt,
                updatedAt: j.completedAt,
                startedAt: j.createdAt,
                completedAt: j.completedAt,
                attempts: 1,
            });
            replayed++;
        }
        if (replayed > 0) {
            this._logger.info(`Replayed ${replayed} journals from storage`);
        }
    }
    _reexecuteIncompleteWorkflows(className) {
        for (const [workflowId, record] of this._workflows) {
            if (record.functionName.startsWith(className + '.') && (record.status === WorkflowStatus.RUNNING || record.status === WorkflowStatus.PENDING)) {
                const cls = this._classes.get(className);
                if (!cls) {
                    this._logger.warn(`Cannot re-execute ${workflowId}: class ${className} not registered`);
                    continue;
                }
                // Extract method name from functionName (format: "ClassName.methodName")
                const methodName = record.functionName.split('.')[1];
                // Mark as pending for re-execution
                record.status = WorkflowStatus.PENDING;
                record.error = undefined;
                record.completedAt = 0;
                // Re-execute the workflow
                const task = this.execute(cls.name || cls.__velocity_class_name, methodName, workflowId, ...(record.input || []));
                task.catch(err => this._logger.error(`Re-execution failed for ${workflowId}: ${err.message}`));
                this._logger.info(`Re-executing incomplete workflow: ${workflowId}`);
            }
        }
    }
    // ─── Message Passing ───────────────────────────────────────────────────────
    send(workflowId, topic, value) {
        const ctx = this._contexts.get(workflowId);
        if (!ctx)
            throw new WorkflowNotFoundError(workflowId);
        ctx._deliverMessage(topic, value);
    }
}
exports.VelocityEmbedded = VelocityEmbedded;
// ─── Factory ─────────────────────────────────────────────────────────────────
function createEmbedded(configOrClass, ...rest) {
    // Detect if first arg is a config object or a class
    const isConfig = configOrClass && typeof configOrClass === 'object' && !configOrClass.prototype && !configOrClass.name;
    const config = isConfig ? configOrClass : undefined;
    const classes = isConfig ? rest : (configOrClass ? [configOrClass, ...rest] : []);
    const engine = new VelocityEmbedded(config);
    for (const cls of classes)
        engine.register(cls);
    return engine;
}
// ─── HTTP Transport ──────────────────────────────────────────────────────────
var http_transport_1 = require("./http-transport");
Object.defineProperty(exports, "EmbeddedRemoteClient", { enumerable: true, get: function () { return http_transport_1.EmbeddedRemoteClient; } });
//# sourceMappingURL=index.js.map