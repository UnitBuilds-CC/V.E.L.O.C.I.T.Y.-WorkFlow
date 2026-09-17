"use strict";
/**
 * HTTP Transport Layer for Velocity Binary SDK
 * Connects to the Velocity Engine REST API
 */
Object.defineProperty(exports, "__esModule", { value: true });
exports.RemoteClient = exports.VelocityHttpClient = void 0;
const index_1 = require("./index");
class VelocityHttpClient {
    constructor(config) {
        this._baseUrl = config.baseUrl.replace(/\/$/, ''); // Remove trailing slash
        this._timeoutMs = config.timeoutMs ?? 30000;
        this._headers = {
            'Content-Type': 'application/json',
            ...config.headers,
        };
    }
    async _request(method, path, body) {
        const url = `${this._baseUrl}${path}`;
        const controller = new AbortController();
        const timeoutId = setTimeout(() => controller.abort(), this._timeoutMs);
        try {
            const response = await fetch(url, {
                method,
                headers: this._headers,
                body: body ? JSON.stringify(body) : undefined,
                signal: controller.signal,
            });
            if (!response.ok) {
                const errorText = await response.text();
                throw new Error(`HTTP ${response.status}: ${errorText}`);
            }
            const text = await response.text();
            if (!text)
                return {};
            return JSON.parse(text);
        }
        finally {
            clearTimeout(timeoutId);
        }
    }
    async startWorkflow(workflowType, taskQueue, input) {
        const result = await this._request('POST', '/api/workflows', {
            workflow_type: workflowType,
            task_queue: taskQueue,
            input,
        });
        return {
            workflowId: result.workflow_id,
            runId: result.run_id,
        };
    }
    async signalWorkflow(workflowId, signalName, input) {
        await this._request('POST', `/api/workflows/${workflowId}/signal`, {
            signal_name: signalName,
            input,
        });
    }
    async queryWorkflow(workflowId, queryType, input) {
        const result = await this._request('POST', `/api/workflows/${workflowId}/query`, {
            query_type: queryType,
            input,
        });
        return result.result;
    }
    async terminateWorkflow(workflowId, reason) {
        await this._request('POST', `/api/workflows/${workflowId}/terminate`, {
            reason,
        });
    }
    async describeWorkflow(workflowId) {
        return await this._request('GET', `/api/workflows/${workflowId}`);
    }
    async listWorkflows(filter) {
        const params = new URLSearchParams();
        if (filter?.status)
            params.append('status', filter.status);
        if (filter?.limit)
            params.append('limit', filter.limit.toString());
        const queryString = params.toString() ? `?${params.toString()}` : '';
        return await this._request('GET', `/api/workflows${queryString}`);
    }
    async healthCheck() {
        try {
            await this._request('GET', '/api/health');
            return true;
        }
        catch {
            return false;
        }
    }
}
exports.VelocityHttpClient = VelocityHttpClient;
/**
 * Remote Client that connects to Velocity Engine via HTTP
 */
class RemoteClient {
    constructor(baseUrl, headers) {
        this._executions = new Map();
        this._http = new VelocityHttpClient({ baseUrl, headers });
    }
    async startWorkflow(workflowId, workflowType, args, options) {
        const result = await this._http.startWorkflow(workflowType, options?.taskQueue ?? 'default', args);
        const execution = {
            workflowId,
            runId: result.runId,
            workflowType,
            status: index_1.WorkflowStatus.RUNNING,
            startTime: Date.now(),
        };
        this._executions.set(workflowId, execution);
        return execution;
    }
    async signal(workflowId, signalName, input) {
        await this._http.signalWorkflow(workflowId, signalName, input);
    }
    async query(workflowId, queryType, input) {
        return await this._http.queryWorkflow(workflowId, queryType, input);
    }
    async cancel(workflowId) {
        const exec = this._executions.get(workflowId);
        if (exec) {
            exec.status = index_1.WorkflowStatus.CANCELLED;
            exec.closeTime = Date.now();
        }
        // Note: Engine doesn't have a cancel endpoint, so we just update local state
    }
    async terminate(workflowId, reason) {
        await this._http.terminateWorkflow(workflowId, reason);
        const exec = this._executions.get(workflowId);
        if (exec) {
            exec.status = index_1.WorkflowStatus.TERMINATED;
            exec.closeTime = Date.now();
            exec.error = reason;
        }
    }
    async describe(workflowId) {
        const local = this._executions.get(workflowId);
        if (local)
            return local;
        // Fetch from engine
        const remote = await this._http.describeWorkflow(workflowId);
        if (remote) {
            const execution = {
                workflowId,
                runId: remote.run_id || remote.runId,
                workflowType: remote.workflow_type || remote.workflowType,
                status: this._mapStatus(remote.status),
                startTime: remote.start_time || remote.startTime,
                closeTime: remote.close_time || remote.closeTime,
                result: remote.result,
                error: remote.error,
            };
            this._executions.set(workflowId, execution);
            return execution;
        }
        return undefined;
    }
    async list(filter) {
        const remoteWorkflows = await this._http.listWorkflows({
            status: filter?.status,
            limit: filter?.limit,
        });
        return remoteWorkflows.map((wf) => {
            const execution = {
                workflowId: wf.workflow_id || wf.workflowId,
                runId: wf.run_id || wf.runId,
                workflowType: wf.workflow_type || wf.workflowType,
                status: this._mapStatus(wf.status),
                startTime: wf.start_time || wf.startTime,
                closeTime: wf.close_time || wf.closeTime,
                result: wf.result,
                error: wf.error,
            };
            this._executions.set(execution.workflowId, execution);
            return execution;
        });
    }
    async healthCheck() {
        const healthy = await this._http.healthCheck();
        return {
            status: healthy ? 'healthy' : 'unhealthy',
            checks: [
                { name: 'connectivity', status: healthy ? 'healthy' : 'unhealthy', latencyMs: 0 },
            ],
            timestamp: Date.now(),
        };
    }
    _mapStatus(status) {
        const statusMap = {
            'running': index_1.WorkflowStatus.RUNNING,
            'completed': index_1.WorkflowStatus.COMPLETED,
            'failed': index_1.WorkflowStatus.FAILED,
            'cancelled': index_1.WorkflowStatus.CANCELLED,
            'terminated': index_1.WorkflowStatus.TERMINATED,
        };
        return statusMap[status.toLowerCase()] || index_1.WorkflowStatus.RUNNING;
    }
}
exports.RemoteClient = RemoteClient;
//# sourceMappingURL=http-transport.js.map