"use strict";
/**
 * HTTP Transport for Velocity Embedded SDK
 * Connects to the Velocity Engine REST API using DBOS-compatible patterns
 */
Object.defineProperty(exports, "__esModule", { value: true });
exports.EmbeddedRemoteClient = void 0;
class EmbeddedRemoteClient {
    constructor(config) {
        this._baseUrl = config.baseUrl.replace(/\/$/, '');
        this._timeoutMs = config.timeoutMs ?? 30000;
        this._headers = {
            'Content-Type': 'application/json',
            ...config.headers,
        };
    }
    async _request(method, path, body) {
        const controller = new AbortController();
        const timer = setTimeout(() => controller.abort(), this._timeoutMs);
        try {
            const res = await fetch(`${this._baseUrl}${path}`, {
                method,
                headers: this._headers,
                body: body ? JSON.stringify(body) : undefined,
                signal: controller.signal,
            });
            if (!res.ok) {
                const text = await res.text();
                throw new Error(`HTTP ${res.status}: ${text}`);
            }
            const text = await res.text();
            if (!text)
                return {};
            return JSON.parse(text);
        }
        finally {
            clearTimeout(timer);
        }
    }
    /**
     * Start a workflow and return a handle to poll for results.
     * Maps to the engine's POST /api/workflows endpoint.
     */
    async startWorkflow(workflowName, workflowId, ...args) {
        const result = await this._request('POST', '/api/workflows', {
            workflow_type: workflowName,
            workflow_id: workflowId,
            task_queue: 'default',
            input: args,
        });
        const wfId = result.workflow_id || workflowId;
        return this._createHandle(wfId, workflowName);
    }
    /**
     * Resume an existing workflow handle by ID.
     */
    retrieveWorkflow(workflowId, workflowName = 'unknown') {
        return this._createHandle(workflowId, workflowName);
    }
    /**
     * List workflows with optional status filter.
     */
    async listWorkflows(filter) {
        const params = new URLSearchParams();
        if (filter?.status)
            params.append('status', filter.status);
        if (filter?.limit)
            params.append('limit', filter.limit.toString());
        const qs = params.toString() ? `?${params.toString()}` : '';
        return this._request('GET', `/api/workflows${qs}`);
    }
    /**
     * Send a message to a running workflow (signal).
     */
    async sendMessage(workflowId, topic, value) {
        await this._request('POST', `/api/workflows/${workflowId}/signal`, {
            signal_name: topic,
            input: value,
        });
    }
    /**
     * Health check.
     */
    async healthCheck() {
        try {
            await this._request('GET', '/api/health');
            return true;
        }
        catch {
            return false;
        }
    }
    _createHandle(workflowId, workflowName) {
        const self = this;
        return {
            workflowId,
            async getStatus() {
                const desc = await self._request('GET', `/api/workflows/${workflowId}`);
                return {
                    status: (desc.status || 'RUNNING').toUpperCase(),
                    workflowId,
                    workflowName,
                };
            },
            async getResult() {
                const desc = await self._request('GET', `/api/workflows/${workflowId}`);
                if (desc.status === 'FAILED') {
                    throw new Error(`Workflow failed: ${desc.error || 'unknown error'}`);
                }
                return desc.result;
            },
        };
    }
}
exports.EmbeddedRemoteClient = EmbeddedRemoteClient;
//# sourceMappingURL=http-transport.js.map