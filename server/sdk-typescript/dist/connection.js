"use strict";
/**
 * HTTP Connection to Velocity server
 */
Object.defineProperty(exports, "__esModule", { value: true });
exports.Connection = void 0;
class Connection {
    constructor(options) {
        let address = options.address;
        if (!address.startsWith('http://') && !address.startsWith('https://')) {
            const scheme = options.tls ? 'https' : 'http';
            address = `${scheme}://${address}`;
        }
        this.baseUrl = address.replace(/\/+$/, '');
        this.headers = {
            'Content-Type': 'application/json',
            ...options.headers,
        };
    }
    async request(method, path, body) {
        const url = `${this.baseUrl}${path}`;
        const controller = new AbortController();
        const timeout = setTimeout(() => controller.abort(), 30000); // 30s timeout
        try {
            const resp = await fetch(url, {
                method,
                headers: this.headers,
                body: body ? JSON.stringify(body) : undefined,
                signal: controller.signal,
            });
            const text = await resp.text();
            if (!resp.ok) {
                throw new Error(`HTTP ${resp.status}: ${text}`);
            }
            if (text.length === 0)
                return undefined;
            try {
                return JSON.parse(text);
            }
            catch {
                return text;
            }
        }
        finally {
            clearTimeout(timeout);
        }
    }
    async startWorkflow(params) {
        return this.request('POST', '/api/workflows', params);
    }
    async signalWorkflow(params) {
        await this.request('POST', `/api/workflows/${params.workflowId}/signal`, params);
    }
    async queryWorkflow(params) {
        return this.request('POST', `/api/workflows/${params.workflowId}/query`, params);
    }
    async terminateWorkflow(params) {
        await this.request('POST', `/api/workflows/${params.workflowId}/terminate`, params);
    }
    async cancelWorkflow(params) {
        await this.request('POST', `/api/workflows/${params.workflowId}/cancel`, params);
    }
    async describeWorkflow(params) {
        return this.request('GET', `/api/workflows/${params.workflowId}`);
    }
    async getWorkflowHistory(params) {
        try {
            return await this.request('GET', `/api/workflows/${params.workflowId}/history`);
        }
        catch {
            return [];
        }
    }
    async listWorkflows(namespace) {
        try {
            const resp = await this.request('GET', '/api/workflows');
            return resp?.workflows || [];
        }
        catch {
            return [];
        }
    }
    async healthCheck() {
        try {
            const resp = await this.request('GET', '/api/health');
            return resp?.status === 'healthy' || resp?.status === 'ok';
        }
        catch {
            return false;
        }
    }
    // Polling methods (for worker task processing)
    async pollWorkflowTaskQueue(_params) {
        // In HTTP mode, workflow tasks come from the REST API polling
        return null;
    }
    async pollActivityTaskQueue(_params) {
        // In HTTP mode, activity tasks come from the REST API polling
        return null;
    }
    async respondWorkflowTaskCompleted(_params) {
        // In HTTP mode, workflow task responses are sent via the REST API
    }
    async respondActivityTaskCompleted(_params) {
        // In HTTP mode, activity task responses are sent via the REST API
    }
    async respondActivityTaskFailed(_params) {
        // In HTTP mode, activity task failures are reported via the REST API
    }
    close() {
        // No-op for HTTP connections
    }
}
exports.Connection = Connection;
//# sourceMappingURL=connection.js.map