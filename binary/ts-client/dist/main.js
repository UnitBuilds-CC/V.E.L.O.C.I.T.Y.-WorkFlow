"use strict";
/**
 * Velocity Binary — Main Entry Point
 *
 * Starts the worker and HTTP server for benchmarking.
 */
Object.defineProperty(exports, "__esModule", { value: true });
const index_1 = require("./index");
const server_1 = require("./server");
// ─── Benchmark Workflow ──────────────────────────────────────────────────────
class BenchmarkWorkflow extends index_1.Workflow {
    async execute(input) {
        const steps = [];
        // Step 1: Process
        const processed = await this.executeActivity('processActivity', input);
        steps.push('processed');
        // Step 2: Validate
        const validated = await this.executeActivity('validateActivity', processed);
        steps.push('validated');
        // Step 3: Finalize
        const finalized = await this.executeActivity('finalizeActivity', validated);
        steps.push('finalized');
        return { result: finalized, steps };
    }
}
BenchmarkWorkflow.typeName = 'benchmarkWorkflow';
// ─── Activities ──────────────────────────────────────────────────────────────
class ProcessActivity extends index_1.Activity {
    async execute(input) {
        // Simulate some processing
        return `processed-${input}-${Date.now()}`;
    }
}
ProcessActivity.typeName = 'processActivity';
class ValidateActivity extends index_1.Activity {
    async execute(input) {
        // Simulate validation
        return `validated-${input}`;
    }
}
ValidateActivity.typeName = 'validateActivity';
class FinalizeActivity extends index_1.Activity {
    async execute(input) {
        // Simulate finalization
        return `finalized-${input}`;
    }
}
FinalizeActivity.typeName = 'finalizeActivity';
// ─── Main ────────────────────────────────────────────────────────────────────
async function main() {
    console.log('[Velocity Binary] Starting...');
    // Create worker
    const worker = await index_1.Worker.create({
        taskQueue: 'benchmark',
        logLevel: 'info',
        maxConcurrentWorkflows: 100,
        maxConcurrentActivities: 200,
    });
    // Register workflows and activities
    worker.registerWorkflow(BenchmarkWorkflow);
    worker.registerActivity(ProcessActivity);
    worker.registerActivity(ValidateActivity);
    worker.registerActivity(FinalizeActivity);
    console.log('[Velocity Binary] Worker created');
    console.log(`[Velocity Binary] Workflows: ${worker.workflowTypes.join(', ')}`);
    console.log(`[Velocity Binary] Activities: ${worker.activityTypes.join(', ')}`);
    // Start worker
    await worker.run();
    console.log('[Velocity Binary] Worker running');
    // Create and start HTTP server
    const server = new server_1.VelocityServer({
        port: 8083,
        host: '0.0.0.0',
        worker,
    });
    await server.start();
    console.log(`[Velocity Binary] HTTP server listening on ${server.host}:${server.port}`);
}
main().catch((err) => {
    console.error('[Velocity Binary] Fatal error:', err);
    process.exit(1);
});
//# sourceMappingURL=main.js.map