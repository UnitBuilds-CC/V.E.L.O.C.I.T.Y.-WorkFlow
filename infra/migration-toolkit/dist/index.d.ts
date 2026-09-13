/**
 * Velocity Migration Toolkit
 *
 * Converts workflows between SDK flavors:
 * - Temporal (Temporal SDK — direct migration)
 * - Server (Velocity Server — VCTP/UDP, replaces Temporal)
 * - Binary (Velocity Binary — HTTP/NMCP, replaces Restate)
 * - Embedded (Velocity Embedded — PostgreSQL, replaces DBOS)
 * - Python Runtime (Python Restate-compatible)
 *
 * Uses intermediate representation (IR) for flexible N×M conversions.
 * Performs real body transformation — not stubs.
 */
export type SDKFlavor = 'temporal' | 'server' | 'binary' | 'embedded' | 'python-runtime';
export interface MigrationOptions {
    source: SDKFlavor;
    target: SDKFlavor;
    preserveComments?: boolean;
    generateTests?: boolean;
}
export interface WorkflowIR {
    name: string;
    type: 'workflow' | 'activity' | 'service' | 'virtualObject';
    methods: MethodIR[];
    imports: string[];
    metadata: Record<string, any>;
}
export interface MethodIR {
    name: string;
    parameters: ParameterIR[];
    returnType: string;
    body: string;
    transformedBody: string;
    decorators: string[];
    contextUsage: ContextUsageIR[];
    isAsync: boolean;
}
export interface ParameterIR {
    name: string;
    type: string;
    optional: boolean;
    defaultValue?: string;
}
export interface ContextUsageIR {
    type: string;
    args: string[];
    rawMatch: string;
}
export declare function pythonToTsType(pyType: string): string;
export declare function tsToPyType(tsType: string): string;
export declare function transformBody(body: string, source: SDKFlavor, target: SDKFlavor): string;
/**
 * Parse Temporal TypeScript SDK workflows.
 * Handles: proxyActivities, executeActivity, defineWorkflow, defineSignal,
 * wf.sleep, wf.condition, wf.signalHandler, wf.queryHandler, and
 * standard Temporal workflow function patterns.
 */
export declare function parseTemporal(code: string): WorkflowIR[];
export declare function parseServer(code: string): WorkflowIR[];
export declare function parseBinary(code: string): WorkflowIR[];
export declare function parseEmbedded(code: string): WorkflowIR[];
export declare function parsePythonRuntime(code: string): WorkflowIR[];
export declare function generateServer(workflows: WorkflowIR[], source: SDKFlavor): string;
export declare function generateBinary(workflows: WorkflowIR[], source: SDKFlavor): string;
export declare function generateEmbedded(workflows: WorkflowIR[], source: SDKFlavor): string;
export declare function generatePythonRuntime(workflows: WorkflowIR[], source: SDKFlavor): string;
export declare function migrate(code: string, options: MigrationOptions): string;
export declare function getSupportedMigrations(): string[];
export declare function validateMigration(code: string, source: SDKFlavor): {
    valid: boolean;
    errors: string[];
};
//# sourceMappingURL=index.d.ts.map