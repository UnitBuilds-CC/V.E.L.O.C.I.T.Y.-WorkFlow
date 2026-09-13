/**
 * Auto-Implement Engine
 *
 * Scans a codebase for non-durable workflow patterns and automatically converts
 * them to durable Velocity workflows. Detects common patterns from frameworks
 * like Express, Fastify, NestJS, plain async services, and retry-heavy code,
 * then rewrites them as durable workflows.
 *
 * Detection patterns:
 *   - Express/Fastify route handlers with async logic → durable workflow + activities
 *   - Classes with retry/circuit-breaker patterns → durable workflow with retry
 *   - Async service classes with sequential calls → durable workflow
 *   - Functions with manual compensation/rollback → durable workflow with undo
 *   - Scheduled job handlers → durable workflow with timer
 *   - State machine implementations → durable workflow with signals
 */
import { SDKFlavor } from './index';
/** A detected pattern in source code that can be converted to a durable workflow. */
export interface DetectedPattern {
    /** Pattern type identifier. */
    type: PatternType;
    /** Confidence 0.0–1.0. */
    confidence: number;
    /** The matched code region. */
    codeRegion: string;
    /** Start line in the file. */
    startLine: number;
    /** End line in the file. */
    endLine: number;
    /** Extracted entities (function names, class names, etc.). */
    entities: string[];
    /** Human-readable description of what was detected. */
    description: string;
}
export type PatternType = 'express-route' | 'fastify-route' | 'nestjs-controller' | 'retry-pattern' | 'compensation-pattern' | 'async-service' | 'scheduled-job' | 'state-machine' | 'saga-pattern' | 'event-handler' | 'temporal-workflow' | 'restate-service' | 'dbos-transaction' | 'search-attributes' | 'queue-operation' | 'http-handler' | 'update-handler' | 'continue-as-new' | 'idempotency';
/** Result of auto-implementing a single file. */
export interface AutoImplementFileResult {
    sourcePath: string;
    outputPath?: string;
    success: boolean;
    error?: string;
    patternsDetected?: string[];
    generatedWorkflows?: number;
}
/** Result of a full auto-implement run. */
export interface AutoImplementResult {
    filesScanned: number;
    candidatesFound: number;
    converted: number;
    failed: number;
    outputDir: string;
    results: AutoImplementFileResult[];
    durationMs: number;
}
/** Options for auto-implement. */
export interface AutoImplementOptions {
    sourceDir: string;
    outputDir: string;
    targetFlavor: SDKFlavor;
    dryRun?: boolean;
    generateTests?: boolean;
}
/**
 * Auto-implement: scan a codebase for non-durable workflow patterns
 * and convert them to durable Velocity workflows.
 */
export declare function autoImplement(options: AutoImplementOptions): AutoImplementResult;
//# sourceMappingURL=auto-implement.d.ts.map