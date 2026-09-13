/**
 * C# AST Transpiler Bridge
 *
 * Integrates the C# Roslyn-based AST transpiler (tools/temporal2velocity)
 * into the main migration toolkit. Provides a TypeScript API for invoking
 * the C# transpiler as a subprocess, and a fallback regex-based transpiler
 * for environments where .NET is not available.
 *
 * The C# AST transpiler provides superior results for C# inputs:
 *   - Proper syntax tree walking (no false matches in strings/comments)
 *   - Semantic-aware rewrites (type-qualified member access)
 *   - Attribute injection via syntax tree manipulation
 *   - Signal/query handler detection via attribute inspection
 */
/** Result of a C# transpilation. */
export interface CSharpTranspileResult {
    /** Transpiled output code. */
    output: string;
    /** Whether the AST-based transpiler was used (vs regex fallback). */
    astMode: boolean;
    /** Statistics from the transpilation. */
    stats: CSharpTranspileStats;
    /** Any error that occurred. */
    error?: string;
}
/** Statistics from transpilation. */
export interface CSharpTranspileStats {
    usingDirectivesRewritten: number;
    memberAccessesRewritten: number;
    objectCreationsRewritten: number;
    attributesInjected: number;
    signalHandlersConverted: number;
    queryHandlersConverted: number;
    childWorkflowsConverted: number;
    versionGuardsRemoved: number;
    timerCallsConverted: number;
    totalReplacements: number;
}
/**
 * Check if the .NET runtime is available for the C# AST transpiler.
 */
export declare function isDotNetAvailable(): boolean;
/**
 * Transpile C# code using the Roslyn AST transpiler (subprocess).
 * Falls back to regex-based transpilation if .NET is not available.
 */
export declare function transpileCSharp(sourceCode: string): CSharpTranspileResult;
/**
 * Regex-based C# transpiler (fallback when .NET is not available).
 * Provides basic import/using rewrites and pattern replacements.
 */
export declare function transpileCSharpRegex(sourceCode: string): CSharpTranspileResult;
/**
 * Transpile a C# file as part of the migration pipeline.
 * This is the main entry point for C# migration from the toolkit.
 */
export declare function transpileCSharpFile(filePath: string): CSharpTranspileResult;
/**
 * Check if a file is a C# file.
 */
export declare function isCSharpFile(filePath: string): boolean;
//# sourceMappingURL=csharp-bridge.d.ts.map