"use strict";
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
var __createBinding = (this && this.__createBinding) || (Object.create ? (function(o, m, k, k2) {
    if (k2 === undefined) k2 = k;
    var desc = Object.getOwnPropertyDescriptor(m, k);
    if (!desc || ("get" in desc ? !m.__esModule : desc.writable || desc.configurable)) {
      desc = { enumerable: true, get: function() { return m[k]; } };
    }
    Object.defineProperty(o, k2, desc);
}) : (function(o, m, k, k2) {
    if (k2 === undefined) k2 = k;
    o[k2] = m[k];
}));
var __setModuleDefault = (this && this.__setModuleDefault) || (Object.create ? (function(o, v) {
    Object.defineProperty(o, "default", { enumerable: true, value: v });
}) : function(o, v) {
    o["default"] = v;
});
var __importStar = (this && this.__importStar) || (function () {
    var ownKeys = function(o) {
        ownKeys = Object.getOwnPropertyNames || function (o) {
            var ar = [];
            for (var k in o) if (Object.prototype.hasOwnProperty.call(o, k)) ar[ar.length] = k;
            return ar;
        };
        return ownKeys(o);
    };
    return function (mod) {
        if (mod && mod.__esModule) return mod;
        var result = {};
        if (mod != null) for (var k = ownKeys(mod), i = 0; i < k.length; i++) if (k[i] !== "default") __createBinding(result, mod, k[i]);
        __setModuleDefault(result, mod);
        return result;
    };
})();
Object.defineProperty(exports, "__esModule", { value: true });
exports.isDotNetAvailable = isDotNetAvailable;
exports.transpileCSharp = transpileCSharp;
exports.transpileCSharpRegex = transpileCSharpRegex;
exports.transpileCSharpFile = transpileCSharpFile;
exports.isCSharpFile = isCSharpFile;
const fs = __importStar(require("fs"));
const path = __importStar(require("path"));
const child_process_1 = require("child_process");
// ─── C# AST Transpiler (subprocess) ─────────────────────────────────────────
/** Path to the C# transpiler tool. */
function getTranspilerPath() {
    // Look for the transpiler relative to the migration toolkit
    const toolkitDir = path.resolve(__dirname, '..', '..');
    const projectRoot = path.resolve(toolkitDir, '..');
    return path.join(projectRoot, 'tools', 'temporal2velocity');
}
/**
 * Check if the .NET runtime is available for the C# AST transpiler.
 */
function isDotNetAvailable() {
    try {
        (0, child_process_1.execSync)('dotnet --version', { stdio: 'pipe' });
        return true;
    }
    catch {
        return false;
    }
}
/**
 * Transpile C# code using the Roslyn AST transpiler (subprocess).
 * Falls back to regex-based transpilation if .NET is not available.
 */
function transpileCSharp(sourceCode) {
    const transpilerDir = getTranspilerPath();
    // Try the AST-based transpiler first
    if (isDotNetAvailable() && fs.existsSync(path.join(transpilerDir, 'temporal2velocity.csproj'))) {
        try {
            // Write source to a temp file
            const tmpFile = path.join(transpilerDir, '_tmp_input.cs');
            fs.writeFileSync(tmpFile, sourceCode, 'utf-8');
            try {
                const output = (0, child_process_1.execSync)(`dotnet run --project "${transpilerDir}" -- --src "${tmpFile}"`, { encoding: 'utf-8', timeout: 30000, stdio: ['pipe', 'pipe', 'pipe'] });
                // Parse the output (the transpiler prints "Transpiled Code Output:\n<code>")
                const codeStart = output.indexOf('Transpiled Code Output:\n');
                const transpiledCode = codeStart >= 0
                    ? output.slice(codeStart + 'Transpiled Code Output:\n'.length)
                    : output;
                return {
                    output: transpiledCode.trim(),
                    astMode: true,
                    stats: {
                        usingDirectivesRewritten: 0,
                        memberAccessesRewritten: 0,
                        objectCreationsRewritten: 0,
                        attributesInjected: 0,
                        signalHandlersConverted: 0,
                        queryHandlersConverted: 0,
                        childWorkflowsConverted: 0,
                        versionGuardsRemoved: 0,
                        timerCallsConverted: 0,
                        totalReplacements: 0,
                    },
                };
            }
            finally {
                // Clean up temp file
                try {
                    fs.unlinkSync(tmpFile);
                }
                catch { }
            }
        }
        catch (err) {
            // Fall through to regex-based transpiler
            console.warn(`C# AST transpiler failed, falling back to regex: ${err.message}`);
        }
    }
    // Fallback: regex-based C# transpilation
    return transpileCSharpRegex(sourceCode);
}
// ─── Regex-Based C# Fallback Transpiler ──────────────────────────────────────
/**
 * Regex-based C# transpiler (fallback when .NET is not available).
 * Provides basic import/using rewrites and pattern replacements.
 */
function transpileCSharpRegex(sourceCode) {
    const stats = {
        usingDirectivesRewritten: 0,
        memberAccessesRewritten: 0,
        objectCreationsRewritten: 0,
        attributesInjected: 0,
        signalHandlersConverted: 0,
        queryHandlersConverted: 0,
        childWorkflowsConverted: 0,
        versionGuardsRemoved: 0,
        timerCallsConverted: 0,
        totalReplacements: 0,
    };
    let result = sourceCode;
    // Phase 1: Using directive rewrites
    const usingReplacements = [
        [/using\s+Temporalio\.Client\s*;/g, 'using Velocity.Workflow.Core;'],
        [/using\s+Temporalio\.Workflows\s*;/g, 'using Velocity.Workflow.Core;'],
        [/using\s+Temporalio\.Activities\s*;/g, 'using Velocity.Workflow.Core;'],
        [/using\s+Temporalio\.Exceptions\s*;/g, 'using Velocity.Workflow.Core;'],
        [/using\s+Temporalio\.Converters\s*;/g, '// Velocity uses built-in slab serialization'],
    ];
    for (const [pattern, replacement] of usingReplacements) {
        const before = result;
        result = result.replace(pattern, replacement);
        if (result !== before)
            stats.usingDirectivesRewritten++;
    }
    // Phase 2: Member access rewrites
    const memberReplacements = [
        [/DateTime\.UtcNow/g, 'WorkflowClock.UtcNow'],
        [/DateTime\.Now/g, 'WorkflowClock.UtcNow'],
        [/Guid\.NewGuid\(\)/g, 'WorkflowGuid.NewGuid()'],
        [/new\s+Random\(\)/g, 'new WorkflowRandom()'],
        [/Workflow\.Timer\.Sleep\(/g, 'await Task.Delay('],
    ];
    for (const [pattern, replacement] of memberReplacements) {
        const before = result;
        result = result.replace(pattern, replacement);
        if (result !== before)
            stats.memberAccessesRewritten++;
    }
    // Phase 3: Attribute injection
    if (result.includes('async Task') && !result.includes('[DurableWorkflow]')) {
        result = result.replace(/(\s*)(public\s+async\s+Task)/g, '$1[DurableWorkflow]\n$1$2');
        stats.attributesInjected++;
    }
    // Phase 4: Signal/Query handler conversion
    const beforeSignal = result;
    result = result.replace(/\[WorkflowSignal\]\s*(?:public\s+)?(?:async\s+)?(?:Task|void)\s+(\w+)/g, '[VelocitySignal("$1")]\n    public async Task $1');
    if (result !== beforeSignal)
        stats.signalHandlersConverted++;
    const beforeQuery = result;
    result = result.replace(/\[WorkflowQuery\]\s*(?:public\s+)?(?:async\s+)?(?:Task<[^>]+>|[^ (]+)\s+(\w+)/g, '[VelocityQuery("$1")]\n    public $1');
    if (result !== beforeQuery)
        stats.queryHandlersConverted++;
    // Phase 5: Child workflow conversion
    const beforeChild = result;
    result = result.replace(/Workflow\.ExecuteChildAsync<[^>]+>\(\s*(\w+)\s*,/g, 'await ctx.ExecuteChildWorkflowAsync($1,');
    if (result !== beforeChild)
        stats.childWorkflowsConverted++;
    // Phase 6: Version guard removal
    const beforeVersion = result;
    result = result.replace(/await\s+Workflow\.GetVersionAsync\([^)]+\);?/g, '// Stripped legacy version guard — Velocity uses slab schema evolution');
    result = result.replace(/Workflow\.GetVersion\([^)]+\);?/g, '// Stripped legacy version guard — Velocity uses slab schema evolution');
    if (result !== beforeVersion)
        stats.versionGuardsRemoved++;
    // Phase 7: Timer conversion
    const beforeTimer = result;
    result = result.replace(/Workflow\.Delay\(/g, 'Task.Delay(');
    if (result !== beforeTimer)
        stats.timerCallsConverted++;
    // Phase 8: ActivityOptions rewrite
    result = result.replace(/ActivityOptions\.Builder\(\)/g, 'VelocityActivityOptions()');
    stats.totalReplacements = stats.usingDirectivesRewritten +
        stats.memberAccessesRewritten + stats.objectCreationsRewritten +
        stats.attributesInjected + stats.signalHandlersConverted +
        stats.queryHandlersConverted + stats.childWorkflowsConverted +
        stats.versionGuardsRemoved + stats.timerCallsConverted;
    return {
        output: result,
        astMode: false,
        stats,
    };
}
// ─── Integration with Main Migration Pipeline ────────────────────────────────
/**
 * Transpile a C# file as part of the migration pipeline.
 * This is the main entry point for C# migration from the toolkit.
 */
function transpileCSharpFile(filePath) {
    const sourceCode = fs.readFileSync(filePath, 'utf-8');
    return transpileCSharp(sourceCode);
}
/**
 * Check if a file is a C# file.
 */
function isCSharpFile(filePath) {
    return path.extname(filePath).toLowerCase() === '.cs';
}
//# sourceMappingURL=csharp-bridge.js.map