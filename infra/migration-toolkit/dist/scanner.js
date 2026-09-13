"use strict";
/**
 * Directory scanner, framework auto-detection, and bulk conversion engine.
 *
 * Scans entire projects for workflow files, detects the source framework
 * (Temporal, Restate, DBOS, or Velocity flavor), and performs bulk migration
 * with dependency resolution across files.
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
exports.scanProject = scanProject;
exports.detectFramework = detectFramework;
exports.detectProjectFramework = detectProjectFramework;
exports.bulkMigrate = bulkMigrate;
const fs = __importStar(require("fs"));
const path = __importStar(require("path"));
const index_1 = require("./index");
// ─── File Discovery ──────────────────────────────────────────────────────────
/** Supported source file extensions for migration. */
const WORKFLOW_EXTENSIONS = new Set([
    '.ts', '.tsx', '.js', '.jsx',
    '.py',
    '.go',
    '.java',
    '.rs',
    '.php',
    '.rb',
    '.cs',
]);
/** Directories to skip during scanning. */
const SKIP_DIRS = new Set([
    'node_modules', '.git', '.svn', '.hg', 'dist', 'build', 'target',
    'bin', 'obj', '.next', '.nuxt', '__pycache__', '.venv', 'venv',
    'vendor', '.cargo', '.gradle', '.maven',
]);
/**
 * Recursively scan a directory for workflow-related source files.
 * Skips node_modules, .git, build artifacts, etc.
 */
function scanProject(rootDir) {
    const files = [];
    let totalFilesScanned = 0;
    function walk(dir) {
        let entries;
        try {
            entries = fs.readdirSync(dir, { withFileTypes: true });
        }
        catch {
            return; // Permission denied or inaccessible directory
        }
        for (const entry of entries) {
            const name = entry.name;
            const fullPath = path.join(dir, name);
            if (entry.isDirectory()) {
                if (SKIP_DIRS.has(name) || name.startsWith('.'))
                    continue;
                walk(fullPath);
                continue;
            }
            if (!entry.isFile())
                continue;
            totalFilesScanned++;
            const ext = path.extname(name).toLowerCase();
            if (!WORKFLOW_EXTENSIONS.has(ext))
                continue;
            // Quick content check: does the file contain workflow-like patterns?
            let content;
            try {
                content = fs.readFileSync(fullPath, 'utf-8');
            }
            catch {
                continue;
            }
            if (!looksLikeWorkflow(content, ext))
                continue;
            const stat = fs.statSync(fullPath);
            files.push({
                filePath: fullPath,
                relativePath: path.relative(rootDir, fullPath),
                extension: ext,
                sizeBytes: stat.size,
            });
        }
    }
    walk(rootDir);
    const byExtension = {};
    for (const f of files) {
        if (!byExtension[f.extension])
            byExtension[f.extension] = [];
        byExtension[f.extension].push(f);
    }
    return { rootDir, files, byExtension, totalFilesScanned };
}
/** Import patterns that identify each framework. */
const FRAMEWORK_SIGNATURES = {
    'temporal': {
        flavor: 'temporal',
        patterns: [
            /from\s+['"]@temporalio\//,
            /from\s+['"]temporalio/,
            /import\s+.*['"]go\.temporal\.io/,
            /using\s+Temporal\.Sdk/,
            /from\s+temporalio\s+import/,
            /Temporal::new/,
            /workflow\.Context/,
            /workflow\.ExecuteActivity/,
            /workflow\.searchAttributes\(/,
            /workflow\.getMemo\(/,
            /@workflow\.update/,
            /workflow\.continueAsNew\(/,
        ],
    },
    'restate': {
        flavor: 'binary',
        patterns: [
            /from\s+['"]@restatedev\//,
            /import\s+restate/,
            /from\s+restate\s+import/,
            /restate\.service/,
            /restate\.handler/,
            /ctx\.run\(/,
            /ctx\.invoke\(/,
            /\[restate::service\]/,
            /restate_sdk/,
            /ctx\.idempotencyKey/,
            /restate\.ServiceClient/,
        ],
    },
    'dbos': {
        flavor: 'embedded',
        patterns: [
            /from\s+['"]@dbos-inc\//,
            /from\s+dbos\s+import/,
            /import\s+dbos/,
            /@DBOS\.(workflow|transaction)/,
            /@dbos\.(workflow|transaction)/,
            /DBOS\.sleep/,
            /DBOS\.recv/,
            /dbos\.transaction/,
            /DBOS\.enqueue\(/,
            /DBOS\.dequeue\(/,
            /@DBOS\.httpHandler/,
        ],
    },
    'velocity-server': {
        flavor: 'server',
        patterns: [
            /from\s+['"]@velocity-workflow\/server/,
            /from\s+['"]velocity_sdk.*server/,
            /extends\s+Workflow/,
            /this\.executeActivity\(/,
            /this\.waitForSignal\(/,
        ],
    },
    'velocity-binary': {
        flavor: 'binary',
        patterns: [
            /from\s+['"]@velocity-workflow\/binary/,
            /from\s+['"]velocity_sdk.*binary/,
            /VirtualObject/,
            /ctx\.sleep\(/,
        ],
    },
    'velocity-embedded': {
        flavor: 'embedded',
        patterns: [
            /from\s+['"]@velocity-workflow\/embedded/,
            /from\s+['"]velocity_sdk.*embedded/,
            /@Durable/,
            /WorkflowHelpers\./,
        ],
    },
};
/**
 * Auto-detect the source framework by scanning imports and patterns in code.
 * Can analyze a single file or an entire project directory.
 */
function detectFramework(source, extension) {
    const scores = {};
    for (const [name, config] of Object.entries(FRAMEWORK_SIGNATURES)) {
        scores[name] = { score: 0, evidence: [] };
        for (const pattern of config.patterns) {
            const matches = source.match(new RegExp(pattern, 'gm'));
            if (matches) {
                scores[name].score += matches.length;
                scores[name].evidence.push(...matches.slice(0, 3).map(m => m.trim()));
            }
        }
    }
    // Find the best match
    let best = '';
    let bestScore = 0;
    for (const [name, data] of Object.entries(scores)) {
        if (data.score > bestScore) {
            best = name;
            bestScore = data.score;
        }
    }
    if (bestScore === 0) {
        return { framework: 'server', confidence: 0, evidence: ['No framework signatures detected'] };
    }
    const totalScore = Object.values(scores).reduce((s, d) => s + d.score, 0);
    const confidence = Math.min(1.0, bestScore / Math.max(totalScore, 1));
    return {
        framework: FRAMEWORK_SIGNATURES[best].flavor,
        confidence,
        evidence: scores[best].evidence.slice(0, 5),
    };
}
/**
 * Detect framework for an entire project by scanning all source files.
 * Returns the aggregate detection result.
 */
function detectProjectFramework(rootDir) {
    const scan = scanProject(rootDir);
    const allEvidence = [];
    const scores = {};
    for (const file of scan.files) {
        try {
            const content = fs.readFileSync(file.filePath, 'utf-8');
            const result = detectFramework(content, file.extension);
            if (result.confidence > 0) {
                scores[result.framework] = (scores[result.framework] || 0) + result.confidence;
                allEvidence.push(...result.evidence.map(e => `${file.relativePath}: ${e}`));
            }
        }
        catch {
            continue;
        }
    }
    let best = 'server';
    let bestScore = 0;
    for (const [flavor, score] of Object.entries(scores)) {
        if (score > bestScore) {
            best = flavor;
            bestScore = score;
        }
    }
    const totalScore = Object.values(scores).reduce((s, n) => s + n, 0);
    return {
        framework: best,
        confidence: totalScore > 0 ? bestScore / totalScore : 0,
        evidence: allEvidence.slice(0, 10),
    };
}
/**
 * Perform bulk migration of an entire project directory.
 * Auto-detects framework if source is 'auto', scans for workflow files,
 * and migrates each one to the target flavor.
 */
function bulkMigrate(options) {
    const startTime = Date.now();
    const results = [];
    // Scan the project
    const scan = scanProject(options.sourceDir);
    // Detect framework if auto
    let sourceFlavor;
    if (options.source === 'auto') {
        const detection = detectProjectFramework(options.sourceDir);
        sourceFlavor = detection.framework;
        if (detection.confidence < 0.3) {
            console.warn(`Warning: Low confidence (${detection.confidence.toFixed(2)}) in framework detection`);
        }
    }
    else {
        sourceFlavor = options.source;
    }
    // Migrate each discovered file
    let migrated = 0;
    let failed = 0;
    let skipped = 0;
    for (const file of scan.files) {
        try {
            const content = fs.readFileSync(file.filePath, 'utf-8');
            // Per-file auto-detection override
            let fileFlavor = sourceFlavor;
            if (options.source === 'auto') {
                const fileDetection = detectFramework(content, file.extension);
                if (fileDetection.confidence > 0.5) {
                    fileFlavor = fileDetection.framework;
                }
            }
            // Skip if source == target
            if (fileFlavor === options.target) {
                skipped++;
                results.push({ sourcePath: file.relativePath, success: true, detectedFramework: fileFlavor });
                continue;
            }
            // Perform migration
            const migratedCode = (0, index_1.migrate)(content, {
                source: fileFlavor,
                target: options.target,
                preserveComments: options.preserveComments,
                generateTests: options.generateTests,
            });
            if (!options.dryRun) {
                // Compute output path
                const relPath = path.relative(options.sourceDir, file.filePath);
                const outputPath = path.join(options.outputDir, relPath);
                // Ensure output directory exists
                fs.mkdirSync(path.dirname(outputPath), { recursive: true });
                fs.writeFileSync(outputPath, migratedCode, 'utf-8');
            }
            migrated++;
            results.push({
                sourcePath: file.relativePath,
                outputPath: options.dryRun ? undefined : path.join(options.outputDir, file.relativePath),
                success: true,
                detectedFramework: fileFlavor,
                transformationsApplied: countTransformations(content, migratedCode),
            });
        }
        catch (err) {
            failed++;
            results.push({
                sourcePath: file.relativePath,
                success: false,
                error: err.message || String(err),
                detectedFramework: sourceFlavor,
            });
        }
    }
    return {
        totalFiles: scan.files.length,
        migrated,
        failed,
        skipped,
        results,
        sourceFramework: sourceFlavor,
        targetFramework: options.target,
        durationMs: Date.now() - startTime,
    };
}
// ─── Internal Helpers ────────────────────────────────────────────────────────
/**
 * Quick heuristic check: does this file contain workflow-like patterns?
 */
function looksLikeWorkflow(content, ext) {
    const indicators = [
        // Temporal
        /@temporalio/, /temporalio/, /workflow\.Context/, /WorkflowMethod/,
        /ExecuteActivity/, /SignalMethod/, /QueryMethod/,
        // Restate
        /@restatedev/, /restate/, /ctx\.run\(/, /ctx\.invoke\(/,
        // DBOS
        /@DBOS/, /dbos\.(workflow|transaction)/, /DBOS\.(sleep|recv)/,
        // Velocity
        /@velocity-workflow/, /velocity_sdk/, /WorkflowHelpers/,
        /executeActivity/, /waitForSignal/, /VirtualObject/,
        // Generic patterns
        /class\s+\w+Workflow/, /class\s+\w+Activity/, /class\s+\w+Service/,
        /def\s+\w+_workflow/, /def\s+\w+_activity/,
        /fn\s+\w+_workflow/, /fn\s+\w+_activity/,
        /func\s+\w+Workflow/, /func\s+\w+Activity/,
        /@durable/i, /@workflow/i, /@activity/i,
    ];
    let matchCount = 0;
    for (const pattern of indicators) {
        if (pattern.test(content))
            matchCount++;
    }
    return matchCount >= 2;
}
/**
 * Count the number of line-level transformations between source and output.
 */
function countTransformations(source, output) {
    const srcLines = source.split('\n');
    const outLines = output.split('\n');
    let changes = 0;
    const maxLen = Math.max(srcLines.length, outLines.length);
    for (let i = 0; i < maxLen; i++) {
        if (srcLines[i] !== outLines[i])
            changes++;
    }
    return changes;
}
//# sourceMappingURL=scanner.js.map