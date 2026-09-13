/**
 * Directory scanner, framework auto-detection, and bulk conversion engine.
 *
 * Scans entire projects for workflow files, detects the source framework
 * (Temporal, Restate, DBOS, or Velocity flavor), and performs bulk migration
 * with dependency resolution across files.
 */
import { SDKFlavor } from './index';
/** A file discovered during scanning. */
export interface DiscoveredFile {
    /** Absolute path to the file. */
    filePath: string;
    /** Relative path from the project root. */
    relativePath: string;
    /** File extension (e.g. '.ts'). */
    extension: string;
    /** File size in bytes. */
    sizeBytes: number;
}
/** Result of scanning a project directory. */
export interface ScanResult {
    /** Project root directory. */
    rootDir: string;
    /** All discovered workflow-related files. */
    files: DiscoveredFile[];
    /** Files grouped by extension. */
    byExtension: Record<string, DiscoveredFile[]>;
    /** Total number of files scanned (including non-workflow). */
    totalFilesScanned: number;
}
/**
 * Recursively scan a directory for workflow-related source files.
 * Skips node_modules, .git, build artifacts, etc.
 */
export declare function scanProject(rootDir: string): ScanResult;
/** Confidence score for framework detection. */
export interface DetectionResult {
    /** Detected framework. */
    framework: SDKFlavor;
    /** Confidence 0.0–1.0. */
    confidence: number;
    /** Evidence strings that led to this detection. */
    evidence: string[];
}
/**
 * Auto-detect the source framework by scanning imports and patterns in code.
 * Can analyze a single file or an entire project directory.
 */
export declare function detectFramework(source: string, extension?: string): DetectionResult;
/**
 * Detect framework for an entire project by scanning all source files.
 * Returns the aggregate detection result.
 */
export declare function detectProjectFramework(rootDir: string): DetectionResult;
/** Result of migrating a single file. */
export interface FileMigrationResult {
    /** Source file path. */
    sourcePath: string;
    /** Output file path (if written). */
    outputPath?: string;
    /** Whether migration succeeded. */
    success: boolean;
    /** Error message if failed. */
    error?: string;
    /** Detected framework for this file. */
    detectedFramework?: SDKFlavor;
    /** Number of transformations applied. */
    transformationsApplied?: number;
}
/** Result of a bulk project migration. */
export interface BulkMigrationResult {
    /** Total files discovered. */
    totalFiles: number;
    /** Files successfully migrated. */
    migrated: number;
    /** Files that failed migration. */
    failed: number;
    /** Files skipped (no workflow content). */
    skipped: number;
    /** Per-file results. */
    results: FileMigrationResult[];
    /** Source framework detected. */
    sourceFramework: SDKFlavor;
    /** Target framework. */
    targetFramework: SDKFlavor;
    /** Duration in milliseconds. */
    durationMs: number;
}
/** Options for bulk migration. */
export interface BulkMigrationOptions {
    /** Source directory to scan. */
    sourceDir: string;
    /** Output directory for migrated files. */
    outputDir: string;
    /** Source framework (or 'auto' for auto-detection). */
    source: SDKFlavor | 'auto';
    /** Target framework. */
    target: SDKFlavor;
    /** File extensions to include (default: all workflow extensions). */
    extensions?: string[];
    /** Whether to preserve comments. */
    preserveComments?: boolean;
    /** Whether to generate test files. */
    generateTests?: boolean;
    /** Dry run — detect and validate but don't write output. */
    dryRun?: boolean;
}
/**
 * Perform bulk migration of an entire project directory.
 * Auto-detects framework if source is 'auto', scans for workflow files,
 * and migrates each one to the target flavor.
 */
export declare function bulkMigrate(options: BulkMigrationOptions): BulkMigrationResult;
//# sourceMappingURL=scanner.d.ts.map