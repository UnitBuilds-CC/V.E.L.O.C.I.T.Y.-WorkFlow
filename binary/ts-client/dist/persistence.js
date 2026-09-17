"use strict";
/**
 * File-based persistence layer for Velocity Binary SDK.
 *
 * Writes workflow journals to disk for crash recovery.
 * Each workflow execution gets a journal file that records all events.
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
exports.InMemoryJournalBackend = exports.FileJournalBackend = void 0;
const fs = __importStar(require("fs"));
const path = __importStar(require("path"));
const index_1 = require("./index");
// ─── File Journal Backend ────────────────────────────────────────────────────
class FileJournalBackend {
    constructor(config) {
        this._journals = new Map();
        this._dirty = new Set();
        this._flushTimer = null;
        this._journalDir = config.journalDir;
        this._maxJournalSizeMb = config.maxJournalSizeMb ?? 10;
        // Ensure journal directory exists
        if (!fs.existsSync(this._journalDir)) {
            fs.mkdirSync(this._journalDir, { recursive: true });
        }
        // Start periodic flush
        const flushInterval = config.flushIntervalMs ?? 1000;
        this._flushTimer = setInterval(() => this.flush(), flushInterval);
    }
    // ─── Journal Operations ──────────────────────────────────────────────────
    createJournal(workflowId, workflowType) {
        const journal = {
            workflowId,
            workflowType,
            status: index_1.WorkflowStatus.RUNNING,
            events: [],
            createdAt: Date.now(),
            updatedAt: Date.now(),
        };
        this._journals.set(workflowId, journal);
        this._dirty.add(workflowId);
        return journal;
    }
    getJournal(workflowId) {
        return this._journals.get(workflowId);
    }
    appendEvent(workflowId, eventType, data) {
        const journal = this._journals.get(workflowId);
        if (!journal)
            throw new Error(`Journal not found: ${workflowId}`);
        journal.events.push({
            sequenceNumber: journal.events.length + 1,
            timestamp: Date.now(),
            eventType,
            data,
        });
        journal.updatedAt = Date.now();
        this._dirty.add(workflowId);
    }
    updateStatus(workflowId, status) {
        const journal = this._journals.get(workflowId);
        if (!journal)
            throw new Error(`Journal not found: ${workflowId}`);
        journal.status = status;
        journal.updatedAt = Date.now();
        this.appendEvent(workflowId, 'status_changed', { status });
    }
    listJournals(filter) {
        let journals = Array.from(this._journals.values());
        if (filter?.status) {
            journals = journals.filter(j => j.status === filter.status);
        }
        return journals.sort((a, b) => b.updatedAt - a.updatedAt);
    }
    deleteJournal(workflowId) {
        this._journals.delete(workflowId);
        this._dirty.delete(workflowId);
        const filePath = this._journalPath(workflowId);
        if (fs.existsSync(filePath)) {
            fs.unlinkSync(filePath);
        }
    }
    // ─── Persistence ─────────────────────────────────────────────────────────
    flush() {
        for (const workflowId of this._dirty) {
            const journal = this._journals.get(workflowId);
            if (!journal)
                continue;
            const filePath = this._journalPath(workflowId);
            const content = JSON.stringify(journal, null, 2);
            // Check size limit
            const sizeMb = Buffer.byteLength(content) / (1024 * 1024);
            if (sizeMb > this._maxJournalSizeMb) {
                // Truncate old events, keep last 1000
                journal.events = journal.events.slice(-1000);
            }
            fs.writeFileSync(filePath, content, 'utf-8');
        }
        this._dirty.clear();
    }
    loadFromDisk() {
        const loaded = [];
        if (!fs.existsSync(this._journalDir))
            return loaded;
        const files = fs.readdirSync(this._journalDir).filter(f => f.endsWith('.journal.json'));
        for (const file of files) {
            try {
                const filePath = path.join(this._journalDir, file);
                const content = fs.readFileSync(filePath, 'utf-8');
                const journal = JSON.parse(content);
                this._journals.set(journal.workflowId, journal);
                loaded.push(journal);
            }
            catch (err) {
                // Skip corrupt journal files
                console.warn(`Failed to load journal: ${file}`, err);
            }
        }
        return loaded;
    }
    // ─── Recovery ─────────────────────────────────────────────────────────────
    getIncompleteWorkflows() {
        return this.listJournals().filter(j => j.status === index_1.WorkflowStatus.RUNNING ||
            j.status === index_1.WorkflowStatus.CONTINUING_AS_NEW);
    }
    // ─── Cleanup ──────────────────────────────────────────────────────────────
    close() {
        if (this._flushTimer) {
            clearInterval(this._flushTimer);
            this._flushTimer = null;
        }
        // Final flush
        this.flush();
    }
    _journalPath(workflowId) {
        // Sanitize workflowId for filesystem
        const safe = workflowId.replace(/[^a-zA-Z0-9_-]/g, '_');
        return path.join(this._journalDir, `${safe}.journal.json`);
    }
}
exports.FileJournalBackend = FileJournalBackend;
// ─── In-Memory Backend (for testing) ─────────────────────────────────────────
class InMemoryJournalBackend extends FileJournalBackend {
    constructor() {
        super({ journalDir: '__in_memory__' });
    }
    flush() {
        // No-op for in-memory
    }
    loadFromDisk() {
        return [];
    }
}
exports.InMemoryJournalBackend = InMemoryJournalBackend;
//# sourceMappingURL=persistence.js.map