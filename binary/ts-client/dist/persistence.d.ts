/**
 * File-based persistence layer for Velocity Binary SDK.
 *
 * Writes workflow journals to disk for crash recovery.
 * Each workflow execution gets a journal file that records all events.
 */
import { WorkflowStatus } from './index';
export interface JournalEvent {
    sequenceNumber: number;
    timestamp: number;
    eventType: string;
    data: any;
}
export interface WorkflowJournal {
    workflowId: string;
    workflowType: string;
    status: WorkflowStatus;
    events: JournalEvent[];
    createdAt: number;
    updatedAt: number;
}
export interface PersistenceConfig {
    journalDir: string;
    flushIntervalMs?: number;
    maxJournalSizeMb?: number;
}
export declare class FileJournalBackend {
    private _journalDir;
    private _journals;
    private _dirty;
    private _flushTimer;
    private _maxJournalSizeMb;
    constructor(config: PersistenceConfig);
    createJournal(workflowId: string, workflowType: string): WorkflowJournal;
    getJournal(workflowId: string): WorkflowJournal | undefined;
    appendEvent(workflowId: string, eventType: string, data: any): void;
    updateStatus(workflowId: string, status: WorkflowStatus): void;
    listJournals(filter?: {
        status?: WorkflowStatus;
    }): WorkflowJournal[];
    deleteJournal(workflowId: string): void;
    flush(): void;
    loadFromDisk(): WorkflowJournal[];
    getIncompleteWorkflows(): WorkflowJournal[];
    close(): void;
    private _journalPath;
}
export declare class InMemoryJournalBackend extends FileJournalBackend {
    constructor();
    flush(): void;
    loadFromDisk(): WorkflowJournal[];
}
