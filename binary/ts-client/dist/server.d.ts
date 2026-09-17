/**
 * Velocity Engine HTTP Server
 *
 * REST API server that exposes workflow operations over HTTP.
 * Connects to a Worker for actual execution.
 */
import { Worker } from './index';
export interface ServerConfig {
    port: number;
    host?: string;
    worker: Worker;
}
export interface ApiResponse<T = any> {
    success: boolean;
    data?: T;
    error?: string;
}
export declare class VelocityServer {
    private _server;
    private _worker;
    private _client;
    private _port;
    private _host;
    constructor(config: ServerConfig);
    start(): Promise<void>;
    stop(): Promise<void>;
    get port(): number;
    get host(): string;
    private _route;
    private _readBody;
}
