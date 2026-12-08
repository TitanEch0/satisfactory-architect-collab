/**
 * Node.js runtime for the Satisfactory Architect collaboration server.
 *
 * The room/sync logic is the unchanged upstream code (git submodule upstream/, folder server/). This file replaces the Deno parts:
 *   Deno.serve + upgradeWebSocket  -> node:http + ws
 *   @mainframe-api/deno-sqlite     -> node:sqlite
 *   @mongodb-js/zstd               -> node:zlib zstd
 *   @std/cli args                  -> environment variables
 * and adds an access check: a WebSocket needs a short-lived token from the site's PHP API (logged-in users only),
 * sent as the subprotocol "auth.<token>", and an allowed Origin.
 *
 * Runs as a plain process behind Apache (mod_proxy_wstunnel, see deploy/htaccess), kept alive by deploy/keepalive.sh.
 */
import http from "node:http";
import { createHmac, timingSafeEqual } from "node:crypto";
import { statSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { DatabaseSync } from "node:sqlite";
import { promisify } from "node:util";
import zlib from "node:zlib";
import { WebSocketServer, type WebSocket, type RawData } from "ws";

import type { ClientMessage, ServerMessage } from "../upstream/server/shared/messages.ts";
import type { ServerConfig, WebSocketAdapter } from "../upstream/server/src/types_server.ts";
import { WebSocketReadyState } from "../upstream/server/src/types_server.ts";
import { CollaborationServer } from "../upstream/server/src/CollaborationServer.ts";
import { WebSocketMessageMiddleware } from "../upstream/server/shared/WebSocketMessageMiddleware.ts";
import { DatabaseManager, type DatabaseAdapter } from "../upstream/server/src/persistence.ts";
import { ErrorHandler } from "../upstream/server/src/errors/ErrorHandler.ts";
import { generateSecureId } from "../upstream/server/src/utils.ts";
import {
	CompressionService,
	type CompressionMethod,
	type CompressionProvider,
	type ICompressionService,
} from "../upstream/server/shared/CompressionService.ts";

// ------------------------------------------------------------------ config (environment)

const env = (name: string, fallback: string) => process.env[name] ?? fallback;
const num = (name: string, fallback: number) => Number(env(name, String(fallback)));

const PORT = num("PORT", 38471);
const HOST = env("HOST", "127.0.0.1");
const SECRET = env("COLLAB_SECRET", "");
const ALLOWED_ORIGINS = env("ALLOWED_ORIGINS", "https://satisfactory.example.com").split(",").map((s) => s.trim()).filter(Boolean);
const DATABASE_PATH = env("DATABASE_PATH", "data/rooms.sqlite");
const COMPRESSION_THRESHOLD = num("COMPRESSION_THRESHOLD", 200);

if (SECRET.length < 32) {
	console.error("COLLAB_SECRET is missing or too short (min. 32 characters) – refusing to start.");
	process.exit(1);
}

// same defaults as upstream/server/src/EnvironmentConfig.ts
const config: ServerConfig = {
	port: PORT,
	serverProtocolVersion: 1,
	serverBufferMs: num("SERVER_BUFFER_MS", 50),
	heartbeatIntervalMs: num("HEARTBEAT_INTERVAL_MS", 1000),
	heartbeatFastDelayMs: num("HEARTBEAT_FAST_DELAY_MS", 50),
	snapshotIntervalMs: num("SNAPSHOT_INTERVAL_MS", 10000),
	maxRoomsPerServer: num("MAX_ROOMS", 100),
	maxClientsPerRoom: num("MAX_CLIENTS_PER_ROOM", 20),
	maxCommandBatchSize: num("MAX_COMMAND_BATCH_SIZE", 1000),
};

// ------------------------------------------------------------------ adapters

class NodeSqliteAdapter implements DatabaseAdapter {
	private db: DatabaseSync;

	constructor(path: string) {
		this.db = new DatabaseSync(path);
		this.db.exec("PRAGMA journal_mode = WAL; PRAGMA busy_timeout = 5000;");
		console.log(`SQLite database opened: ${path}`);
	}

	execute(sql: string, params: unknown[] = []): void {
		if (params.length === 0) {
			this.db.exec(sql);
		} else {
			this.db.prepare(sql).run(...(params as never[]));
		}
	}

	query<T = unknown>(sql: string, params: unknown[] = []): T[] {
		return this.db.prepare(sql).all(...(params as never[])) as T[];
	}

	close(): void {
		this.db.close();
	}
}

const zstdCompress = promisify(zlib.zstdCompress);
const zstdDecompress = promisify(zlib.zstdDecompress);

class NodeZstdProvider implements CompressionProvider {
	getMethod(): CompressionMethod {
		return "zstd";
	}

	async compress(data: Uint8Array): Promise<Uint8Array> {
		return new Uint8Array(await zstdCompress(data, { params: { [zlib.constants.ZSTD_c_compressionLevel]: 1 } }));
	}

	async decompress(compressed: Uint8Array): Promise<Uint8Array> {
		return new Uint8Array(await zstdDecompress(compressed));
	}
}

class NodeWebSocketAdapter implements WebSocketAdapter {
	public readonly middleware: WebSocketMessageMiddleware;
	private sendQueue: Promise<void> = Promise.resolve();

	constructor(
		private ws: WebSocket,
		compression: ICompressionService,
		public readonly user: TokenPayload,
		public readonly socketId: string = generateSecureId(16),
	) {
		this.middleware = new WebSocketMessageMiddleware(compression);
	}

	sendMessage(message: ServerMessage): void {
		if (this.ws.readyState !== WebSocketReadyState.OPEN) {
			return;
		}
		// promise chain keeps the message order during async compression
		this.sendQueue = this.sendQueue.then(async () => {
			try {
				const prepared = await this.middleware.prepareOutgoingMessage(message);
				this.ws.send(prepared);
			} catch (error) {
				ErrorHandler.handle(error, { source: "NodeWebSocketAdapter.sendMessage", socketId: this.socketId });
			}
		});
	}

	close(): void {
		this.ws.close();
	}

	get readyState(): WebSocketReadyState {
		return this.ws.readyState as WebSocketReadyState;
	}
}

// ------------------------------------------------------------------ access token (issued by the PHP API)

interface TokenPayload {
	u: number;   // user id
	n: string;   // username
	exp: number; // unix seconds
}

function b64url(buf: Buffer): string {
	return buf.toString("base64").replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}

/** token = base64url(JSON payload) "." base64url(HMAC-SHA256(payload part, COLLAB_SECRET)) */
export function verifyToken(token: string | null): TokenPayload | null {
	if (!token) return null;
	const [payloadPart, sigPart] = token.split(".");
	if (!payloadPart || !sigPart) return null;
	const expected = Buffer.from(b64url(createHmac("sha256", SECRET).update(payloadPart).digest()));
	const given = Buffer.from(sigPart);
	if (expected.length !== given.length || !timingSafeEqual(expected, given)) return null;
	try {
		const payload = JSON.parse(Buffer.from(payloadPart, "base64url").toString("utf8")) as TokenPayload;
		if (typeof payload.u !== "number" || typeof payload.exp !== "number" || payload.exp < Date.now() / 1000) return null;
		return payload;
	} catch {
		return null;
	}
}

// ------------------------------------------------------------------ server

function start() {
	const compression = new CompressionService(COMPRESSION_THRESHOLD);
	compression.registerProvider(new NodeZstdProvider());
	compression.setDefaultMethod("zstd");

	const database = new DatabaseManager(new NodeSqliteAdapter(DATABASE_PATH));
	const server = new CollaborationServer(config, compression, database);
	// upstream sends every room id to every client in the welcome message; here a room id is the secret
	// that grants access (invite link), so nobody gets the list
	server.getAvailableRooms = () => [];

	const httpServer = http.createServer((req, res) => {
		if (req.url === "/health") {
			res.writeHead(200, { "content-type": "application/json", "cache-control": "no-store" });
			res.end(JSON.stringify({ ok: true, uptime: Math.round(process.uptime()) }));
			return;
		}
		res.writeHead(200, { "content-type": "text/plain; charset=utf-8" });
		res.end("Satisfactory Architect Collaboration Server");
	});

	// the client offers ["satisfactory", "auth.<token>"]; we answer with "satisfactory" (the token is never echoed)
	const wss = new WebSocketServer({
		noServer: true,
		maxPayload: 16 * 1024 * 1024,
		handleProtocols: (protocols) => (protocols.has("satisfactory") ? "satisfactory" : false),
	});

	httpServer.on("upgrade", (req, socket, head) => {
		const reject = (status: number, text: string) => {
			socket.write(`HTTP/1.1 ${status} ${text}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n`);
			socket.destroy();
		};
		const origin = req.headers.origin ?? "";
		if (!ALLOWED_ORIGINS.includes(origin)) {
			return reject(403, "Forbidden");
		}
		const offered = String(req.headers["sec-websocket-protocol"] ?? "").split(",").map((p) => p.trim());
		const tokenProtocol = offered.find((p) => p.startsWith("auth."));
		const user = verifyToken(tokenProtocol ? tokenProtocol.slice(5) : null);
		if (!user) {
			return reject(401, "Unauthorized");
		}
		wss.handleUpgrade(req, socket, head, (ws) => onConnection(ws, user));
	});

	function onConnection(ws: WebSocket, user: TokenPayload) {
		const adapter = new NodeWebSocketAdapter(ws, compression, user);
		console.log(`Client connected: ${user.n} (#${user.u})`);
		try {
			ws.send(adapter.middleware.sendInit());
			server.handleConnection(adapter);
		} catch (error) {
			ErrorHandler.handle(error, { source: "WebSocket.open" });
		}

		ws.on("message", async (data: RawData, isBinary: boolean) => {
			try {
				const buf = Array.isArray(data) ? Buffer.concat(data) : Buffer.from(data as ArrayBuffer);
				const payload: string | Uint8Array = isBinary ? new Uint8Array(buf) : buf.toString("utf8");
				const msg = await adapter.middleware.processIncomingMessage(payload);
				if (msg) {
					await server.handleMessage(adapter, msg as ClientMessage);
				}
			} catch (error) {
				ErrorHandler.handle(error, { source: "WebSocket.message", socketId: adapter.socketId });
			}
		});

		ws.on("close", async () => {
			console.log(`Client disconnected: ${user.n}`);
			try {
				await server.handleDisconnection(adapter);
			} catch (error) {
				ErrorHandler.handle(error, { source: "WebSocket.close", socketId: adapter.socketId });
			}
		});

		ws.on("error", (error) => {
			ErrorHandler.handle(error, { source: "WebSocket.error", socketId: adapter.socketId });
		});
	}

	httpServer.listen(PORT, HOST, () => {
		console.log(`Collaboration server listening on ${HOST}:${PORT} (node ${process.version})`);
	});

	let stopping = false;
	async function shutdown(reason: string) {
		if (stopping) return;
		stopping = true;
		console.log(`Shutting down: ${reason}`);
		server.broadcastAll({ type: "user_message", message: "Server is restarting..." });
		await new Promise((r) => setTimeout(r, 1000));
		await server.dispose();
		httpServer.close();
		process.exit(0);
	}
	process.on("SIGINT", () => shutdown("SIGINT"));
	process.on("SIGTERM", () => shutdown("SIGTERM"));

	// a deploy replaces this file: exit, keepalive.sh starts the new version within a minute
	const self = fileURLToPath(import.meta.url);
	const startedMtime = statSync(self).mtimeMs;
	setInterval(() => {
		try {
			if (statSync(self).mtimeMs !== startedMtime) shutdown("new version deployed");
		} catch {
			// file is being replaced right now
		}
	}, 20_000).unref();
}

start();
