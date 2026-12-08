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
import { createHash, createHmac, timingSafeEqual } from "node:crypto";
import { mkdirSync, statSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { DatabaseSync } from "node:sqlite";
import { promisify } from "node:util";
import zlib from "node:zlib";
import { WebSocketServer, type WebSocket, type RawData } from "ws";

import type { ClientMessage, Command, ServerMessage } from "../upstream/server/shared/messages.ts";
import type { ServerConfig, WebSocketAdapter } from "../upstream/server/src/types_server.ts";
import { WebSocketReadyState } from "../upstream/server/src/types_server.ts";
import { CollaborationServer } from "../upstream/server/src/CollaborationServer.ts";
import { WebSocketMessageMiddleware } from "../upstream/server/shared/WebSocketMessageMiddleware.ts";
import { ErrorCode } from "../upstream/server/shared/messages.ts";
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
	maxRoomsPerServer: num("MAX_ROOMS", 20),
	maxClientsPerRoom: num("MAX_CLIENTS_PER_ROOM", 4),
	maxCommandBatchSize: num("MAX_COMMAND_BATCH_SIZE", 1000),
};

// ------------------------------------------------------------------ limits (set in the site's admin panel)

/**
 * Loaded from the site's public endpoint /api/collab/limits every minute; until the first answer (and whenever the site
 * cannot be reached) the last known values stay in effect. Upstream only enforces maxClients per room – the room limits
 * are checked here before a create/join message reaches the upstream server.
 */
const LIMITS_URL = env("LIMITS_URL", `${ALLOWED_ORIGINS[0]}/api/collab/limits`);
const limits = {
	maxClients: config.maxClientsPerRoom,
	maxRooms: config.maxRoomsPerServer,
	maxRoomsPerUser: num("MAX_ROOMS_PER_USER", 3),
};

const MESSAGES = {
	room_full: {
		de: "Dieser Raum ist voll – es können höchstens {n} Personen gleichzeitig verbunden sein.",
		en: "This room is full – at most {n} people can be connected at the same time.",
	},
	server_full: {
		de: "Gerade sind schon {n} gemeinsame Sitzungen aktiv. Bitte versuche es später noch einmal.",
		en: "There are already {n} shared sessions running. Please try again later.",
	},
	user_rooms: {
		de: "Du hast schon {n} gemeinsame Sitzung(en) offen. Schließe eine, bevor du eine neue startest.",
		en: "You already have {n} shared session(s) open. Close one before you start a new one.",
	},
	kicked: {
		de: "Du wurdest von {name} aus dieser Sitzung entfernt.",
		en: "{name} removed you from this session.",
	},
	kicked_join: {
		de: "Du wurdest aus dieser Sitzung entfernt und kannst ihr nicht erneut beitreten.",
		en: "You were removed from this session and cannot join it again.",
	},
	closed: {
		de: "Diese Sitzung wurde von der Moderation beendet.",
		en: "This session was ended by the moderators.",
	},
} as const;

function text(user: TokenPayload, key: keyof typeof MESSAGES, n: number | string = ""): string {
	return MESSAGES[key][user.l === "en" ? "en" : "de"].replace("{n}", String(n)).replace("{name}", String(n));
}

// ------------------------------------------------------------------ room metadata (owner, linked factory, removed users)

interface RoomMeta {
	room_id: string;
	owner_id: number;
	owner_name: string;
	factory_id: string | null;
	factory_title: string | null;
	kicked: number[];
	closed_at: number | null;
	created_at: number;
}

/** Own small database next to upstream's: who created a room, which factory it belongs to, who was removed. */
class RoomMetaStore {
	private db: DatabaseSync;
	private cache = new Map<string, RoomMeta | null>();

	constructor(path: string) {
		mkdirSync(dirname(path), { recursive: true });
		this.db = new DatabaseSync(path);
		this.db.exec(`PRAGMA journal_mode = WAL;
			CREATE TABLE IF NOT EXISTS room_meta (
				room_id TEXT PRIMARY KEY,
				owner_id INTEGER NOT NULL,
				owner_name TEXT NOT NULL,
				factory_id TEXT,
				factory_title TEXT,
				kicked TEXT NOT NULL DEFAULT '[]',
				closed_at INTEGER,
				created_at INTEGER NOT NULL
			);`);
	}

	get(roomId: string): RoomMeta | null {
		if (this.cache.has(roomId)) return this.cache.get(roomId)!;
		const row = this.db.prepare("SELECT * FROM room_meta WHERE room_id = ?").get(roomId) as Record<string, unknown> | undefined;
		const meta = row ? { ...(row as unknown as RoomMeta), kicked: JSON.parse(String(row.kicked)) as number[] } : null;
		// unknown ids are not cached (anyone can ask for made-up ids)
		if (meta) this.cache.set(roomId, meta);
		return meta;
	}

	create(roomId: string, owner: TokenPayload) {
		this.db.prepare("INSERT OR REPLACE INTO room_meta (room_id, owner_id, owner_name, created_at) VALUES (?, ?, ?, ?)")
			.run(roomId, owner.u, owner.n, Math.floor(Date.now() / 1000));
		this.cache.delete(roomId);
	}

	/** rooms created per week since start (unix seconds), for the site's admin statistics */
	createdPerWeek(start: number, weeks: number): number[] {
		const out = new Array(weeks).fill(0);
		const rows = this.db.prepare("SELECT (created_at - ?) / 604800 AS w, COUNT(*) AS n FROM room_meta WHERE created_at >= ? GROUP BY w").all(start, start) as { w: number; n: number }[];
		for (const r of rows) if (r.w >= 0 && r.w < weeks) out[r.w] = r.n;
		return out;
	}

	update(roomId: string, fields: Partial<Pick<RoomMeta, "factory_id" | "factory_title" | "kicked" | "closed_at">>) {
		const meta = this.get(roomId);
		if (!meta) return;
		const next = { ...meta, ...fields };
		this.db.prepare("UPDATE room_meta SET factory_id = ?, factory_title = ?, kicked = ?, closed_at = ? WHERE room_id = ?")
			.run(next.factory_id, next.factory_title, JSON.stringify(next.kicked), next.closed_at, roomId);
		this.cache.set(roomId, next);
	}
}

/** handle for a room in the admin API: the room id itself is the invite secret and is not shown there */
const roomKey = (roomId: string) => createHash("sha256").update(roomId).digest("hex").slice(0, 16);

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

// ------------------------------------------------------------------ input limits (security)
/** largest WebSocket frame and largest message after decompression */
const MAX_PAYLOAD_BYTES = 8 * 1024 * 1024;
const MAX_MESSAGE_BYTES = 24 * 1024 * 1024;
/** messages a client may have waiting; more = flooding */
const MAX_PENDING_MESSAGES = 64;
const MAX_CONNECTIONS_PER_USER = 6;
const IDLE_WITHOUT_ROOM_MS = 10 * 60 * 1000;
/** new rooms per account and day */
const MAX_ROOMS_CREATED_PER_DAY = 30;

const connectionsPerUser = new Map<number, number>();
const roomsCreated = new Map<number, { day: number; count: number }>();

const KNOWN_TYPES = new Set(["create_room", "join_room", "command_batch", "heartbeat", "keep_alive", "upload_state", "get_room_info"]);
/** names that reach JavaScript's object prototype when used as a property name */
const FORBIDDEN = new Set(["__proto__", "constructor", "prototype"]);
const ROOM_ID = /^[a-f0-9]{32}$/;

/**
 * Why a client message must not be passed on, or null. The upstream server applies diffs with plain property access, so
 * ids, paths and keys like "__proto__" would change Object.prototype for the whole process.
 */
function unsafeMessage(msg: unknown): string | null {
	const m = msg as { type?: unknown; roomId?: unknown };
	if (typeof m?.type !== "string" || !KNOWN_TYPES.has(m.type)) return "unknown type";
	if ((m.type === "join_room" || m.type === "get_room_info") && (typeof m.roomId !== "string" || !ROOM_ID.test(m.roomId))) return "bad room id";
	const stack: unknown[] = [msg];
	let seen = 0;
	while (stack.length > 0) {
		const v = stack.pop();
		if (++seen > 2_000_000) return "too large";
		if (Array.isArray(v)) {
			for (const x of v) if (x !== null && typeof x === "object") stack.push(x);
			continue;
		}
		if (v === null || typeof v !== "object") continue;
		for (const key of Object.keys(v)) {
			if (key === "__proto__") return "forbidden key";
			const value = (v as Record<string, unknown>)[key];
			if (typeof value === "string") {
				if ((key === "objectId" || key === "pageId" || key === "key" || key === "id") && FORBIDDEN.has(value)) return "forbidden id";
				if (key === "path" && value.split(".").some((part) => FORBIDDEN.has(part))) return "forbidden path";
			} else if (value !== null && typeof value === "object") {
				stack.push(value);
			}
		}
	}
	return null;
}

/** at most MAX_ROOMS_CREATED_PER_DAY new rooms per account and day */
function createRateDenial(user: TokenPayload): string | null {
	const day = Math.floor(Date.now() / 86_400_000);
	const entry = roomsCreated.get(user.u);
	const count = entry && entry.day === day ? entry.count : 0;
	if (count >= MAX_ROOMS_CREATED_PER_DAY) {
		return user.l === "en" ? "You have created too many sessions today. Please try again tomorrow." : "Du hast heute schon zu viele Sitzungen erstellt. Bitte versuche es morgen wieder.";
	}
	roomsCreated.set(user.u, { day, count: count + 1 });
	return null;
}

class NodeZstdProvider implements CompressionProvider {
	getMethod(): CompressionMethod {
		return "zstd";
	}

	async compress(data: Uint8Array): Promise<Uint8Array> {
		return new Uint8Array(await zstdCompress(data, { params: { [zlib.constants.ZSTD_c_compressionLevel]: 1 } }));
	}

	async decompress(compressed: Uint8Array): Promise<Uint8Array> {
		// a small frame must not unpack into hundreds of MB ("zstd bomb")
		return new Uint8Array(await zstdDecompress(compressed, { maxOutputLength: MAX_MESSAGE_BYTES }));
	}
}

/** page ids of the room a socket is in (set once the server exists); sent along with every heartbeat */
let roomPageIds: ((socketId: string) => string[] | null) | null = null;
/** site user names of the room's clients by upstream user id (u1, u2 …), for cursor labels and "follow" */
let roomNames: ((socketId: string) => Record<string, string> | null) | null = null;

class NodeWebSocketAdapter implements WebSocketAdapter {
	public readonly middleware: WebSocketMessageMiddleware;
	private sendQueue: Promise<void> = Promise.resolve();
	/** incoming messages are handled one after another (decompression is async and would reorder them) */
	public incoming: Promise<void> = Promise.resolve();
	/** messages waiting in `incoming` (a client that floods is disconnected) */
	public pending = 0;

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
		// upstream's "room full" text names no limit and is English only
		if (message.type === "error" && message.code === ErrorCode.ROOM_FULL && message.message.startsWith("The room has reached")) {
			message = { ...message, message: text(this.user, "room_full", limits.maxClients) };
		}
		// the client compares this with its own page list and offers a resync when they stay different
		if (message.type === "heartbeat_response" && roomPageIds) {
			const pages = roomPageIds(this.socketId);
			if (pages) message = { ...message, sa_pages: pages } as unknown as ServerMessage;
		}
		if (message.type === "heartbeat_response" && roomNames) {
			const names = roomNames(this.socketId);
			if (names) message = { ...message, sa_names: names } as unknown as ServerMessage;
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

	/** sends a last message, then closes the connection (removed / session ended) */
	kick(message: ServerMessage): void {
		this.sendMessage(message);
		this.sendQueue.then(() => setTimeout(() => this.ws.close(4003, "removed"), 300));
	}

	get readyState(): WebSocketReadyState {
		return this.ws.readyState as WebSocketReadyState;
	}
}

// ------------------------------------------------------------------ access token (issued by the PHP API)

interface TokenPayload {
	u: number;   // user id
	n: string;   // username
	l?: string;  // language of the site ("de" | "en") for messages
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

	// upstream keeps these private; read here for the room limits
	const internals = server as unknown as {
		rooms: Map<string, { config: { maxClients: number } }>;
		socketIdToRoomId: Map<string, string>;
	};
	roomPageIds = (socketId) => {
		const roomId = internals.socketIdToRoomId.get(socketId);
		const room = roomId ? (internals.rooms.get(roomId) as unknown as { roomState?: { state?: { pages?: { id: string }[] } | null } }) : undefined;
		const pages = room?.roomState?.state?.pages;
		return Array.isArray(pages) ? pages.map((p) => p.id) : null;
	};
	roomNames = (socketId) => {
		const roomId = internals.socketIdToRoomId.get(socketId);
		const room = roomId ? (internals.rooms.get(roomId) as unknown as { clients?: Map<string, { userId?: string }> }) : undefined;
		if (!room?.clients) return null;
		const names: Record<string, string> = {};
		for (const [sid, client] of room.clients) {
			const user = adapters.get(sid)?.user;
			try {
				if (user && client.userId) names[client.userId] = user.n;
			} catch {
				// userId not assigned yet
			}
		}
		return names;
	};
	const roomMeta = new RoomMetaStore(join(dirname(DATABASE_PATH), "room-meta.sqlite"));
	const adapters = new Map<string, NodeWebSocketAdapter>(); // socket id -> connection

	// ------------------------------------------------------------------ chat (own messages "sa_chat", never reach upstream)
	// kept in memory only while the room is active: the last CHAT_KEEP messages per room
	interface ChatMessage { u: number; n: string; text: string; at: number }
	const CHAT_KEEP = 100;
	const chats = new Map<string, ChatMessage[]>();
	const chatRate = new Map<string, number[]>(); // socket id -> send times (ms)

	function handleChat(adapter: NodeWebSocketAdapter, msg: { type: string; text?: unknown }) {
		const roomId = internals.socketIdToRoomId.get(adapter.socketId);
		if (!roomId) return;
		if (msg.type === "sa_chat_history") {
			adapter.sendMessage({ type: "sa_chat_history", messages: chats.get(roomId) ?? [] } as unknown as ServerMessage);
			return;
		}
		const text = typeof msg.text === "string" ? msg.text.replace(/[\u0000-\u0008\u000B-\u001F\u007F]/g, "").trim().slice(0, 500) : "";
		if (!text) return;
		const now = Date.now();
		const times = (chatRate.get(adapter.socketId) ?? []).filter((t) => now - t < 10_000);
		if (times.length >= 8) return; // max 8 messages per 10 s
		times.push(now);
		chatRate.set(adapter.socketId, times);
		const message: ChatMessage = { u: adapter.user.u, n: adapter.user.n, text, at: Math.floor(now / 1000) };
		const list = chats.get(roomId) ?? [];
		list.push(message);
		if (list.length > CHAT_KEEP) list.splice(0, list.length - CHAT_KEEP);
		chats.set(roomId, list);
		for (const a of roomAdapters(roomId)) a.sendMessage({ type: "sa_chat", message } as unknown as ServerMessage);
	}

	/** connections that are in the given room */
	function roomAdapters(roomId: string): NodeWebSocketAdapter[] {
		const out: NodeWebSocketAdapter[] = [];
		for (const [socketId, rid] of internals.socketIdToRoomId) {
			const a = adapters.get(socketId);
			if (rid === roomId && a) out.push(a);
		}
		return out;
	}

	function applyLimits() {
		config.maxClientsPerRoom = limits.maxClients;
		config.maxRoomsPerServer = limits.maxRooms;
		for (const room of internals.rooms.values()) {
			room.config.maxClients = limits.maxClients; // applies to the next join; nobody is removed
		}
		for (const roomId of chats.keys()) {
			if (!internals.rooms.has(roomId)) chats.delete(roomId);
		}
	}

	async function loadLimits() {
		try {
			const res = await fetch(LIMITS_URL, { signal: AbortSignal.timeout(5000), headers: { accept: "application/json" } });
			if (!res.ok) throw new Error(`HTTP ${res.status}`);
			const data = (await res.json()) as Record<string, unknown>;
			const pick = (v: unknown, fallback: number) => (Number.isInteger(v) && (v as number) >= 1 ? (v as number) : fallback);
			const next = {
				maxClients: pick(data.max_clients, limits.maxClients),
				maxRooms: pick(data.max_rooms, limits.maxRooms),
				maxRoomsPerUser: pick(data.max_rooms_per_user, limits.maxRoomsPerUser),
			};
			if (JSON.stringify(next) !== JSON.stringify(limits)) {
				Object.assign(limits, next);
				console.log(`Limits: ${limits.maxClients} people per room, ${limits.maxRooms} rooms, ${limits.maxRoomsPerUser} per user`);
			}
		} catch (error) {
			console.warn(`Could not load limits from ${LIMITS_URL} (keeping the last values): ${(error as Error).message}`);
		}
		applyLimits();
	}
	void loadLimits();
	setInterval(() => void loadLimits(), 60_000).unref();

	/** Returns the reason why a create/join is refused, or null. */
	function roomLimitDenial(adapter: NodeWebSocketAdapter, msg: ClientMessage): string | null {
		if (internals.socketIdToRoomId.has(adapter.socketId)) return null; // upstream answers ALREADY_IN_ROOM
		const opensRoom = msg.type === "create_room" || (msg.type === "join_room" && !internals.rooms.has(msg.roomId));
		if (opensRoom && internals.rooms.size >= limits.maxRooms) {
			return text(adapter.user, "server_full", limits.maxRooms);
		}
		if (msg.type === "create_room") {
			let own = 0;
			for (const roomId of internals.rooms.keys()) {
				if (roomMeta.get(roomId)?.owner_id === adapter.user.u) own++;
			}
			if (own >= limits.maxRoomsPerUser) return text(adapter.user, "user_rooms", limits.maxRoomsPerUser);
		}
		if (msg.type === "join_room") {
			const meta = roomMeta.get(msg.roomId);
			if (meta?.closed_at) return text(adapter.user, "closed");
			if (meta?.kicked.includes(adapter.user.u)) return text(adapter.user, "kicked_join");
		}
		return null;
	}

	// ------------------------------------------------------------------ HTTP API
	//   /api/rooms/<id>          (participants of the room you are in; token as "Authorization: Bearer")
	//   /api/rooms/<id>/kick     (room owner removes someone)
	//   /api/rooms/<id>/factory  (room owner links the room to one of their factories)
	//   /internal/rooms          (site admin panel; header X-Internal-Auth = HMAC("internal-api", COLLAB_SECRET))

	const INTERNAL_AUTH = Buffer.from(createHmac("sha256", SECRET).update("internal-api").digest("hex"));

	function sendJson(res: http.ServerResponse, status: number, data: unknown, cors?: string) {
		const headers: Record<string, string> = { "content-type": "application/json; charset=utf-8", "cache-control": "no-store" };
		if (cors) {
			headers["access-control-allow-origin"] = cors;
			headers["vary"] = "Origin";
		}
		res.writeHead(status, headers);
		res.end(JSON.stringify(data));
	}

	function readBody(req: http.IncomingMessage): Promise<Record<string, unknown>> {
		return new Promise((resolve) => {
			let raw = "";
			req.on("data", (c) => {
				raw += c;
				if (raw.length > 10_000) req.destroy();
			});
			req.on("end", () => {
				try {
					const v = JSON.parse(raw || "{}");
					resolve(v && typeof v === "object" ? v : {});
				} catch {
					resolve({});
				}
			});
		});
	}

	function roomInfo(roomId: string, viewer: TokenPayload) {
		const meta = roomMeta.get(roomId);
		const people = new Map<number, { u: number; n: string; connections: number }>();
		for (const a of roomAdapters(roomId)) {
			const p = people.get(a.user.u) ?? { u: a.user.u, n: a.user.n, connections: 0 };
			p.connections++;
			people.set(a.user.u, p);
		}
		return {
			max_clients: limits.maxClients,
			connections: roomAdapters(roomId).length,
			owner: meta ? { u: meta.owner_id, n: meta.owner_name } : null,
			is_owner: meta?.owner_id === viewer.u,
			factory: meta?.factory_id ? { id: meta.factory_id, title: meta.factory_title } : null,
			participants: [...people.values()].map((p) => ({ ...p, is_owner: p.u === meta?.owner_id, is_me: p.u === viewer.u })),
		};
	}

	async function handleApi(req: http.IncomingMessage, res: http.ServerResponse, url: URL) {
		const origin = String(req.headers.origin ?? "");
		const cors = ALLOWED_ORIGINS.includes(origin) ? origin : undefined;
		if (req.method === "OPTIONS") {
			res.writeHead(cors ? 204 : 403, cors ? {
				"access-control-allow-origin": cors,
				"access-control-allow-methods": "GET, POST, PUT",
				"access-control-allow-headers": "authorization, content-type",
				"access-control-max-age": "600",
				"vary": "Origin",
			} : {});
			res.end();
			return;
		}
		const auth = String(req.headers.authorization ?? "");
		const user = verifyToken(auth.startsWith("Bearer ") ? auth.slice(7) : null);
		if (!user) return sendJson(res, 401, { error: "unauthorized" }, cors);
		const m = url.pathname.match(/^\/api\/rooms\/([A-Za-z0-9_-]{4,64})(?:\/(kick|factory))?$/);
		if (!m) return sendJson(res, 404, { error: "not found" }, cors);
		const [, roomId, action] = m;
		// only people who are in the room see or change anything (the room id alone is not enough)
		if (!roomAdapters(roomId).some((a) => a.user.u === user.u)) return sendJson(res, 403, { error: "not in room" }, cors);
		const meta = roomMeta.get(roomId);
		if (!action && req.method === "GET") return sendJson(res, 200, roomInfo(roomId, user), cors);
		if (!meta || meta.owner_id !== user.u) return sendJson(res, 403, { error: "owner only" }, cors);
		const body = await readBody(req);
		if (action === "kick" && req.method === "POST") {
			const target = Number(body.u);
			if (!Number.isInteger(target) || target === user.u) return sendJson(res, 422, { error: "invalid user" }, cors);
			roomMeta.update(roomId, { kicked: [...new Set([...meta.kicked, target])] });
			for (const a of roomAdapters(roomId)) {
				if (a.user.u === target) a.kick({ type: "error", code: ErrorCode.ROOM_FULL, message: text(a.user, "kicked", user.n) });
			}
			console.log(`${user.n} removed user #${target} from a room`);
			return sendJson(res, 200, roomInfo(roomId, user), cors);
		}
		if (action === "factory" && req.method === "PUT") {
			const id = body.id === null ? null : String(body.id ?? "");
			const title = String(body.title ?? "").slice(0, 100);
			if (id !== null && !/^[A-Za-z0-9]{10}$/.test(id)) return sendJson(res, 422, { error: "invalid factory" }, cors);
			roomMeta.update(roomId, { factory_id: id, factory_title: id ? title : null });
			return sendJson(res, 200, roomInfo(roomId, user), cors);
		}
		return sendJson(res, 405, { error: "method not allowed" }, cors);
	}

	function handleInternal(req: http.IncomingMessage, res: http.ServerResponse, url: URL) {
		const given = Buffer.from(String(req.headers["x-internal-auth"] ?? ""));
		if (given.length !== INTERNAL_AUTH.length || !timingSafeEqual(given, INTERNAL_AUTH)) {
			return sendJson(res, 401, { error: "unauthorized" });
		}
		if (url.pathname === "/internal/rooms" && req.method === "GET") {
			const rooms = [...internals.rooms.keys()].map((roomId) => {
				const meta = roomMeta.get(roomId);
				const people = roomAdapters(roomId);
				return {
					key: roomKey(roomId),
					owner: meta?.owner_name ?? null,
					factory: meta?.factory_id ? { id: meta.factory_id, title: meta.factory_title } : null,
					created_at: meta?.created_at ?? null,
					connections: people.length,
					participants: [...new Set(people.map((a) => a.user.n))],
				};
			});
			return sendJson(res, 200, { rooms });
		}
		if (url.pathname === "/internal/stats" && req.method === "POST") {
			readBody(req).then((body) => {
				const start = Number(body.start) || 0;
				const weeks = Math.min(52, Math.max(1, Number(body.weeks) || 12));
				sendJson(res, 200, { rooms: roomMeta.createdPerWeek(start, weeks), active: internals.rooms.size, connections: adapters.size });
			});
			return;
		}
		if (url.pathname === "/internal/rooms/members" && req.method === "POST") {
			readBody(req).then((body) => {
				const roomId = String(body.room_id ?? "");
				const meta = roomMeta.get(roomId);
				sendJson(res, 200, {
					members: [...new Set(roomAdapters(roomId).map((a) => a.user.u))],
					kicked: meta?.kicked ?? [],
					closed: !!meta?.closed_at,
					factory_title: meta?.factory_title ?? null,
				});
			});
			return;
		}
		const m = url.pathname.match(/^\/internal\/rooms\/([a-f0-9]{16})\/close$/);
		if (m && req.method === "POST") {
			const roomId = [...internals.rooms.keys()].find((id) => roomKey(id) === m[1]);
			if (!roomId) return sendJson(res, 404, { error: "not found" });
			const meta = roomMeta.get(roomId);
			if (meta) roomMeta.update(roomId, { closed_at: Math.floor(Date.now() / 1000) });
			const people = roomAdapters(roomId);
			for (const a of people) a.kick({ type: "error", code: ErrorCode.ROOM_FULL, message: text(a.user, "closed") });
			console.log(`Room of ${meta?.owner_name ?? "?"} closed by the admin panel (${people.length} connections)`);
			return sendJson(res, 200, { ok: true, owner: meta?.owner_name ?? null, disconnected: people.length });
		}
		return sendJson(res, 404, { error: "not found" });
	}

	const httpServer = http.createServer((req, res) => {
		const url = new URL(req.url ?? "/", "http://localhost");
		if (url.pathname === "/health") {
			res.writeHead(200, { "content-type": "application/json", "cache-control": "no-store" });
			res.end(JSON.stringify({ ok: true, uptime: Math.round(process.uptime()) }));
			return;
		}
		if (url.pathname.startsWith("/api/")) {
			handleApi(req, res, url).catch((e) => {
				ErrorHandler.handle(e, { source: "http.api" });
				if (!res.headersSent) sendJson(res, 500, { error: "internal" });
			});
			return;
		}
		if (url.pathname.startsWith("/internal/")) {
			handleInternal(req, res, url);
			return;
		}
		res.writeHead(200, { "content-type": "text/plain; charset=utf-8" });
		res.end("Satisfactory Architect Collaboration Server");
	});

	// the client offers ["satisfactory", "auth.<token>"]; we answer with "satisfactory" (the token is never echoed)
	const wss = new WebSocketServer({
		noServer: true,
		maxPayload: MAX_PAYLOAD_BYTES,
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

	/** page-level changes in the log (no content), to follow up on sync problems */
	function logPageCommands(adapter: NodeWebSocketAdapter, commands: Command[]) {
		const counts = new Map<string, number>();
		for (const c of commands) {
			const type = String(c.type).slice(0, 40);
			if (type.startsWith("page.") && type !== "page.modify") counts.set(type, (counts.get(type) ?? 0) + 1);
		}
		if (counts.size === 0) return;
		const roomId = internals.socketIdToRoomId.get(adapter.socketId);
		const summary = [...counts].map(([t, n]) => (n > 1 ? `${t} ×${n}` : t)).join(", ");
		console.log(`Room ${roomId ? roomKey(roomId) : "?"}: ${adapter.user.n} sent ${summary}`);
	}

	function onConnection(ws: WebSocket, user: TokenPayload) {
		// a few connections per account are enough (several tabs); more only tie up the server
		const open = (connectionsPerUser.get(user.u) ?? 0) + 1;
		if (open > MAX_CONNECTIONS_PER_USER) {
			ws.close(1008, "Too many connections");
			return;
		}
		connectionsPerUser.set(user.u, open);
		// a connection that never joins a room is closed after a while
		const idleTimer = setTimeout(() => {
			if (!internals.socketIdToRoomId.has(adapter.socketId)) ws.close(1000, "Idle");
		}, IDLE_WITHOUT_ROOM_MS);
		const adapter = new NodeWebSocketAdapter(ws, compression, user);
		adapters.set(adapter.socketId, adapter);
		console.log(`Client connected: ${user.n} (#${user.u})`);
		try {
			ws.send(adapter.middleware.sendInit());
			server.handleConnection(adapter);
		} catch (error) {
			ErrorHandler.handle(error, { source: "WebSocket.open" });
		}

		ws.on("message", (data: RawData, isBinary: boolean) => {
			if (adapter.pending >= MAX_PENDING_MESSAGES) {
				ws.close(1008, "Too many messages");
				return;
			}
			adapter.pending++;
			adapter.incoming = adapter.incoming.then(() => handleIncoming(data, isBinary)).finally(() => adapter.pending--);
		});

		async function handleIncoming(data: RawData, isBinary: boolean): Promise<void> {
			try {
				const buf = Array.isArray(data) ? Buffer.concat(data) : Buffer.from(data as ArrayBuffer);
				const payload: string | Uint8Array = isBinary ? new Uint8Array(buf) : buf.toString("utf8");
				const msg = await adapter.middleware.processIncomingMessage(payload);
				if (msg) {
					const type = (msg as { type?: string }).type;
					if (type === "sa_chat" || type === "sa_chat_history") {
						handleChat(adapter, msg as { type: string; text?: unknown });
						return;
					}
					const problem = unsafeMessage(msg);
					if (problem) {
						console.warn(`Message from ${user.n} (#${user.u}) dropped: ${problem}`);
						return;
					}
					const clientMsg = msg as ClientMessage;
					if (clientMsg.type === "create_room") {
						const denial = createRateDenial(user);
						if (denial) {
							adapter.sendMessage({ type: "error", code: ErrorCode.ROOM_FULL, message: denial });
							return;
						}
					}
					if (clientMsg.type === "create_room" || clientMsg.type === "join_room") {
						const denial = roomLimitDenial(adapter, clientMsg);
						if (denial) {
							adapter.sendMessage({ type: "error", code: ErrorCode.ROOM_FULL, message: denial });
							return;
						}
					}
					if (clientMsg.type === "command_batch") logPageCommands(adapter, clientMsg.commands);
					await server.handleMessage(adapter, clientMsg);
					if (clientMsg.type === "create_room") {
						const roomId = internals.socketIdToRoomId.get(adapter.socketId);
						if (roomId) roomMeta.create(roomId, adapter.user);
					}
				}
			} catch (error) {
				ErrorHandler.handle(error, { source: "WebSocket.message", socketId: adapter.socketId });
			}
		}

		ws.on("close", async () => {
			clearTimeout(idleTimer);
			const left = (connectionsPerUser.get(user.u) ?? 1) - 1;
			if (left > 0) connectionsPerUser.set(user.u, left);
			else connectionsPerUser.delete(user.u);
			console.log(`Client disconnected: ${user.n}`);
			adapters.delete(adapter.socketId);
			chatRate.delete(adapter.socketId);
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
