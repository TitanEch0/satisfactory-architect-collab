# satisfactory-architect-collab

Collaboration server for **satisfactory.example.com**: the multi-user server of
[Satisfactory Architect](https://github.com/ArthurHeitmann/satisfactory-architect) (Deno, `server/`), run on **Node.js 24**.
The site and its PHP backend live in the repo **satisfactory-architect-site**.

## How it works

- `upstream/` is the upstream repo as a **git submodule** (pinned to `c008042`). The room and sync logic from `upstream/server` is used unchanged.
- `src/main.ts` replaces the Deno parts:
  - `Deno.serve` / `upgradeWebSocket` → `node:http` + `ws`
  - `@mainframe-api/deno-sqlite` → `node:sqlite`
  - `@mongodb-js/zstd` → `node:zlib` zstd
  - CLI args → environment variables
- **Access control** (added):
  - a WebSocket needs a short-lived token from the site's `GET /api/collab/token` (logged-in users only), sent as the subprotocol `auth.<token>`;
  - the Origin must be in `ALLOWED_ORIGINS`;
  - the token is `base64url(JSON {u, n, l, exp}) . base64url(HMAC-SHA256(payload, COLLAB_SECRET))`.
- **Limits** (added; set in the site's admin panel → Einstellungen, permission `settings.manage`):
  - loaded every 60 s from `LIMITS_URL` (default `<first ALLOWED_ORIGIN>/api/collab/limits`); the last values stay when the site cannot be reached;
  - people per room (default 4): upstream's `maxClients`, also changed in rooms that are already open (applies to the next join, nobody is removed);
  - active rooms on the server (default 20) and rooms per user (default 3): checked in `main.ts` before a `create_room`/`join_room` reaches upstream;
  - refusals are sent as `error` / `ROOM_FULL` in the user's site language (`l` in the token).
- **Room metadata** (added, own SQLite file `room-meta.sqlite` next to `DATABASE_PATH`): creator, linked factory, removed users, closed flag.
- **HTTP API** (added):
  - `GET /api/rooms/<id>` – participants, creator, linked factory; `Authorization: Bearer <token>`, only for people connected to that room;
  - `POST /api/rooms/<id>/kick {u}` – creator only; the user's connections get an error message and are closed, rejoining is refused;
  - `PUT /api/rooms/<id>/factory {id, title}` – creator only;
  - CORS for `ALLOWED_ORIGINS`;
  - `GET /internal/rooms`, `POST /internal/rooms/<key>/close` – for the site's admin panel, header `X-Internal-Auth` =
    hex HMAC-SHA256("internal-api", COLLAB_SECRET); rooms are named by `key` = first 16 hex chars of sha256(room id), never by id.
- **Chat** (added): own WebSocket messages `sa_chat {text}` / `sa_chat_history` are handled in `main.ts` and never reach upstream;
  the last 100 messages per active room stay in memory only; max 8 messages per 10 s per connection, 500 characters.
- **Order and sync check** (added): incoming messages of a connection are handled one after another (zstd decompression is async and
  could reorder them). Every `heartbeat_response` carries `sa_pages` (the room's page ids); the site's client compares it with its own
  list and offers "Neu synchronisieren" when they stay different. Heartbeats also carry `sa_names` (upstream user id → site user name) for cursor labels and "follow". Page changes are logged as `Room <key>: <user> sent page.add, …`.
- `POST /internal/stats {start, weeks}` – rooms created per week (admin statistics), active rooms and connections.
- `POST /internal/rooms/members {room_id}` – members, removed users and linked factory title (the site checks invitations with it).
- The upstream welcome message lists every room id; that is turned off, because here a room id is the invite secret.
- A new `app/app.mjs` is picked up automatically: the server checks its own file every 20 s and exits after a deploy, and `keepalive.sh` starts it again.

## Build

```
git clone --recurse-submodules <this repo>
npm install
node build.mjs
```

`dist/` then contains `app.mjs` (single bundle, no native modules), `package.json`, `keepalive.sh`, `keepalive.php` and `htaccess`.

## Server (Plesk, collab.example.com, domain id 54, subscription example.com)

```
/var/www/vhosts/example.com/collab.example.com/
  app/app.mjs, app/package.json
  config.env        0600: COLLAB_SECRET, ALLOWED_ORIGINS, DATABASE_PATH, PORT=38471, HOST=127.0.0.1, NODE_OPTIONS
  data/rooms.sqlite
  logs/app.log      (rotated at 5 MB by keepalive.sh)
  run/app.pid
  keepalive.sh / keepalive.php
  public/.htaccess  Apache forwards HTTP + WebSockets to 127.0.0.1:38471 (mod_proxy_wstunnel)
```

- **Why no Node.js Toolkit:** Plesk runs Node apps through Passenger under Apache here, and that breaks WebSockets (a 101 response
  with a chunked body). So the app runs as a plain process.
- **Keepalive:** Plesk scheduled task #151 runs every minute. It is a "PHP script" task, PHP 8.3.37, running
  `collab.example.com/keepalive.php`, which calls keepalive.sh. "Run a command" tasks are chrooted (no Node there).
- **Secret:** `COLLAB_SECRET` must equal `collab_secret` in the site's `config.collab.php`.
- **DNS:** A record `collab` → 203.0.113.10 at Cloudflare (not proxied). TLS: Let's Encrypt via Plesk.

## Deploy

Upload `dist/app.mjs` to `app/app.mjs`. The running server notices the new file within 20 s and exits, and the keepalive task starts the
new version within a minute. Open sessions see "Server is restarting..." and can reconnect.

## Updating upstream

```
cd upstream && git fetch && git checkout <new commit> && cd ..
node build.mjs
git add upstream && git commit
```

Use the same upstream commit as the site repo's `upstream/` subtree, so client and server speak the same protocol.

## License / Lizenz

Code written for this project: MIT (`LICENSE`). The original Satisfactory Architect code by Arthur Heitmann in `upstream/`
is **not** covered by it – he allowed its use and publication, but his repository has no license. Game data and icons
belong to Coffee Stain Studios. Details: `NOTICE.md`.
