import { DurableObject } from "cloudflare:workers";

const PROTOCOL_VERSION = 2;
const APP_ID = "com.mafianours.game";
const MAX_PAYLOAD_BYTES = 128 * 1024;
const CODE_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
const WS_READY_STATE_OPEN = 1;
const GLOBAL_HUB_NAME = "mafia-nours-global-hub-v1";

function corsHeaders(extra = {}) {
  return Object.assign(
    {
      "Access-Control-Allow-Origin": "*",
      "Access-Control-Allow-Methods": "GET, HEAD, OPTIONS",
      "Access-Control-Allow-Headers": "Content-Type",
      "Cache-Control": "no-store, no-cache, must-revalidate",
      "Content-Type": "application/json; charset=utf-8",
    },
    extra
  );
}

function jsonResponse(obj, status = 200, method = "GET") {
  if (method === "HEAD") {
    return new Response(null, { status, headers: corsHeaders() });
  }
  return new Response(JSON.stringify(obj), { status, headers: corsHeaders() });
}

function randomHex(byteLength) {
  const bytes = new Uint8Array(byteLength);
  crypto.getRandomValues(bytes);
  let out = "";
  for (let i = 0; i < bytes.length; i++) {
    out += bytes[i].toString(16).padStart(2, "0");
  }
  return out;
}

function generateCandidateCode() {
  const bytes = new Uint8Array(6);
  crypto.getRandomValues(bytes);
  let code = "";
  for (let i = 0; i < 6; i++) {
    code += CODE_ALPHABET[bytes[i] % CODE_ALPHABET.length];
  }
  return code;
}

function safeParse(raw) {
  try {
    if (typeof raw === "string") return JSON.parse(raw);
    if (raw instanceof ArrayBuffer) {
      return JSON.parse(new TextDecoder().decode(raw));
    }
    return null;
  } catch {
    return null;
  }
}

function payloadByteLength(raw) {
  if (typeof raw === "string") return new TextEncoder().encode(raw).byteLength;
  if (raw instanceof ArrayBuffer) return raw.byteLength;
  return 0;
}

function normalizeWssUrl(raw) {
  const s = String(raw || "").trim();
  if (!s) return "";
  if (s.startsWith("https://")) return "wss://" + s.slice("https://".length);
  return s;
}

export class MafiaRelayHub extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.ctx = ctx;
    this.env = env;
    this.sql = ctx.storage.sql;
    this.startedAt = Date.now();

    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS rooms (
        code TEXT PRIMARY KEY,
        host_token TEXT NOT NULL,
        beacon_json TEXT NOT NULL,
        host_disconnected_at INTEGER,
        created_at INTEGER NOT NULL
      )
    `);
  }

  getHostGraceMs() {
    const n = Number(this.env.HOST_GRACE_MS || 25000);
    return Number.isFinite(n) ? Math.max(2000, n) : 25000;
  }

  getMaxRooms() {
    const n = Number(this.env.MAX_ROOMS || 250);
    return Number.isFinite(n) ? Math.max(10, n) : 250;
  }

  getMaxClientsPerRoom() {
    const n = Number(this.env.MAX_CLIENTS_PER_ROOM || 20);
    return Number.isFinite(n) ? Math.max(2, n) : 20;
  }

  getAttachment(ws) {
    try {
      const att = ws.deserializeAttachment();
      if (att && typeof att === "object") return att;
    } catch {}
    return { role: null, roomCode: null, clientId: null };
  }

  setAttachment(ws, role, roomCode, clientId) {
    try {
      ws.serializeAttachment({ role, roomCode, clientId });
    } catch {}
  }

  sendJson(ws, obj) {
    if (!ws || ws.readyState !== WS_READY_STATE_OPEN) return;
    try {
      ws.send(JSON.stringify(obj));
    } catch {}
  }

  getRoomRow(code) {
    const rows = this.sql
      .exec(
        "SELECT code, host_token, beacon_json, host_disconnected_at, created_at FROM rooms WHERE code = ?",
        code
      )
      .toArray();
    return rows.length > 0 ? rows[0] : null;
  }

  getRoomSockets(code) {
    let hostWs = null;
    const guests = [];
    const allSockets = this.ctx.getWebSockets();
    for (let i = 0; i < allSockets.length; i++) {
      const s = allSockets[i];
      const att = this.getAttachment(s);
      if (att.roomCode !== code) continue;
      if (att.role === "host") {
        hostWs = s;
      } else if (att.role === "guest" && att.clientId) {
        guests.push({ ws: s, clientId: att.clientId });
      }
    }
    return { hostWs, guests };
  }

  generateUniqueRoomCode() {
    for (let i = 0; i < 32; i++) {
      const cand = generateCandidateCode();
      if (!this.getRoomRow(cand)) return cand;
    }
    return randomHex(3).toUpperCase();
  }

  destroyRoom(code, reasonText, closeCode = 4000) {
    const row = this.getRoomRow(code);
    this.sql.exec("DELETE FROM rooms WHERE code = ?", code);

    const { guests } = this.getRoomSockets(code);
    for (let i = 0; i < guests.length; i++) {
      const { ws, clientId } = guests[i];
      this.setAttachment(ws, null, null, null);
      this.sendJson(ws, { cmd: "error", roomCode: code, clientId, data: reasonText });
      try {
        ws.close(closeCode, "Room closed");
      } catch {}
    }

    if (row) {
      this.rescheduleGraceAlarm();
    }
  }

  rescheduleGraceAlarm() {
    const graceMs = this.getHostGraceMs();
    const rows = this.sql
      .exec(
        "SELECT MIN(host_disconnected_at) AS min_ts FROM rooms WHERE host_disconnected_at IS NOT NULL"
      )
      .toArray();
    const minTs = rows.length > 0 ? rows[0].min_ts : null;
    if (minTs !== null && minTs !== undefined) {
      const nextAt = Math.max(Date.now() + 250, Number(minTs) + graceMs);
      this.ctx.storage.setAlarm(nextAt).catch(() => {});
    } else {
      this.ctx.storage.deleteAlarm().catch(() => {});
    }
  }

  sweepExpiredRooms() {
    const now = Date.now();
    const graceMs = this.getHostGraceMs();
    const rows = this.sql
      .exec("SELECT code, host_disconnected_at FROM rooms")
      .toArray();

    for (let i = 0; i < rows.length; i++) {
      const row = rows[i];
      const { hostWs } = this.getRoomSockets(row.code);
      if (hostWs && hostWs.readyState === WS_READY_STATE_OPEN) continue;

      if (row.host_disconnected_at !== null && row.host_disconnected_at !== undefined) {
        if (now - Number(row.host_disconnected_at) >= graceMs) {
          this.destroyRoom(
            row.code,
            "گوشی میزبان نتوانست دوباره متصل شود و اتاق بسته شد.",
            4000
          );
        }
      } else {
        // Orphaned room without active host socket and no grace timer
        this.destroyRoom(row.code, "گوشی میزبان اتاق را بست یا ارتباطش قطع شد.", 4000);
      }
    }
  }

  async alarm() {
    this.sweepExpiredRooms();
    this.rescheduleGraceAlarm();
  }

  cleanupSocket(ws, allowHostGrace) {
    const att = this.getAttachment(ws);
    if (!att || !att.roomCode) return;

    const code = att.roomCode;
    const role = att.role;
    const clientId = att.clientId;
    this.setAttachment(ws, null, null, null);

    const row = this.getRoomRow(code);
    if (!row) return;

    if (role === "host") {
      const { hostWs, guests } = this.getRoomSockets(code);
      // If another newer host socket already resumed this room, do nothing
      if (hostWs && hostWs !== ws) return;

      if (!allowHostGrace || guests.length === 0) {
        this.destroyRoom(code, "گوشی میزبان اتاق را بست یا ارتباطش قطع شد.", 4000);
        return;
      }

      const now = Date.now();
      const graceMs = this.getHostGraceMs();
      this.sql.exec("UPDATE rooms SET host_disconnected_at = ? WHERE code = ?", now, code);

      for (let i = 0; i < guests.length; i++) {
        this.sendJson(guests[i].ws, {
          cmd: "host_reconnecting",
          roomCode: code,
          clientId: guests[i].clientId,
          data: String(graceMs),
        });
      }
      this.rescheduleGraceAlarm();
    } else if (role === "guest" && clientId) {
      const { hostWs } = this.getRoomSockets(code);
      if (hostWs && hostWs.readyState === WS_READY_STATE_OPEN) {
        this.sendJson(hostWs, { cmd: "client_left", roomCode: code, clientId, data: "" });
      }
    }
  }

  async fetch(request) {
    const url = new URL(request.url);
    const method = request.method || "GET";

    if (method === "OPTIONS") {
      return new Response(null, { status: 204, headers: corsHeaders() });
    }

    const upgrade = (request.headers.get("Upgrade") || "").toLowerCase();
    if (upgrade === "websocket") {
      const pair = new WebSocketPair();
      const client = pair[0];
      const server = pair[1];

      this.ctx.acceptWebSocket(server);
      this.setAttachment(server, null, null, null);

      return new Response(null, { status: 101, webSocket: client });
    }

    if (url.pathname === "/health" || url.pathname === "/") {
      this.sweepExpiredRooms();
      const countRow = this.sql.exec("SELECT COUNT(*) AS cnt FROM rooms").one();
      const clientsCount = this.ctx.getWebSockets().length;
      return jsonResponse(
        {
          ok: true,
          service: "mafia-nours-relay",
          runtime: "cloudflare-workers-do-sqlite",
          protocolVersion: PROTOCOL_VERSION,
          rooms: Number(countRow ? countRow.cnt : 0),
          clients: clientsCount,
          uptimeSec: Math.floor((Date.now() - this.startedAt) / 1000),
          proto: url.protocol.replace(":", ""),
          ts: Date.now(),
        },
        200,
        method
      );
    }

    if (url.pathname === "/rooms") {
      this.sweepExpiredRooms();
      const rows = this.sql.exec("SELECT code, beacon_json FROM rooms").toArray();
      const publicRooms = [];

      for (let i = 0; i < rows.length; i++) {
        const row = rows[i];
        const { hostWs } = this.getRoomSockets(row.code);
        if (!hostWs || hostWs.readyState !== WS_READY_STATE_OPEN) continue;

        const beacon = safeParse(row.beacon_json) || {};
        if (beacon.isPrivate) continue;
        beacon.roomCode = row.code;
        publicRooms.push(beacon);
      }

      return jsonResponse({ ok: true, rooms: publicRooms }, 200, method);
    }

    return jsonResponse({ ok: false, error: "Not found" }, 404, method);
  }

  async webSocketMessage(ws, raw) {
    if (payloadByteLength(raw) > MAX_PAYLOAD_BYTES) return;
    const pkt = safeParse(raw);
    if (!pkt || typeof pkt.cmd !== "string") return;

    const att = this.getAttachment(ws);

    switch (pkt.cmd) {
      case "ping": {
        this.sendJson(ws, {
          cmd: "pong",
          roomCode: att.roomCode || "",
          clientId: att.clientId || "",
          data: "",
        });
        break;
      }

      case "host": {
        this.cleanupSocket(ws, false);
        this.sweepExpiredRooms();

        const countRow = this.sql.exec("SELECT COUNT(*) AS cnt FROM rooms").one();
        if (Number(countRow ? countRow.cnt : 0) >= this.getMaxRooms()) {
          this.sendJson(ws, {
            cmd: "error",
            roomCode: "",
            clientId: "host",
            data: "ظرفیت اتاق‌های سرور موقتاً پر است. چند لحظه بعد تلاش کنید.",
          });
          return;
        }

        const code = this.generateUniqueRoomCode();
        const hostToken = randomHex(16);
        const beacon = safeParse(pkt.data) || {};
        beacon.roomCode = code;

        this.sql.exec(
          "INSERT INTO rooms (code, host_token, beacon_json, host_disconnected_at, created_at) VALUES (?, ?, ?, NULL, ?)",
          code,
          hostToken,
          JSON.stringify(beacon),
          Date.now()
        );
        this.setAttachment(ws, "host", code, "host");

        this.sendJson(ws, {
          cmd: "hosted",
          roomCode: code,
          clientId: "host",
          data: JSON.stringify({
            hostToken,
            graceMs: this.getHostGraceMs(),
            protocolVersion: PROTOCOL_VERSION,
          }),
        });
        break;
      }

      case "resume_host": {
        this.cleanupSocket(ws, false);
        const code = String(pkt.roomCode || "").trim().toUpperCase();
        const payload = safeParse(pkt.data) || {};
        const token = String(payload.hostToken || "");
        const row = this.getRoomRow(code);

        if (!row || !token || row.host_token !== token) {
          this.sendJson(ws, {
            cmd: "error",
            roomCode: code,
            clientId: "host",
            data: "امکان بازیابی نشست میزبان وجود ندارد.",
          });
          return;
        }

        const { hostWs: oldHostWs, guests } = this.getRoomSockets(code);
        if (oldHostWs && oldHostWs !== ws) {
          this.setAttachment(oldHostWs, null, null, null);
          try {
            oldHostWs.close(4002, "Host resumed on new connection");
          } catch {}
        }

        this.sql.exec("UPDATE rooms SET host_disconnected_at = NULL WHERE code = ?", code);
        this.setAttachment(ws, "host", code, "host");
        this.rescheduleGraceAlarm();

        const clientIds = guests.map((g) => g.clientId);
        this.sendJson(ws, {
          cmd: "hosted",
          roomCode: code,
          clientId: "host",
          data: JSON.stringify({
            hostToken: row.host_token,
            graceMs: this.getHostGraceMs(),
            resumed: true,
            protocolVersion: PROTOCOL_VERSION,
            clients: clientIds,
          }),
        });

        for (let i = 0; i < guests.length; i++) {
          this.sendJson(guests[i].ws, {
            cmd: "host_reconnected",
            roomCode: code,
            clientId: guests[i].clientId,
            data: "",
          });
        }
        break;
      }

      case "close_room": {
        if (att.role !== "host" || !att.roomCode) return;
        const code = att.roomCode;
        this.setAttachment(ws, null, null, null);
        this.destroyRoom(code, "میزبان اتاق را بست.", 4000);
        break;
      }

      case "update_room": {
        if (att.role !== "host" || !att.roomCode) return;
        const row = this.getRoomRow(att.roomCode);
        if (!row) return;
        const nextBeacon = safeParse(pkt.data);
        if (nextBeacon) {
          nextBeacon.roomCode = att.roomCode;
          this.sql.exec(
            "UPDATE rooms SET beacon_json = ? WHERE code = ?",
            JSON.stringify(nextBeacon),
            att.roomCode
          );
        }
        break;
      }

      case "join": {
        this.cleanupSocket(ws, false);
        const code = String(pkt.roomCode || "").trim().toUpperCase();
        const row = this.getRoomRow(code);
        const { hostWs, guests } = this.getRoomSockets(code);

        if (!row || !hostWs || hostWs.readyState !== WS_READY_STATE_OPEN) {
          this.sendJson(ws, {
            cmd: "error",
            roomCode: code,
            clientId: "",
            data: "اتاقی با این کد روی سرور پیدا نشد.",
          });
          return;
        }

        if (guests.length >= this.getMaxClientsPerRoom()) {
          this.sendJson(ws, {
            cmd: "error",
            roomCode: code,
            clientId: "",
            data: "ظرفیت اتصال این اتاق تکمیل است.",
          });
          return;
        }

        const clientId = "c_" + randomHex(6);
        this.setAttachment(ws, "guest", code, clientId);

        this.sendJson(ws, { cmd: "joined", roomCode: code, clientId, data: "" });
        this.sendJson(hostWs, { cmd: "client_joined", roomCode: code, clientId, data: "" });
        break;
      }

      case "to_host": {
        if (att.role !== "guest" || !att.roomCode) return;
        const row = this.getRoomRow(att.roomCode);
        if (!row) {
          this.sendJson(ws, {
            cmd: "error",
            roomCode: att.roomCode,
            clientId: att.clientId,
            data: "اتاق بسته شده است.",
          });
          return;
        }

        const { hostWs } = this.getRoomSockets(att.roomCode);
        if (!hostWs || hostWs.readyState !== WS_READY_STATE_OPEN) {
          if (row.host_disconnected_at !== null && row.host_disconnected_at !== undefined) {
            this.sendJson(ws, {
              cmd: "host_reconnecting",
              roomCode: att.roomCode,
              clientId: att.clientId,
              data: String(this.getHostGraceMs()),
            });
          } else {
            this.sendJson(ws, {
              cmd: "error",
              roomCode: att.roomCode,
              clientId: att.clientId,
              data: "ارتباط با گوشی میزبان قطع شد.",
            });
          }
          return;
        }

        this.sendJson(hostWs, {
          cmd: "to_host",
          roomCode: att.roomCode,
          clientId: att.clientId,
          data: pkt.data || "",
        });
        break;
      }

      case "to_client": {
        if (att.role !== "host" || !att.roomCode || !pkt.clientId) return;
        const { guests } = this.getRoomSockets(att.roomCode);
        for (let i = 0; i < guests.length; i++) {
          if (guests[i].clientId === pkt.clientId) {
            this.sendJson(guests[i].ws, {
              cmd: "from_host",
              roomCode: att.roomCode,
              clientId: pkt.clientId,
              data: pkt.data || "",
            });
            break;
          }
        }
        break;
      }

      case "broadcast": {
        if (att.role !== "host" || !att.roomCode) return;
        const { guests } = this.getRoomSockets(att.roomCode);
        const serialized = JSON.stringify({
          cmd: "from_host",
          roomCode: att.roomCode,
          clientId: "",
          data: pkt.data || "",
        });
        for (let i = 0; i < guests.length; i++) {
          const cws = guests[i].ws;
          if (cws && cws.readyState === WS_READY_STATE_OPEN) {
            try {
              cws.send(serialized);
            } catch {}
          }
        }
        break;
      }

      case "signal": {
        if (!att.roomCode || !att.clientId) return;
        const { hostWs, guests } = this.getRoomSockets(att.roomCode);
        const targetId = String(pkt.clientId || "").trim();
        const forwarded = {
          cmd: "signal",
          roomCode: att.roomCode,
          clientId: att.clientId,
          data: pkt.data || "",
        };

        if (targetId === "host") {
          if (hostWs && hostWs !== ws) this.sendJson(hostWs, forwarded);
        } else if (targetId) {
          for (let i = 0; i < guests.length; i++) {
            if (guests[i].clientId === targetId && guests[i].ws !== ws) {
              this.sendJson(guests[i].ws, forwarded);
              break;
            }
          }
        } else {
          if (hostWs && hostWs !== ws) this.sendJson(hostWs, forwarded);
          for (let i = 0; i < guests.length; i++) {
            if (guests[i].ws !== ws) this.sendJson(guests[i].ws, forwarded);
          }
        }
        break;
      }

      case "kick": {
        if (att.role !== "host" || !att.roomCode || !pkt.clientId) return;
        const { guests } = this.getRoomSockets(att.roomCode);
        for (let i = 0; i < guests.length; i++) {
          if (guests[i].clientId === pkt.clientId) {
            this.setAttachment(guests[i].ws, null, null, null);
            try {
              guests[i].ws.close(4001, "Kicked");
            } catch {}
            break;
          }
        }
        break;
      }
    }
  }

  async webSocketClose(ws, code, reason) {
    this.cleanupSocket(ws, true);
    try {
      ws.close(code || 1000, reason || "");
    } catch {}
  }

  async webSocketError(ws) {
    this.cleanupSocket(ws, true);
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const method = request.method || "GET";

    if (method === "OPTIONS") {
      return new Response(null, { status: 204, headers: corsHeaders() });
    }

    // Permanent built-in endpoint registry served directly from Cloudflare Edge (no extra host needed)
    if (url.pathname === "/relay_endpoints.json") {
      const defaultPrimary = `${url.protocol === "https:" ? "wss:" : "ws:"}//${url.host}/ws`;
      const primary = normalizeWssUrl(env.PRIMARY_RELAY_OVERRIDE) || defaultPrimary;
      const fallbacks = String(env.FALLBACK_RELAYS || "")
        .split(",")
        .map((s) => normalizeWssUrl(s))
        .filter((s) => s && s.toLowerCase() !== primary.toLowerCase());

      if (primary.toLowerCase() !== defaultPrimary.toLowerCase() && defaultPrimary.startsWith("wss://")) {
        fallbacks.push(defaultPrimary);
      }

      return jsonResponse(
        {
          schemaVersion: 1,
          appId: APP_ID,
          revision: Math.max(1, Number(env.CONFIG_REVISION || 1)),
          updatedAtUtc: new Date().toISOString(),
          primary,
          fallbacks,
        },
        200,
        method
      );
    }

    const upgrade = (request.headers.get("Upgrade") || "").toLowerCase();
    const isWsRoute = upgrade === "websocket" && (url.pathname === "/ws" || url.pathname === "/");
    const isHubHttpRoute = url.pathname === "/health" || url.pathname === "/rooms" || url.pathname === "/";

    if (!isWsRoute && !isHubHttpRoute) {
      return jsonResponse({ ok: false, error: "Not found" }, 404, method);
    }

    const id = env.MAFIA_RELAY_HUB.idFromName(GLOBAL_HUB_NAME);
    const stub = env.MAFIA_RELAY_HUB.get(id);
    return stub.fetch(request);
  },
};