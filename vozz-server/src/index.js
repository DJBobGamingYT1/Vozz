import { DurableObject } from "cloudflare:workers";

export class MyDurableObject extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
  }

  async fetch(request) {
    if (request.headers.get("Upgrade") !== "websocket") {
      return new Response("Expected WebSocket upgrade", { status: 426 });
    }

    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);

    // Hibernation WebSocket API: lets Cloudflare hibernate idle DOs cleanly
    this.ctx.acceptWebSocket(server);

    const url = new URL(request.url);
    const room = url.searchParams.get("room") || "general";
    const user = url.searchParams.get("user") || "anon";
    server.serializeAttachment({ room, user });

    console.log("User " + user + " Joined on Room " + room);

    return new Response(null, {
      status: 101,
      webSocket: client,
    });
  }

  async webSocketMessage(ws, message) {
    const meta = ws.deserializeAttachment() || { room: "general", user: "anon" };
    const text = typeof message === "string" ? message : new TextDecoder().decode(message);

    const payload = JSON.stringify({
      type: "chat",
      room: meta.room,
      user: meta.user,
      text,
      time: Date.now(),
    });

    for (const peer of this.ctx.getWebSockets()) {
      const peerMeta = peer.deserializeAttachment() || { room: "general" };
      if (peerMeta.room === meta.room && peer.readyState === WebSocket.READY_STATE_OPEN) {
        try {
          peer.send(payload);
        } catch {
          // Ignore dead sockets; webSocketClose/Error handles cleanup
        }
      }
    }
  }

  async webSocketClose(ws, code, reason, wasClean) {
    try {
      ws.close(code, reason || "Bye");
      console.log("Some User Left a Room");
    } catch {
      // Already closed
    }
  }

  async webSocketError(ws, error) {
    try {
      ws.close(1011, "WebSocket error");
    } catch {
      // Already closed
    }
  }
}

export default {
  async fetch(request, env) {
    // Optional: block requests missing your shared client key if VOZZ_CLIENT_KEY is set
    if (env.VOZZ_CLIENT_KEY) {
      const providedKey = request.headers.get("X-Vozz-Key");
      if (providedKey !== env.VOZZ_CLIENT_KEY) {
        return new Response("Unauthorized", { status: 401 });
      }
    }

    const url = new URL(request.url);
    const room = url.searchParams.get("room") || "general";

    // One Durable Object instance per room name
    const id = env.MY_DURABLE_OBJECT.idFromName(`room:${room}`);
    const stub = env.MY_DURABLE_OBJECT.get(id);

    if (request.headers.get("Upgrade") === "websocket") {
      return stub.fetch(request);
    }

    return new Response(`Vozz chat room endpoint ready (room: ${room}). Connect via WebSocket.`, {
      status: 200,
    });
  },
};