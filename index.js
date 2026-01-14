'use strict';

const WebSocket = require('ws');

class WebsocketHandler {
  constructor({ port = 8001, broadcastIncoming = true } = {}) {
    this.port = port;
    this.broadcastIncoming = broadcastIncoming;

    this._wss = null;
    this._clients = new Set();
  }

  start() {
    this._wss = new WebSocket.Server({
      port: this.port,
      perMessageDeflate: false
    });

    console.log(`[websocket] server listening on port ${this.port}`);

    this._wss.on('connection', (ws, req) => {
      this._clients.add(ws);
      console.log(
        `[websocket] client connected (${this._clients.size}) from ${req.socket.remoteAddress}`
      );

      ws.on('message', (data, isBinary) => {
        const raw = isBinary ? data : data.toString('utf8');

        // Try JSON, fall back to plain text
        let msg = raw;
        try {
          msg = JSON.parse(raw);
        } catch (_) {
          // keep as string
        }

        // console.log('[websocket] received:', msg);

        // Default behavior: echo back to sender
        // If you want broadcast-on-receive, set broadcastIncoming=true
        if (this.broadcastIncoming) {
          this.broadcast(msg, ws); // broadcast to everyone except sender
        } else {
          this.send(msg, ws); // echo to sender
        }
      });

      ws.on('close', (code, reason) => {
        this._clients.delete(ws);
        console.log(
          `[websocket] client disconnected (${this._clients.size}) code=${code} reason=${reason?.toString?.() || ''}`
        );
      });

      ws.on('error', (err) => {
        console.log('[websocket] client error:', err?.message || err);
        this._clients.delete(ws);
        // ws will usually close itself after error; this is just defensive:
        try { ws.terminate(); } catch (_) {}
      });

      // Optional: tell the client it’s connected
      this.send({ type: 'hello', msg: 'connected' }, ws);
    });

    this._wss.on('error', (err) => {
      console.error('[websocket] server error:', err);
    });
  }

  stop() {
    if (!this._wss) return;

    for (const ws of this._clients) {
      try { ws.close(1001, 'server shutting down'); } catch (_) {}
    }
    this._clients.clear();

    this._wss.close();
    this._wss = null;
    console.log('[websocket] server stopped');
  }

  // Send to ONE client (if ws provided), otherwise broadcast to all clients
  send(message, ws = null) {
    const payload = typeof message === 'string' ? message : JSON.stringify(message);

    if (ws) {
      if (ws.readyState === WebSocket.OPEN) ws.send(payload);
      return;
    }

    for (const client of this._clients) {
      if (client.readyState === WebSocket.OPEN) client.send(payload);
    }
  }

  // Broadcast to all clients; optionally exclude one (e.g. sender)
  broadcast(message, excludeWs = null) {
    const payload = typeof message === 'string' ? message : JSON.stringify(message);

    for (const client of this._clients) {
      if (client === excludeWs) continue;
      if (client.readyState === WebSocket.OPEN) client.send(payload);
    }
  }

  get numClients() {
    return this._clients.size;
  }
}

// Usage
const wsh = new WebsocketHandler({
  port: 8001,
  broadcastIncoming: true // set true if you want incoming messages broadcast to everyone
});
wsh.start();

// Example: from elsewhere in your app you can call:
// wsh.send({ type: 'server', msg: 'hi everyone' });
