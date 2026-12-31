import express from 'express';
import http from 'node:http';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { WebSocketServer } from 'ws';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const app = express();
const server = http.createServer(app);
const wss = new WebSocketServer({ server });

app.use(express.static(path.join(__dirname, 'public')));

// Salas por instanceId / channelId da call
const rooms = new Map();

function broadcast(roomId, sender, data) {
    const room = rooms.get(roomId);
    if (!room) return;
    const msg = JSON.stringify(data);
    for (const client of room) {
        if (client !== sender && client.readyState === 1) {
            client.send(msg);
        }
    }
}

function sendToPeer(roomId, targetPeerId, data) {
    const room = rooms.get(roomId);
    if (!room) return;
    const msg = JSON.stringify(data);
    for (const client of room) {
        if (client.peerId === targetPeerId && client.readyState === 1) {
            client.send(msg);
            break;
        }
    }
}

wss.on('connection', (ws) => {
    let currentRoom = null;
    let peerId = Math.random().toString(36).slice(2, 10);

    ws.on('message', (raw) => {
        let msg;
        try {
            msg = JSON.parse(raw.toString());
        } catch {
            return;
        }

        if (msg.type === 'join') {
            currentRoom = msg.roomId || 'default';
            if (!rooms.has(currentRoom)) rooms.set(currentRoom, new Set());
            rooms.get(currentRoom).add(ws);
            ws.peerId = peerId;

            ws.send(JSON.stringify({ type: 'joined', peerId, count: rooms.get(currentRoom).size }));
            broadcast(currentRoom, ws, { type: 'peer-joined', peerId });
            return;
        }

        if (currentRoom) {
            if (msg.to) {
                sendToPeer(currentRoom, msg.to, { ...msg, from: peerId });
            } else {
                broadcast(currentRoom, ws, { ...msg, from: peerId });
            }
        }
    });

    ws.on('close', () => {
        if (currentRoom && rooms.has(currentRoom)) {
            rooms.get(currentRoom).delete(ws);
            broadcast(currentRoom, ws, { type: 'peer-left', peerId });
            if (rooms.get(currentRoom).size === 0) {
                rooms.delete(currentRoom);
            }
        }
    });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
    console.log(`🚀 Activity rodando na porta ${PORT}`);
});
