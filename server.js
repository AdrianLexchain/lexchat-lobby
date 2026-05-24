import { createServer } from 'http';
import { WebSocketServer, WebSocket } from 'ws';

const server = createServer();
const wss = new WebSocketServer({ server });
const PORT = process.env.PORT || 6060;

// Registry of online clients: maps DID address (0x...) -> { ws, nickname, pubkey }
const activePeers = new Map();

function broadcast(payload) {
  const msg = JSON.stringify(payload);
  for (const [address, peer] of activePeers.entries()) {
    if (peer.ws.readyState === WebSocket.OPEN) {
      peer.ws.send(msg);
    }
  }
}

wss.on('connection', (ws) => {
  let clientAddress = null;
  console.log('[Lobby] New incoming socket connection.');

  ws.on('message', (message) => {
    try {
      const payload = JSON.parse(message.toString());
      const pType = payload.type;

      if (pType === 'announce') {
        const { address, nickname, pubkey } = payload;
        if (!address || !nickname || !pubkey) return;

        clientAddress = address;

        // Register client presence
        activePeers.set(address, { ws, nickname, pubkey });
        console.log(`[Lobby] Registered node: ${nickname} (${address})`);

        // Send active peer list to the newly connected client
        const peerList = [];
        const peerKeys = {};
        const peerNicks = {};
        
        for (const [addr, peer] of activePeers.entries()) {
          if (addr !== address) {
            peerList.push(addr);
            peerKeys[addr] = peer.pubkey;
            peerNicks[addr] = peer.nickname;
          }
        }

        ws.send(JSON.stringify({
          type: 'peers',
          list: peerList,
          pubkeys: peerKeys,
          nicknames: peerNicks
        }));

        // Broadcast join alert to all other clients
        broadcast({
          type: 'peer_status',
          address,
          nickname,
          pubkey,
          status: 'online'
        });

      } else if (pType === 'route') {
        // Zero-knowledge routing: forward packet to target recipient
        const { recipient, payload: envelope } = payload;
        if (!recipient || !envelope) return;

        const targetPeer = activePeers.get(recipient);
        if (targetPeer && targetPeer.ws.readyState === WebSocket.OPEN) {
          targetPeer.ws.send(JSON.stringify({
            type: 'routed_msg',
            sender: clientAddress,
            payload: envelope
          }));
        } else {
          ws.send(JSON.stringify({
            type: 'error',
            message: `Node ${recipient.slice(0, 10)}... went offline.`
          }));
        }
      }

    } catch (e) {
      console.error('[Lobby] Message parse error:', e.message);
    }
  });

  ws.on('close', () => {
    if (clientAddress && activePeers.has(clientAddress)) {
      const peer = activePeers.get(clientAddress);
      activePeers.delete(clientAddress);
      console.log(`[Lobby] Deregistered node: ${peer.nickname} (${clientAddress})`);

      // Broadcast offline leave alert to other clients
      broadcast({
        type: 'peer_status',
        address: clientAddress,
        nickname: peer.nickname,
        status: 'offline'
      });
    }
  });
});

server.listen(PORT, () => {
  console.log(`[LEXCHAT LOBBY SERVER] Listening on http://localhost:${PORT}`);
});
