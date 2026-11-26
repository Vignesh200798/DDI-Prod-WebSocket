const express = require('express');
const http = require('http');
const WebSocket = require('ws');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });  // Create WebSocket server

// WebSocket server logic
wss.on('connection', (ws) => {
  // WebSocket server logic
});
// ... Your WebSocket and other code ...

const port = process.env.PORT || 5656;
server.listen(port, () => {
  console.log(`WebSocket server listening on port ${port}`);
});
