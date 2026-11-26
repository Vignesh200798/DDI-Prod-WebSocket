const WebSocket = require('ws');
const http = require('http');

const server = http.createServer((req, res) => {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('WebSocket proxy server is running');
});

const wss = new WebSocket.Server({ server });

wss.on('connection', (ws) => {
    // Connect to the target WebSocket server (replace with your target URL)
    const targetWs = new WebSocket('wss://34.170.211.120:4549');

    targetWs.on('message', (message) => {
        // Handle messages received from the target WebSocket server
        ws.send(message);
    });

    ws.on('message', (message) => {
        // Handle messages received from the LWC
        targetWs.send(message);
    });

    ws.on('close', () => {
        // Handle WebSocket connection close events
        targetWs.close();
    });
});

server.listen(8080, () => {
    console.log('WebSocket proxy server is listening on port 8080');
});
