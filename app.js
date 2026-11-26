require('dotenv').config();
const express = require('express');
const http = require('http');
const socketIo = require('socket.io');
const axios = require('axios');
const { PubSub } = require('@google-cloud/pubsub');

const app = express();
const server = http.createServer(app);

const io = socketIo(server, {
  cors: { origin: '*' }
});

const PORT = 4976;

// =====================
// SALESFORCE CONFIG
// =====================
const SF_LOGIN_URL = process.env.SF_LOGIN_URL || 'https://login.salesforce.com';
const SF_CLIENT_ID = process.env.SF_CLIENT_ID;
const SF_CLIENT_SECRET = process.env.SF_CLIENT_SECRET;
const SF_USERNAME = process.env.SF_USERNAME;
const SF_PASSWORD = process.env.SF_PASSWORD;

// =====================
// PUBSUB
// =====================
const pubsub = new PubSub({
  projectId: 'ddi-field-ops-2023',
  keyFilename: '/home/bbrowning/websocket/websocket-main/ddi-field-ops-2023-e5b480c3ace7.json'
});

// =====================
// STATE
// =====================
let sf = {
  token: null,
  instanceUrl: null,
  refreshing: false
};

// =====================
// GLOBAL BUFFER
// =====================
const latestMap = new Map(); // userId → latest GPS

// =====================
// SALESFORCE LOGIN
// =====================
async function refreshToken() {
  if (sf.refreshing) return;
  sf.refreshing = true;

  try {
    const res = await axios.post(
      `${SF_LOGIN_URL}/services/oauth2/token`,
      new URLSearchParams({
        grant_type: 'password',
        client_id: SF_CLIENT_ID,
        client_secret: SF_CLIENT_SECRET,
        username: SF_USERNAME,
        password: SF_PASSWORD
      })
    );

    sf.token = res.data.access_token;
    sf.instanceUrl = res.data.instance_url;

    console.log(' Salesforce authenticated');

  } catch (err) {
    console.error(' SF login failed:', err.response?.data || err.message);
  } finally {
    sf.refreshing = false;
  }
}

// =====================
// SOCKET CONNECTION
// =====================
io.on('connection', (socket) => {
  console.log('🔌 Client connected');

  socket.on('sendNewMessage', async (bodyData) => {
    try {
      const data =
        typeof bodyData === 'string'
          ? JSON.parse(bodyData)
          : bodyData;

      console.log(' GPS RECEIVED:', data);

      // =====================
      // STORE ONLY LATEST PER USER
      // =====================
      const prev = latestMap.get(data.Id);

      if (
        !prev ||
        prev.latitude !== data.latitude ||
        prev.longitude !== data.longitude
      ) {
        latestMap.set(data.Id, data);
      }

      // =====================
      // PUBSUB (optional)
      // =====================
      try {
        const topic = 'projects/ddi-field-ops-2023/topics/pubsubgeolocation';

        await pubsub.topic(topic).publishMessage({
          data: Buffer.from(JSON.stringify(data))
        });

        console.log(' PubSub sent');
      } catch (e) {
        console.log(' PubSub error:', e.message);
      }

    } catch (error) {
      console.error(' Error parsing message:', error);
    }
  });

  socket.on('disconnect', () => {
    console.log(' Client disconnected');
  });
});

// =====================
// BATCH SENDER (EVERY 2 SEC)
// =====================
setInterval(async () => {

  if (latestMap.size === 0) return;

  if (!sf.token || !sf.instanceUrl) {
    await refreshToken();
    if (!sf.token) return;
  }

  const records = Array.from(latestMap.values());

  try {
    const chunkSize = 200;

    for (let i = 0; i < records.length; i += chunkSize) {

      const chunk = records.slice(i, i + chunkSize);

      await axios.post(
        `${sf.instanceUrl}/services/data/v60.0/composite/sobjects`,
        {
          allOrNone: false,
          records: chunk.map(d => ({
            attributes: { type: "Ambassador_Update__e" },
            Ambassador_Id__c: d.Id,
            Latitude__c: d.latitude,
            Longitude__c: d.longitude,
            Time__c: d.time,
            Status__c: d.status || 'active'
          }))
        },
        {
          headers: {
            Authorization: `Bearer ${sf.token}`,
            'Content-Type': 'application/json'
          }
        }
      );
    }

    console.log(` Batch sent: ${records.length} users`);

    // clear only after success
    latestMap.clear();

  } catch (err) {

    if (err.response?.status === 401) {
      console.log('Token expired → refreshing');
      await refreshToken();
    } else {
      console.error('Batch error:', err.response?.data || err.message);
    }
  }

}, 2000); //  every 2 seconds

// =====================
// START SERVER
// =====================
server.listen(PORT, async () => {
  console.log(` Server running on ${PORT}`);
  await refreshToken();
});

// =====================
//  TOKEN AUTO REFRESH (ADDED FROM SB)
// =====================
setInterval(() => {
  console.log(' Scheduled token refresh...');
  refreshToken();
}, 2 * 60 * 60 * 1000);

// =====================
// CLEAN EXIT
// =====================
process.on('SIGINT', () => {
  console.log(' Closing server...');
  server.close(() => {
    console.log('Server closed.');
    process.exit();
  });
});
