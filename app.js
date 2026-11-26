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

const SF_LOGIN_URL =
  process.env.SF_LOGIN_URL || 'https://login.salesforce.com';

const SF_CLIENT_ID = process.env.SF_CLIENT_ID;
const SF_CLIENT_SECRET = process.env.SF_CLIENT_SECRET;
const SF_USERNAME = process.env.SF_USERNAME;
const SF_PASSWORD = process.env.SF_PASSWORD;

// =====================
// PUBSUB CONFIGURATION
// =====================

const ENABLE_PUBSUB =
  process.env.ENABLE_PUBSUB === 'true';

let pubsub = null;

if (ENABLE_PUBSUB) {
  pubsub = new PubSub({
    projectId: 'ddi-field-ops-2023',
    keyFilename:
      '/home/bbrowning/websocket/websocket-main/ddi-field-ops-2023-e5b480c3ace7.json'
  });

  console.log('Pub/Sub publishing enabled');
} else {
  console.log('Pub/Sub publishing disabled');
}

const PUBSUB_TOPIC =
  'projects/ddi-field-ops-2023/topics/pubsubgeolocation';

// =====================
// STATE
// =====================

let sf = {
  token: null,
  instanceUrl: null,
  refreshing: false
};

// =====================
// LATEST GPS BUFFER
// =====================

// Stores only the latest GPS coordinates per ambassador.
const latestMap = new Map();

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

    console.log('Salesforce authenticated');

  } catch (err) {

    console.error(
      'Salesforce login failed:',
      err.response?.data || err.message
    );

  } finally {

    sf.refreshing = false;

  }
}

// =====================
// SOCKET CONNECTION
// =====================

io.on('connection', (socket) => {

  console.log('Client connected');

  socket.on('sendNewMessage', async (bodyData) => {

    try {

      const data =
        typeof bodyData === 'string'
          ? JSON.parse(bodyData)
          : bodyData;

      if (
        !data ||
        !data.Id ||
        data.latitude == null ||
        data.longitude == null
      ) {
        console.error('Invalid GPS payload:', data);
        return;
      }

      console.log('GPS RECEIVED:', data);

      // =====================
      // UPDATE LATEST GPS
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
      // OPTIONAL PUBSUB
      // =====================

      if (ENABLE_PUBSUB) {

        try {

          await pubsub.topic(PUBSUB_TOPIC).publishMessage({
            data: Buffer.from(JSON.stringify(data))
          });

          console.log('Pub/Sub sent');

        } catch (e) {

          console.error('Pub/Sub error:', e.message);

        }

      }

    } catch (error) {

      console.error('Error processing message:', error);

    }

  });

  socket.on('disconnect', () => {

    console.log('Client disconnected');

  });

});

// =====================
// SALESFORCE BATCH SENDER
// EVERY 2 SECONDS
// =====================

setInterval(async () => {

  if (latestMap.size === 0) return;

  if (!sf.token || !sf.instanceUrl) {

    await refreshToken();

    if (!sf.token) return;

  }

  // Take a snapshot of the latest GPS records.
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

            attributes: {
              type: 'Ambassador_Update__e'
            },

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

    console.log(`Batch sent: ${records.length} users`);

    // Remove only records that haven't been updated
    // since this batch was captured.
    for (const record of records) {

      if (latestMap.get(record.Id) === record) {

        latestMap.delete(record.Id);

      }

    }

  } catch (err) {

    if (err.response?.status === 401) {

      console.log('Token expired - refreshing');

      await refreshToken();

    } else {

      console.error(
        'Batch error:',
        err.response?.data || err.message
      );

    }

  }

}, 2000);

// =====================
// SERVER START
// =====================

server.listen(PORT, async () => {

  console.log(`Server running on port ${PORT}`);

  await refreshToken();

});

// =====================
// TOKEN AUTO REFRESH
// EVERY 2 HOURS
// =====================

setInterval(() => {

  console.log('Scheduled token refresh');

  refreshToken();

}, 2 * 60 * 60 * 1000);

// =====================
// CLEAN EXIT
// =====================

process.on('SIGINT', () => {

  console.log('Closing server');

  server.close(() => {

    console.log('Server closed');

    process.exit();

  });

});
