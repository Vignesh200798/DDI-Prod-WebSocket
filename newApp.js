require('dotenv').config();
var express = require('express');
var app = express();

const keyFilePath = '/home/bbrowning/websocket/ddi-field-ops-2023-e5b480c3ace7.json';

 const server = require('http').createServer();
const io = require('socket.io')(server, {
  cors: {
    origin: '*',
    methods: ['GET', 'POST'],
    allowedHeaders: ['my-custom-header'],
    credentials: true
  }
});

const jsforce = require('jsforce');

const { PubSub } = require('@google-cloud/pubsub');
const pubsub = new PubSub({
  projectId: 'ddi-field-ops-2023', // Replace with your project ID
  // keyFilename = '/home/hemanth_ms/d360pubsub/websocket/district360-enhancement-6ab93808fe79.json';// Replace with your service account key path
  keyFilename: keyFilePath,
});
//  Salesforce config — add these to your .env or hardcode for now
const SF_LOGIN_URL = process.env.SF_LOGIN_URL || 'https://login.salesforce.com';
const SF_CLIENT_ID = process.env.SF_CLIENT_ID;
const SF_CLIENT_SECRET = process.env.SF_CLIENT_SECRET;
const SF_USERNAME = process.env.SF_USERNAME;
const SF_PASSWORD = process.env.SF_PASSWORD;
const axios = require('axios');
let sfAccessToken = '';
let sfInstanceUrl = '';

//  Get Salesforce token
async function getSFToken() {
  const res = await axios.post(
    ${SF_LOGIN_URL}/services/oauth2/token,
    new URLSearchParams({
      grant_type: 'password',
      client_id: SF_CLIENT_ID,
      client_secret: SF_CLIENT_SECRET,
      username: SF_USERNAME,
      password: SF_PASSWORD
    })
  );
  sfAccessToken = res.data.access_token;
  sfInstanceUrl = res.data.instance_url;
  console.log(' Salesforce token ready');
}

//  Send to Salesforce Platform Event
async function sendToSalesforce(data) {
  try {
    console.log(' Sending to Salesforce:', JSON.stringify({
      Ambassador_Id__c: data.Id,
      Latitude__c: data.latitude,
      Longitude__c: data.longitude,
      Status__c: data.status || 'active'
    }));

    const sfRes = await axios.post(
      ${sfInstanceUrl}/services/data/v60.0/sobjects/Ambassador_Update__e,
      {
        Ambassador_Id__c: data.Id,
        Latitude__c: data.latitude,
        Longitude__c: data.longitude,
        Time__c: data.time,
        Status__c: data.status
      },
      {
        headers: {
          Authorization: Bearer ${sfAccessToken},
          'Content-Type': 'application/json'
        }
      }
    );
    console.log(' Salesforce response:', JSON.stringify(sfRes.data));
    console.log(' Sent to Salesforce');
  } catch (err) {
    if (err.response && err.response.status === 401) {
      console.log(' Token expired → re-authenticating');
      await getSFToken();
      await sendToSalesforce(data);
    } else {
      console.error(' SF Error:', JSON.stringify(err.response?.data || err.message));
    }
  }
}

io.on('connection', (socket) => {
  console.log('Client connected');

  socket.on('authenticate', (credentials) => {
    const conn = new jsforce.Connection();
    conn.login(
      credentials.username,
      credentials.password + credentials.securityToken,
      (err) => {
        if (err) {
          console.error('Salesforce authentication failed:', err);
        } else {
          console.log('Salesforce authenticated');
          subscribeToPlatformEvents(conn);
        }
      }
    );
  });

//  Event listener for custom client event
  socket.on('sendNewMessage', async (bodyData) => {
    try {
      console.log('bodydata:',bodyData);
      console.log('Received new message from client:', JSON.stringify(bodyData));
      io.emit('sendNewMessage', bodyData);
     
    const topicName = 'projects/ddi-field-ops-2023/topics/pubsubgeolocation'; // Replace with your Pub/Sub topic name
    const data = Buffer.from(bodyData);

    pubsub.topic(topicName).publish(data);
  //  NEW: Send to Salesforce Platform Event
      const parsedData = typeof bodyData === 'string' ? JSON.parse(bodyData) : bodyData;
      await sendToSalesforce(parsedData);
    } catch (error) {
      console.error('Error parsing message data:', error);
    }
  });


 socket.on('chat message', (message) => {
    console.log('Message: ' + message);
    io.emit('chat message', message);
  });

 
 

  socket.on('disconnect', () => {
    console.log('Client disconnected');
  });
});






server.listen(4749, () => {
  console.log('WebSocket <<<-4749-->>> server listening on port 4749');
});

 // io.emit('sendNewMessage', bodyData);
    io.emit('getMessageEvent', 'Hello from the server!');


 process.on('SIGINT', () => {
      console.log('Closing server...');
      server.close(() => {
        console.log('Server closed.');
        process.exit();
      });
    });
//  Get Salesforce token on startup
getSFToken().catch(err => {
  console.error(' Failed to get Salesforce token:', err.response?.data || err.message);
  process.exit(1);
});

//  Auto re-authenticate every 2 hours
setInterval(() => {
  console.log(' Scheduled token refresh...');
  getSFToken().catch(err => console.error(' Scheduled refresh failed:', err.message));
}, 2 * 60 * 60 * 1000);
