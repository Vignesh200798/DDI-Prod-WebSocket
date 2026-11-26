var express = require('express');
var app = express();
const helmet =require('helmet');

app.use(helmet.contentSecurityPolicy({
    directives: {
        defaultSrc: ["'self'"],
        scriptSrcElem: ["'self'", "'unsafe-inline'"],
        styleSrc: ["'self'", "'unsafe-inline'"],
        connectSrc: ['http://34.30.20.41:5050']
    }
}));

const keyFilePath = '/home/hemanth_ms/d360pubsub/websocket/district360-enhancement-6ab93808fe79.json';

 const server = require('http').createServer();
const io = require('socket.io')(server, {
  cors: {
    origin: '*',
    methods: ['GET', 'POST'],
    allowedHeaders: ['my-custom-header'],
    credentials: true
  }
});const jsforce = require('jsforce');

const { PubSub } = require('@google-cloud/pubsub');
const pubsub = new PubSub({
  projectId: 'district360-pubsub', // Replace with your project ID
  // keyFilename = '/home/hemanth_ms/d360pubsub/websocket/district360-enhancement-6ab93808fe79.json';// Replace with your service account key path
  keyFilename: keyFilePath,
});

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
  socket.on('sendNewMessage', (bodyData) => {
    try {
      console.log('bodydata:',bodyData);
      console.log('Received new message from client:', JSON.stringify(bodyData));
      io.emit('sendNewMessage', bodyData);
      // Perform any necessary server-side actions with the received message data here
      // Example: const message = messageData.message;
      // Publish the message to a Pub/Sub topic
    const topicName = 'projects/district360-pubsub/topics/pubsubd360'; // Replace with your Pub/Sub topic name
    const data = Buffer.from(bodyData);

    pubsub.topic(topicName).publish(data);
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

function subscribeToPlatformEvents(connection) {
  const platformEventStream = connection.streaming.createStream(
    new jsforce.StreamingExtension.Replay()
  );
  platformEventStream.subscribe({ topic: 'Testingwebsockets__e' });

  platformEventStream.on('data', (event) => {
    console.log('Received platform event:', event);
    io.emit('salesforce-message', event.payload);
  });
}




server.listen(5050, () => {
  console.log('WebSocket <<<-5050-->>> server listening on port 5050');
});

