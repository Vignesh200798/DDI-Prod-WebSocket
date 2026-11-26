const { PubSub } = require('@google-cloud/pubsub');
// const {PubSub} = require('@google-cloud/pubsub');
// const grpc = require('grpc');
const grpc = require('@grpc/grpc-js');

// const pubsub = new PubSub({grpc});
// Replace with your service account JSON key file path
//const keyFilePath = "C:\Users\HP\Downloads\district360-enhancement-6ab93808fe79.json"
const keyFilePath = '/home/hemanth_ms/d360pubsub/websocket/district360-enhancement-6ab93808fe79.json';

// Replace with the Pub/Sub topic name

// Initialize the Pub/Sub client
const pubsub = new PubSub({
  grpc,
  projectId: 'district360-pubsub', // Replace with your project ID
  // // keyFilename: 'path/to/your/service-account-key.json' // Replace with your service account key path
  // keyFilename: keyFilePath,
});
const topicName = 'projects/district360-pubsub/topics/pubsubd360';
//const subscriptionName = 'projects/district360-pubsub/subscriptions/subscriptiond360'; // Replace with your subscription name
//const subscriptionName = 'projects/district360-pubsub/subscriptions/d360sub'; // Replace with your subscription name
const subscriptionName = 'projects/district360-pubsub/subscriptions/Testing1 '; // Replace with your subscription name


const subscription = pubsub.topic(topicName).subscription(subscriptionName);

subscription.on('bodyData', (bodyData) => {
  const terminalMessage = bodyData.data.toString();
  console.log('Received terminal message:', terminalMessage);

  // Acknowledge the message
  bodyData.ack();
});
// async function publishMessage() {
//   const data = JSON.stringify({ message: 'Your message content' });
//   const messageId = await pubsub.topic(topicName).publish(data);
//   console.log(`Message ${messageId} published.`);
// }

async function publishMessage() {
  const data = JSON.stringify({ message: 'Your message content' });
  const dataBuffer = Buffer.from(data); // Convert JSON string to Buffer
  try {
    const messageId = await pubsub.topic(topicName).publish(dataBuffer);
    console.log(`Message ${messageId} published.`);
  } catch (error) {
    console.error('Error publishing message:', error);
  }
}

// setInterval(publishMessage, 5000); // Send a message every 5 seconds









// const { PubSub } = require('@google-cloud/pubsub');

// // Replace with your service account JSON key file path
// const keyFilePath = "C:\Users\HP\Downloads\district360-enhancement-6ab93808fe79.json"

// // Replace with the Pub/Sub topic name
// const topicName = projects/district360-enhancement/topics/d360

// // Initialize the Pub/Sub client
// const pubsub = new PubSub({
//   keyFilename: keyFilePath,
// });

// async function publishMessage() {
//   const data = JSON.stringify({ message: 'Your message content' });
//   const messageId = await pubsub.topic(topicName).publish(data);
//   console.log(`Message ${messageId} published.`);
// }

// setInterval(publishMessage, 5000); // Send a message every 5 seconds
