const { PubSub } = require('@google-cloud/pubsub');
const pubsub = new PubSub({
  projectId: 'district360-pubsub', // Replace with your project ID
  keyFilename: '/home/hemanth_ms/d360pubsub/websocket/district360-enhancement-6ab93808fe79.json' // Replace with your service account key path
});
// const keyFilePath = '/home/hemanth_ms/d360pubsub/websocket/district360-enhancement-6ab93808fe79.json';
const topicName = 'projects/district360-pubsub/topics/pubsubd360'; // Replace with your Pub/Sub topic name
const subscriptionName = 'projects/district360-pubsub/subscriptions/subscriptiond360'; // Replace with your subscription name

const subscription = pubsub.topic(topicName).subscription(subscriptionName);

subscription.on('bodyData', (bodyData) => {
  const terminalMessage = bodyData.data.toString();
  console.log('Received terminal message:', terminalMessage);

  // Acknowledge the message
  bodyData.ack();
});
