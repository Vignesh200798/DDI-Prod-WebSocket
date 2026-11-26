const { PubSub } = require('@google-cloud/pubsub');

// Replace with your actual Google Cloud project ID
const projectId = 'd360';

// Creates a client
const pubSubClient = new PubSub({ projectId });

// Replace with your desired topic and subscription names
const topicName = 'projects/district360-enhancement/topics/d360';
const subscriptionName = 'd360-sub';

// Publish a message to a topic
async function publishMessage() {
  const data = JSON.stringify({ message: 'Hello, Pub/Sub!' });
  const dataBuffer = Buffer.from(data);

  const topic = pubSubClient.topic(topicName);

  const messageId = await topic.publish(dataBuffer);
  console.log(`Message ${messageId} published.`);
}

// Subscribe to a topic and receive messages
async function receiveMessages() {
  const subscription = pubSubClient.subscription(subscriptionName);

  subscription.on('message', (message) => {
    console.log(`Received message: ${message.id}`);
    console.log(`Data: ${message.data}`);
    console.log(`Attributes: ${JSON.stringify(message.attributes)}`);

    // Acknowledge the message to remove it from the subscription
    message.ack();
  });

  // This will keep the Node.js process running and listening for messages
  console.log('Listening for messages...');
}

// Call the functions to publish and subscribe
publishMessage().catch(console.error);
receiveMessages().catch(console.error);
