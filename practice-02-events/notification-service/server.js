const fs = require('fs');
const { connectWithRetry, getRetryCount } = require('/app/shared/rabbit');

const PROCESSED_IDS_FILE = "/data/processed-ids.json";
const LOG_FILE = "/data/notification.log";
let processedIds = [];

try {
  if (fs.existsSync(PROCESSED_IDS_FILE)) processedIds = JSON.parse(fs.readFileSync(PROCESSED_IDS_FILE));
} catch (e) { processedIds = []; }

async function start() {
  const { channel } = await connectWithRetry(process.env.RABBITMQ_URL);
  await channel.prefetch(1);

  channel.consume("notifications.queue", (msg) => {
    if (!msg) return;
    const order = JSON.parse(msg.content.toString());
    const correlationId = msg.properties.headers.correlationId;
    const retryCount = getRetryCount(msg);

    if (processedIds.includes(correlationId)) {
      return channel.ack(msg);
    }

    try {
      const logEntry = {
        correlationId, orderId: order.orderId,
        customerId: order.customerId, timestamp: new Date().toISOString(),
        message: "Order received"
      };
      fs.appendFileSync(LOG_FILE, JSON.stringify(logEntry) + "\n");
      processedIds.push(correlationId);
      fs.writeFileSync(PROCESSED_IDS_FILE, JSON.stringify(processedIds));

      channel.ack(msg);
      channel.publish("results.notification", '', Buffer.from(JSON.stringify({
        correlationId, source: "notification", status: "success",
        timestamp: new Date().toISOString(),
        details: { message: "Notification logged" }
      })), { headers: { correlationId }, contentType: "application/json" });
    } catch (err) {
      if (retryCount >= (parseInt(process.env.MAX_RETRIES) || 3) - 1) {
        channel.publish('orders.dlq.exchange', '', msg.content, { headers: msg.properties.headers });
        channel.ack(msg);
      } else {
        channel.nack(msg, false, false);
      }
    }
  });
}
start();