const { connectWithRetry, getRetryCount } = require('/app/shared/rabbit');

const QUEUE = 'payments.queue';
const RESULTS_EXCHANGE = 'results.payment';
const MAX_RETRIES = parseInt(process.env.MAX_RETRIES) || 3;
const FAIL_RATE = parseInt(process.env.PAYMENT_FAIL_RATE) || 20;

async function main() {
  const { connection, channel } = await connectWithRetry(process.env.RABBITMQ_URL);
  await channel.prefetch(1);

  console.log(`[Payment] Consuming from ${QUEUE}, fail rate: ${FAIL_RATE}%`);

  channel.consume(QUEUE, async (msg) => {
    if (!msg) return;

    const order = JSON.parse(msg.content.toString());
    const correlationId = msg.properties.headers?.correlationId;
    const retryCount = getRetryCount(msg);

    console.log(`[Payment] Processing ${correlationId} (attempt ${retryCount + 1})`);

    try {
        const FAIL_RATE = parseInt(process.env.PAYMENT_FAIL_RATE) || 20;

        if (Math.random() * 100 < FAIL_RATE) {
            throw new Error("Payment failed due to random error");
        }

        channel.ack(msg);

        const resultEvent = {
            correlationId,
            source: "payment",
            status: "success",
            timestamp: new Date().toISOString(),
            details: { message: "Payment validated successfully" }
        };

        channel.publish('results.payment', '', Buffer.from(JSON.stringify(resultEvent)), {
            headers: { correlationId },
            contentType: "application/json"
        });

        console.log(`[Payment] Success: ${correlationId}`);
        return; 

    } catch (err) { 
      if (retryCount >= MAX_RETRIES - 1) {
        channel.publish(process.env.DLQ_EXCHANGE, '', msg.content, {
          headers: msg.properties.headers
        });
        channel.ack(msg);
        console.log(`[Payment] → DLQ after ${retryCount + 1} attempts: ${err.message}`);
      } else {
        channel.nack(msg, false, false);
        console.log(`[Payment] → Retry (attempt ${retryCount + 1}): ${err.message}`);
      }
    }
  });
}

main().catch(console.error);

