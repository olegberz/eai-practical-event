const express = require('express');
const { v4: uuidv4 } = require('uuid');
const { connectWithRetry } = require('/app/shared/rabbit');

const app = express();
app.use(express.json());

const PORT = process.env.PORT || 3000;
const orders = []; 

async function start() {
    console.log("[Order] Connecting to RabbitMQ...");
    
    const { channel } = await connectWithRetry(process.env.RABBITMQ_URL);

    app.post('/orders', (req, res) => {
        const correlationId = uuidv4();
        const enrichedOrder = { 
            ...req.body, 
            orderId: "ord-" + correlationId.substring(0, 8),
            correlationId, 
            timestamp: new Date().toISOString() 
        };

        channel.publish('orders.exchange', '', Buffer.from(JSON.stringify(enrichedOrder)), {
            headers: { correlationId },
            contentType: 'application/json'
        });

        orders.push(enrichedOrder);
        console.log(`[Order] Placed: ${correlationId}`);
        res.status(201).json({ correlationId, status: "accepted" });
    });

    app.get('/orders/:id', (req, res) => {
        const order = orders.find(o => o.correlationId === req.params.id);
        if (!order) return res.status(404).json({ error: "Not found" });
        res.json(order);
    });

    app.get('/health', (req, res) => {
        res.status(200).json({ status: 'ok' });
    });

    app.listen(PORT, () => {
        console.log(`[Order] Listening on port ${PORT}`);
    });
}

start().catch(err => {
    console.error("[Order] Fatal startup error:", err);
    process.exit(1);
});