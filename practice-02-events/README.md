# Practice 2: Event-Driven Messaging with RabbitMQ

## Message Flow Explanation
When a client sends a `POST /orders` request, the **Order Service** generates a unique `correlationId` stores the order in memory and publishes an event to the `orders.exchange`. 

RabbitMQ then broadcasts this message to three queues simultaneously: `payments.queue`, `inventory.queue`, and `notifications.queue`. 
1. **Successful Path:** Each consumer processes the message, sends a result event to its specific results exchange (e.g., `results.payment`), and sends an `ack` to RabbitMQ.
2. **Failure & Retry Path:** If processing fails (simulated by fail rates), the consumer sends a `nack`. RabbitMQ moves the message to a retry queue with a 1-second TTL. After the TTL expires, the message is returned to the main consumer queue.
3. **Dead Letter Path:** After 3 failed attempts (tracked via `x-death` headers), the consumer manually publishes the message to the `orders.dlq.exchange` and acknowledges the original message to stop the cycle.

## EAI Pattern Mapping

| Pattern | Where Applied | Your Explanation |
| :--- | :--- | :--- |
| **Publish-Subscribe** | `orders.exchange` | Used to decouple the Order Service from consumers. One order event is delivered to multiple services (Payment, Inventory, Notification) at once. |
| **Dead Letter Channel** | `orders.dlq` | Messages that fail consistently are moved to a separate queue for manual inspection, preventing them from blocking the main pipeline. |
| **Correlation Identifier** | `headers.correlationId` | A unique ID attached to every message, allowing us to trace the complete lifecycle of a single order across all microservices. |
| **Guaranteed Delivery** | RabbitMQ Acknowledgments | By using manual `ack` and `nack` instead of auto-ack, we ensure that messages are only removed from the queue after successful processing. |
| **Idempotent Receiver** | `notification-service` | The service keeps track of processed `correlationId`s in a file to ensure that redelivered or duplicate messages don't trigger duplicate notifications. |