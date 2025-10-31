package com.chat.consumer;

import com.rabbitmq.client.*;
import com.google.gson.Gson;
import com.chat.model.ChatMessage;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

public class ConsumerApplication {

    private static final int NUM_CONSUMERS = 20; // One per room
    private static final String RABBITMQ_HOST = "98.93.104.194"; // Your RabbitMQ IP
    private static final Gson gson = new Gson();
    private static AtomicLong messagesProcessed = new AtomicLong(0);

    public static void main(String[] args) {
        System.out.println("Starting Consumer Application...");
        System.out.println("Connecting to RabbitMQ at: " + RABBITMQ_HOST);

        try {
            ConnectionFactory factory = new ConnectionFactory();
            factory.setHost(RABBITMQ_HOST);
            factory.setUsername("admin");
            factory.setPassword("admin123");
            factory.setAutomaticRecoveryEnabled(true);
            factory.setNetworkRecoveryInterval(5000);

            Connection connection = factory.newConnection();
            System.out.println("Connected to RabbitMQ successfully!");

            ExecutorService executor = Executors.newFixedThreadPool(NUM_CONSUMERS);

            // Start consumers for each room (1-20)
            for (int roomId = 1; roomId <= 20; roomId++) {
                final int room = roomId;
                executor.submit(() -> {
                    try {
                        startConsumer(connection, room);
                    } catch (Exception e) {
                        System.err.println("Error starting consumer for room " + room);
                        e.printStackTrace();
                    }
                });
            }

            System.out.println("All " + NUM_CONSUMERS + " consumers started!");

            // Metrics reporter - prints stats every 10 seconds
            ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1);
            scheduler.scheduleAtFixedRate(() -> {
                long count = messagesProcessed.get();
                System.out.println("Messages processed: " + count);
            }, 10, 10, TimeUnit.SECONDS);

            // Graceful shutdown hook
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                System.out.println("Shutting down...");
                try {
                    executor.shutdown();
                    scheduler.shutdown();
                    connection.close();
                    System.out.println("Shutdown complete");
                } catch (Exception e) {
                    e.printStackTrace();
                }
            }));

            // Keep application running
            System.out.println("Consumer application is running. Press Ctrl+C to stop.");
            Thread.currentThread().join();

        } catch (Exception e) {
            System.err.println("Fatal error in Consumer Application!");
            e.printStackTrace();
            System.exit(1);
        }
    }

    private static void startConsumer(Connection connection, int roomId) throws Exception {
        Channel channel = connection.createChannel();
        String queueName = "room." + roomId;

        // Set prefetch count for better performance
        channel.basicQos(10);

        System.out.println("Consumer started for " + queueName);

        // Delivery callback - called when message arrives
        DeliverCallback deliverCallback = (consumerTag, delivery) -> {
            try {
                String messageJson = new String(delivery.getBody(), "UTF-8");
                ChatMessage message = gson.fromJson(messageJson, ChatMessage.class);

                // Process the message
                processMessage(message);

                // Acknowledge message
                channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);

                // Increment counter
                messagesProcessed.incrementAndGet();

            } catch (Exception e) {
                System.err.println("Error processing message in " + queueName);
                e.printStackTrace();
                // Negative acknowledge - requeue the message
                try {
                    channel.basicNack(delivery.getEnvelope().getDeliveryTag(), false, true);
                } catch (Exception ex) {
                    ex.printStackTrace();
                }
            }
        };

        // Cancel callback
        CancelCallback cancelCallback = consumerTag -> {
            System.out.println("Consumer cancelled: " + consumerTag);
        };

        // Start consuming (auto-ack = false for manual acknowledgment)
        channel.basicConsume(queueName, false, deliverCallback, cancelCallback);
    }

    private static void processMessage(ChatMessage message) {
        // In a real system, you would:
        // 1. Find all WebSocket sessions for this room
        // 2. Broadcast the message to all connected clients
        // 3. Handle any broadcast failures

        // For now, we just log it (optional - comment out for production)
        // System.out.println("Processed: Room=" + message.getRoomId() +
        //                   " User=" + message.getUsername() +
        //                   " Msg=" + message.getMessage());
    }
}