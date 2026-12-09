package com.guicedee.rabbit.test;

import com.google.inject.Key;
import com.google.inject.name.Names;
import com.guicedee.client.IGuiceContext;
import com.guicedee.client.services.IGuiceDiscovery;
import com.guicedee.rabbit.QueueConsumer;
import com.guicedee.rabbit.QueueDefinition;
import com.guicedee.rabbit.QueueExchange;
import com.guicedee.rabbit.QueueOptions;
import com.guicedee.rabbit.QueuePublisher;
import com.guicedee.rabbit.RabbitConnectionOptions;
import com.guicedee.rabbit.implementations.RabbitMQModule;
import com.guicedee.rabbit.implementations.RabbitMQPreStartup;
import com.guicedee.rabbit.implementations.RabbitPostStartup;
import com.rabbitmq.client.ConnectionFactory;
import io.vertx.rabbitmq.RabbitMQMessage;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.RabbitMQContainer;
import org.testcontainers.utility.DockerImageName;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

@Tag("integration")
public class RabbitResetTest {
    private static final String ENABLED = "GUICEDEE_RABBIT_RESET_FIXTURE";
    private static final String QUEUE = "RABBITMQ_RESET_QUEUE_QUEUE_NAME";
    private static final String EXCHANGE = "RABBITMQ_RESET_EXCHANGE_EXCHANGE_NAME";
    private static final String PASSWORD = "RABBITMQ_RESET_CONNECTION_PASSWORD";
    private static final LinkedBlockingQueue<String> RECEIVED = new LinkedBlockingQueue<>();

    @Test
    void resetsDestinationsAndConnectionsInOneProcess() throws Exception {
        var image = DockerImageName.parse("rabbitmq:4-management@sha256:753099a19b577c322117f793f864b3129cbba96d40317221a69d73976e3c843c")
                .asCompatibleSubstituteFor("rabbitmq");
        try (var broker = new RabbitMQContainer(image)) {
            broker.start();
            var observerFactory = new ConnectionFactory();
            observerFactory.setUri(broker.getAmqpUrl());
            try (var observer = observerFactory.newConnection(); var channel = observer.createChannel()) {
                var context = IGuiceContext.instance();
                Map<String, String> properties = new HashMap<>();
                // Caller-owned consumer on the observer connection: Guice must never touch it.
                var callerReceived = new LinkedBlockingQueue<String>();
                channel.queueDeclare("caller-queue", false, true, true, null);
                channel.basicConsume("caller-queue", true, (tag, delivery) ->
                        callerReceived.offer(new String(delivery.getBody(), java.nio.charset.StandardCharsets.UTF_8)),
                        tag -> {});
                try {
                    set(properties, "GUICEDEE_DISCOVERY_MODE", "spi");
                    set(properties, ENABLED, "true");
                    set(properties, QUEUE, "reset-a");
                    set(properties, EXCHANGE, "reset-exchange-a");
                    set(properties, "RABBITMQ_RESET_CONNECTION_HOST", broker.getHost());
                    set(properties, "RABBITMQ_RESET_CONNECTION_PORT", String.valueOf(broker.getAmqpPort()));
                    set(properties, "RABBITMQ_RESET_CONNECTION_USER", observerFactory.getUsername());
                    set(properties, PASSWORD, observerFactory.getPassword());

                    var first = context.inject();
                    awaitReady(context);
                    assertEquals(1, channel.queueDeclarePassive("reset-a").getConsumerCount());
                    publish(first.getInstance(publisher("reset-a")), "message-a");
                    var firstClient = RabbitMQModule.getPackageClients().values().iterator().next();
                    context.destroy();
                    assertFalse(firstClient.isConnected());
                    assertEquals(0, channel.queueDeclarePassive("reset-a").getConsumerCount());
                    assertClean();

                    System.setProperty(QUEUE, "reset-b");
                    System.setProperty(EXCHANGE, "reset-exchange-b");
                    var second = context.inject();
                    awaitReady(context);
                    assertNotSame(first, second);
                    assertNull(second.getExistingBinding(publisher("reset-a")));
                    assertEquals(0, channel.queueDeclarePassive("reset-a").getConsumerCount());
                    assertEquals(1, channel.queueDeclarePassive("reset-b").getConsumerCount());
                    publish(second.getInstance(publisher("reset-b")), "message-b");
                    context.destroy();
                    assertEquals(0, channel.queueDeclarePassive("reset-b").getConsumerCount());
                    assertClean();
                    assertTrue(observer.isOpen(), "The caller-owned connection must survive both resets");
                    assertEquals(1, channel.queueDeclarePassive("caller-queue").getConsumerCount());
                    channel.basicPublish("", "caller-queue", null, "caller-after".getBytes(java.nio.charset.StandardCharsets.UTF_8));
                    assertEquals("caller-after", callerReceived.poll(15, TimeUnit.SECONDS));
                    assertNull(callerReceived.poll(500, TimeUnit.MILLISECONDS));

                    System.setProperty(PASSWORD, "invalid-fixture-password");
                    context.inject();
                    var failure = assertThrows(ExecutionException.class, () -> awaitReady(context));
                    assertTrue(failure.toString().contains("ACCESS_REFUSED"), failure.toString());
                    context.destroy();
                    assertClean();

                    System.setProperty(ENABLED, "false");
                    var disabled = context.inject();
                    awaitReady(context);
                    assertNull(disabled.getExistingBinding(publisher("reset-b")));
                    assertClean();
                    System.out.println("RABBIT_RESET_OK A=1 B=1 afterDestroy=0 failedStart=clean disabled=0");
                } finally {
                    try {
                        context.destroy();
                    } finally {
                        properties.forEach((key, previous) -> {
                            if (previous == null) System.clearProperty(key);
                            else System.setProperty(key, previous);
                        });
                        RECEIVED.clear();
                    }
                }
            }
        }
    }

    private static void awaitReady(IGuiceContext context) throws Exception {
        context.getLoadingFinished().toCompletionStage().toCompletableFuture().get(20, TimeUnit.SECONDS);
    }

    private static void publish(QueuePublisher publisher, String message) throws Exception {
        publisher.publish(message);
        assertEquals(message, RECEIVED.poll(15, TimeUnit.SECONDS));
        assertNull(RECEIVED.poll(500, TimeUnit.MILLISECONDS), "Unexpected duplicate delivery");
    }

    private static void assertClean() {
        assertTrue(RabbitMQModule.getPackageClients().isEmpty());
        assertTrue(RabbitMQModule.getExchangeClients().isEmpty());
        assertTrue(RabbitMQModule.getPackageConnectionFutures().isEmpty());
        assertTrue(RabbitMQPreStartup.getPackageRabbitMqConnections().isEmpty());
        assertTrue(RabbitMQPreStartup.getQueueConsumerDefinitions().isEmpty());
        assertTrue(RabbitPostStartup.getQueueConsumerFutures().isEmpty());
    }

    private static Key<QueuePublisher> publisher(String queue) {
        return Key.get(QueuePublisher.class, Names.named(queue));
    }

    private static void set(Map<String, String> original, String key, String value) {
        original.put(key, System.setProperty(key, value));
    }

    @RabbitConnectionOptions(value = "reset-connection", connectionTimeout = 3000)
    @QueueExchange(value = "reset-exchange", exchangeType = QueueExchange.ExchangeType.Direct, durable = true)
    public static class Connection {}

    @QueueDefinition(value = "reset-queue", options = @QueueOptions(durable = true, autoAck = true,
            transacted = false, fetchCount = 10))
    public static class Handler implements QueueConsumer {
        @Override
        public void consume(RabbitMQMessage message) {
            RECEIVED.offer(message.body().toString());
        }
    }

    public static class Index implements IGuiceDiscovery<Index> {
        @Override
        public List<Class<?>> classes() {
            return Boolean.getBoolean(ENABLED) ? List.of(Connection.class, Handler.class) : List.of();
        }
    }
}
