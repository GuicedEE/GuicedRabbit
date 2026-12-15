package com.guicedee.rabbit.regression;

import com.google.inject.Inject;
import com.google.inject.Key;
import com.google.inject.name.Named;
import com.google.inject.name.Names;
import com.guicedee.client.IGuiceContext;
import com.guicedee.rabbit.QueueConsumer;
import com.guicedee.rabbit.QueueDefinition;
import com.guicedee.rabbit.QueueExchange;
import com.guicedee.rabbit.QueueOptions;
import com.guicedee.rabbit.QueuePublisher;
import com.guicedee.rabbit.RabbitConnectionOptions;
import com.guicedee.rabbit.implementations.RabbitMQPreDestroy;
import com.guicedee.rabbit.implementations.RabbitMQPreStartup;
import com.guicedee.vertx.spi.VertXPreStartup;
import io.github.classgraph.ClassGraph;
import io.github.classgraph.ScanResult;
import io.vertx.rabbitmq.RabbitMQMessage;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class RabbitDiscoveryTest {
    private static final String PACKAGE = RabbitDiscoveryTest.class.getPackageName();
    private static final String CONNECTION = "coverage.connection";
    private static final String EXCHANGE = "coverage-exchange";
    private static final String QUEUE = "coverage-consumer";

    @Test
    void scansConsumersAndPublishersAndAppliesScopedOptions() throws Exception {
        try (var scan = scan(Connection.class, Exchange.class, Consumer.class, PublisherFields.class)) {
            withScan(scan, Map.of(
                    "RABBITMQ_COVERAGE_CONNECTION_HOST", "scoped.example",
                    "RABBITMQ_HOST", "fallback.example",
                    "RABBITMQ_COVERAGE_CONNECTION_ADDRESSES", "one.example:5672,two.example:5673",
                    "RABBITMQ_COVERAGE_EXCHANGE_EXCHANGE_TYPE", "invalid-type",
                    "RABBITMQ_COVERAGE_CONSUMER_QUEUE_FETCH_COUNT", "7",
                    "RABBITMQ_COVERAGE_CONSUMER_QUEUE_AUTO_ACK", "true"), () -> {
                assertTrue(runStartup());
                var connections = RabbitMQPreStartup.getPackageRabbitMqConnections().get(PACKAGE);
                assertEquals(1, connections.size(), "The consumer and publisher scan share one connection");
                var connection = connections.getFirst();
                assertEquals(CONNECTION, connection.value());
                assertEquals("scoped.example", connection.host());
                assertArrayEquals(new String[]{"one.example:5672", "two.example:5673"}, connection.addresses());
                assertEquals(23, connection.requestedHeartbeat());
                assertEquals(250L, connection.reconnectInterval());
                assertTrue(connection.automaticRecoveryOnInitialConnection());
                assertFalse(connection.includeProperties());
                assertFalse(connection.registerWriteHandler());
                assertEquals("HTTPS", connection.hostnameVerificationAlgorithm());
                assertArrayEquals(new String[]{"amqp"}, connection.applicationLayerProtocols());

                var exchange = RabbitMQPreStartup.getExchangeDefinitions().get(EXCHANGE);
                assertEquals(QueueExchange.ExchangeType.Topic, exchange.exchangeType());
                assertEquals(EXCHANGE, RabbitMQPreStartup.getPackageExchanges().get(PACKAGE));
                assertEquals(Map.of(QUEUE, Consumer.class), RabbitMQPreStartup.getQueueConsumerClass());
                assertEquals(Key.get(Consumer.class, Names.named(QUEUE)),
                        RabbitMQPreStartup.getQueueConsumerKeys().get(QUEUE));
                var options = RabbitMQPreStartup.getQueueConsumerDefinitions().get(QUEUE).options();
                assertEquals(7, options.fetchCount());
                assertTrue(options.autoAck());
                assertFalse(options.keepMostRecent());
                assertFalse(options.autobind());
                assertTrue(options.dedicatedChannel());
                assertTrue(options.dedicatedConnection());
                assertEquals(EXCHANGE + "_" + QUEUE, RabbitMQPreStartup.getQueueRoutingKeys().get(QUEUE));

                var publishers = RabbitMQPreStartup.getQueuePublisherDefinitions();
                assertEquals(3, publishers.size());
                assertEquals(QUEUE, publishers.get(QUEUE).value(), "The consumer definition owns the shared queue");
                assertEquals("default-publisher", publishers.get("default-publisher").value());
                assertTrue(publishers.get("default-publisher").options().autoAck());
                assertEquals(EXCHANGE, publishers.get("default-publisher").exchange());
                assertEquals("explicit-publisher", publishers.get("explicit-publisher").value());
                assertEquals("other-exchange", RabbitMQPreStartup.getQueueExchangeNames().get("explicit-publisher"));
                assertEquals(Key.get(QueuePublisher.class, Names.named("explicit-publisher")),
                        RabbitMQPreStartup.getQueuePublisherKeys().get("explicit-publisher"));
            });
        }
    }

    @Test
    void failsDiscoveryWhenConnectionHasNoExchange() throws Exception {
        try (var scan = scan(Connection.class)) {
            withScan(scan, Map.of(), () -> {
                var failure = assertThrows(ExecutionException.class, RabbitDiscoveryTest::runStartup);
                assertInstanceOf(IllegalStateException.class, failure.getCause());
                assertEquals("No @QueueExchange Declared for Package - " + PACKAGE, failure.getCause().getMessage());
                assertTrue(RabbitMQPreStartup.getExchangeDefinitions().isEmpty());
                assertTrue(RabbitMQPreStartup.getQueueConsumerDefinitions().isEmpty());
            });
        }
    }

    private static ScanResult scan(Class<?>... classes) {
        return new ClassGraph()
                .enableClasspathEntries(RabbitDiscoveryTest.class.getProtectionDomain().getCodeSource().getLocation())
                .acceptClasses(Arrays.stream(classes).map(Class::getName).toArray(String[]::new))
                .enableClassInfo()
                .enableAnnotationInfo()
                .enableMethodInfo()
                .enableFieldInfo()
                .ignoreFieldVisibility()
                .scan(2);
    }

    private static boolean runStartup() throws Exception {
        return new RabbitMQPreStartup().onStartup().getFirst().toCompletionStage().toCompletableFuture()
                .get(10, TimeUnit.SECONDS);
    }

    private static void withScan(ScanResult scan, Map<String, String> settings, CheckedAction action) throws Exception {
        IGuiceContext context = (IGuiceContext) Proxy.newProxyInstance(IGuiceContext.class.getClassLoader(),
                new Class<?>[]{IGuiceContext.class}, (proxy, method, arguments) -> {
                    if (method.getName().equals("getScanResult")) {
                        return scan;
                    }
                    throw new AssertionError("Unexpected context call: " + method.getName());
                });
        var previousContext = IGuiceContext.contexts.put("default", context);
        var previousSettings = new LinkedHashMap<String, String>();
        try {
            previousSettings.put("GUICEDEE_DISCOVERY_MODE", System.setProperty("GUICEDEE_DISCOVERY_MODE", "scan"));
            settings.forEach((name, value) -> previousSettings.put(name, System.setProperty(name, value)));
            new VertXPreStartup().onStartup().getFirst().toCompletionStage().toCompletableFuture()
                    .get(10, TimeUnit.SECONDS);
            action.run();
        } finally {
            try {
                new RabbitMQPreDestroy().onDestroy();
                VertXPreStartup.closeVertx().toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
            } finally {
                IGuiceContext.contexts.remove("default");
                if (previousContext != null) {
                    IGuiceContext.contexts.put("default", previousContext);
                }
                previousSettings.forEach((name, oldValue) -> {
                    if (oldValue == null) {
                        System.clearProperty(name);
                    } else {
                        System.setProperty(name, oldValue);
                    }
                });
            }
        }
    }

    @FunctionalInterface
    private interface CheckedAction {
        void run() throws Exception;
    }

    @RabbitConnectionOptions(value = CONNECTION, requestedHeartbeat = 23, reconnectInterval = 250,
            automaticRecoveryOnInitialConnection = true, includeProperties = false, registerWriteHandler = false,
            hostnameVerificationAlgorithm = "HTTPS", applicationLayerProtocols = "amqp")
    public static class Connection {}

    @QueueExchange(value = EXCHANGE, exchangeType = QueueExchange.ExchangeType.Topic)
    public static class Exchange {}

    @QueueDefinition(value = QUEUE, options = @QueueOptions(keepMostRecent = false, autobind = false,
            dedicatedChannel = true, dedicatedConnection = true))
    public static class Consumer implements QueueConsumer {
        @Override
        public void consume(RabbitMQMessage message) {}
    }

    public static class PublisherFields {
        @Inject @Named("default-publisher")
        private QueuePublisher defaultPublisher;

        @Inject @Named("explicit-publisher") @QueueDefinition(value = "explicit-publisher", exchange = "other-exchange")
        private QueuePublisher explicitPublisher;

        @Inject @Named(QUEUE) @QueueDefinition("ignored-duplicate")
        private QueuePublisher sharedPublisher;

        @Inject @Named("static-publisher")
        private static QueuePublisher staticPublisher;

        @Inject @Named("final-publisher")
        private final QueuePublisher finalPublisher = null;

        @Named("uninjected-publisher")
        private QueuePublisher uninjectedPublisher;
    }
}
