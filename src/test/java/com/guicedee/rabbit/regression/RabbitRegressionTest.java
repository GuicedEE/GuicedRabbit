package com.guicedee.rabbit.regression;

import com.guicedee.rabbit.QueueConsumer;
import com.guicedee.rabbit.QueueDefinition;
import com.guicedee.rabbit.QueueExchange;
import com.guicedee.rabbit.QueueOptions;
import com.guicedee.rabbit.QueuePublisher;
import com.guicedee.rabbit.RabbitConnectionOptions;
import com.guicedee.rabbit.implementations.RabbitMQModule;
import com.guicedee.rabbit.implementations.RabbitMQPreDestroy;
import com.guicedee.rabbit.implementations.RabbitMQPreStartup;
import com.guicedee.rabbit.implementations.RabbitPostStartup;
import com.guicedee.rabbit.implementations.def.QueueOptionsDefault;
import com.guicedee.rabbit.test.RabbitResetTest;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.rabbitmq.RabbitMQClient;
import io.vertx.rabbitmq.RabbitMQConsumer;
import io.vertx.rabbitmq.RabbitMQMessage;
import org.junit.jupiter.api.Test;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RabbitRegressionTest {
    private static final String EXCHANGE = "regression-exchange";
    private static final String ROUTING_KEY = "regression-routing";
    private static final String QUEUE = "regression-queue";
    private static final QueueDefinition DEFINITION = Consumer.class.getAnnotation(QueueDefinition.class);

    @Test
    void waitsForConfirmationOnlyAfterSuccessfulPublish() {
        Promise<Void> publish = Promise.promise();
        Promise<Void> confirmation = Promise.promise();
        var calls = new ArrayList<String>();
        var rawStackTraces = new AtomicInteger();
        RabbitMQClient client = publisherClient(publish.future(), confirmation.future(), calls);

        new QueuePublisher(client, true, DEFINITION, EXCHANGE, ROUTING_KEY).publish("message");

        assertEquals(List.of("basicPublish"), calls);
        publish.complete();
        assertEquals(List.of("basicPublish", "waitForConfirms"), calls);
        confirmation.fail(trackedFailure(rawStackTraces));
        assertEquals(0, rawStackTraces.get(), "Broker confirmation failure should go through the logger");
    }

    @Test
    void publishFailureUsesLoggerAndDoesNotRequestConfirmation() {
        var rawStackTraces = new AtomicInteger();
        var calls = new ArrayList<String>();
        RabbitMQClient client = publisherClient(Future.failedFuture(trackedFailure(rawStackTraces)),
                Future.succeededFuture(), calls);

        new QueuePublisher(client, true, DEFINITION, EXCHANGE, ROUTING_KEY).publish("message");

        assertEquals(List.of("basicPublish"), calls);
        assertEquals(0, rawStackTraces.get(), "Publisher failure should go through the logger");
    }

    @Test
    void publishWithoutConfirmsDoesNotWaitForBrokerConfirmation() {
        var calls = new ArrayList<String>();
        RabbitMQClient client = publisherClient(Future.succeededFuture(), Future.succeededFuture(), calls);

        new QueuePublisher(client, false, DEFINITION, EXCHANGE, ROUTING_KEY).publish("message");

        assertEquals(List.of("basicPublish"), calls);
    }

    @Test
    void queueCreationCompletesWhenAllBoundConsumersHaveHandlers() {
        Promise<Void> binding = Promise.promise();
        Promise<RabbitMQConsumer> secondConsumer = Promise.promise();
        var calls = new ArrayList<>();
        RabbitMQConsumer consumer = proxy(RabbitMQConsumer.class, (instance, method, arguments) -> {
            switch (method.getName()) {
                case "fetch" -> calls.add(arguments[0]);
                case "handler" -> calls.add("handler");
                default -> throw new AssertionError(method.getName());
            }
            return instance;
        });
        RabbitMQClient client = proxy(RabbitMQClient.class, (instance, method, arguments) -> switch (method.getName()) {
            case "queueDeclare" -> {
                assertEquals(QUEUE, arguments[0]);
                calls.add("declare");
                yield Future.succeededFuture();
            }
            case "queueBind" -> {
                assertEquals(List.of(QUEUE, EXCHANGE, ROUTING_KEY, Map.of()), List.of(arguments));
                calls.add("bind");
                yield binding.future();
            }
            case "basicConsumer" -> {
                assertEquals(QUEUE, arguments[0]);
                var options = (io.vertx.rabbitmq.QueueOptions) arguments[1];
                calls.add(options.getConsumerTag());
                yield options.getConsumerTag().endsWith("_1") ? Future.succeededFuture(consumer) : secondConsumer.future();
            }
            default -> throw new AssertionError(method.getName());
        });

        var creation = new RabbitPostStartup().createQueue(client, ROUTING_KEY, Consumer.class, EXCHANGE);
        assertEquals(List.of("declare", "bind"), calls);
        binding.complete();
        assertFalse(creation.isComplete());
        assertEquals(List.of("declare", "bind", ROUTING_KEY + "_consumer_1", 4L, "handler",
                ROUTING_KEY + "_consumer_2"), calls);

        secondConsumer.complete(consumer);
        assertTrue(creation.succeeded());
        assertEquals(List.of("declare", "bind", ROUTING_KEY + "_consumer_1", 4L, "handler",
                ROUTING_KEY + "_consumer_2", 4L, "handler"), calls);
    }

    @Test
    void queueCreationRejectsAnUnannotatedConsumerBeforeCallingTheBroker() {
        var startup = new RabbitPostStartup();
        var failure = assertThrows(IllegalArgumentException.class,
                () -> startup.createQueue(null, ROUTING_KEY, QueueConsumer.class, EXCHANGE));
        assertTrue(failure.getMessage().contains(QueueConsumer.class.getName()));
    }

    @Test
    void shutdownInvalidatesRegistrationsWaitingForAnExchange() {
        String packageName = "regression.lifecycle";
        var fixture = RabbitResetTest.Connection.class;
        var connection = fixture.getAnnotation(RabbitConnectionOptions.class);
        var exchange = fixture.getAnnotation(QueueExchange.class);
        Promise<Void> exchangeDeclaration = Promise.promise();
        var calls = new ArrayList<String>();
        RabbitMQClient client = proxy(RabbitMQClient.class, (instance, method, arguments) -> {
            calls.add(method.getName());
            return switch (method.getName()) {
                case "confirmSelect" -> Future.succeededFuture();
                case "exchangeDeclare" -> exchangeDeclaration.future();
                default -> throw new AssertionError(method.getName());
            };
        });
        RabbitMQPreStartup.getPackageRabbitMqConnections().put(packageName, List.of(connection));
        RabbitMQPreStartup.getPackageExchanges().put(packageName, EXCHANGE);
        RabbitMQPreStartup.getExchangeDefinitions().put(EXCHANGE, exchange);
        RabbitMQPreStartup.getQueueExchangeNames().put(QUEUE, EXCHANGE);
        RabbitMQPreStartup.getQueueRoutingKeys().put(QUEUE, ROUTING_KEY);
        RabbitMQPreStartup.getQueueConsumerDefinitions().put(QUEUE, DEFINITION);
        RabbitMQPreStartup.getQueueConsumerClass().put(QUEUE, Consumer.class);
        RabbitMQModule.getPackageClients().put(packageName, client);
        RabbitMQModule.getPackageConnectionFutures().put(packageName, Future.succeededFuture());
        var shutdown = new RabbitMQPreDestroy();
        var originalRegistrations = RabbitPostStartup.getQueueConsumerFutures();
        originalRegistrations.put(QUEUE, Future.succeededFuture());
        try {
            var startup = new RabbitPostStartup().postLoad().getFirst().subscribeAsCompletionStage();
            assertFalse(startup.isDone());
            assertTrue(calls.contains("exchangeDeclare"));

            shutdown.onDestroy();
            assertNotSame(originalRegistrations, RabbitPostStartup.getQueueConsumerFutures());
            assertTrue(originalRegistrations.isEmpty());
            exchangeDeclaration.complete();

            var failure = assertThrows(CompletionException.class, startup::join);
            assertEquals("RabbitMQ lifecycle is stopping", failure.getCause().getMessage());
            assertFalse(calls.contains("queueDeclare"));
            assertTrue(RabbitPostStartup.getQueueConsumerFutures().isEmpty());
        } finally {
            shutdown.onDestroy();
        }
    }

    @Test
    void preservesSettersForInitializedQueueOptions() {
        var options = new QueueOptionsDefault();
        assertTrue(options.autoAck());
        assertTrue(options.keepMostRecent());
        assertTrue(options.transacted());
        assertTrue(options.autobind());
        assertEquals(Integer.MAX_VALUE, options.maxInternalQueueSize());

        options.setAutoAck(false);
        options.setKeepMostRecent(false);
        options.setTransacted(false);
        options.setAutobind(false);
        options.setMaxInternalQueueSize(8);

        assertFalse(options.autoAck());
        assertFalse(options.keepMostRecent());
        assertFalse(options.transacted());
        assertFalse(options.autobind());
        assertEquals(8, options.maxInternalQueueSize());
    }

    @Test
    void selectsOnlyDefinitionsForTheRequestedPackageAndRole() {
        String firstPackage = "regression.first";
        String secondPackage = "regression.second";
        String publisherOnly = "regression-publisher";
        String unrelated = "regression-other";
        String otherExchange = "regression-other-exchange";
        var exchanges = RabbitMQPreStartup.getPackageExchanges();
        var queueExchanges = RabbitMQPreStartup.getQueueExchangeNames();
        var consumers = RabbitMQPreStartup.getQueueConsumerDefinitions();
        var publishers = RabbitMQPreStartup.getQueuePublisherDefinitions();
        exchanges.put(firstPackage, EXCHANGE);
        exchanges.put(secondPackage, otherExchange);
        queueExchanges.put(QUEUE, EXCHANGE);
        queueExchanges.put(publisherOnly, EXCHANGE);
        queueExchanges.put(unrelated, otherExchange);
        consumers.put(QUEUE, DEFINITION);
        consumers.put(unrelated, DEFINITION);
        publishers.put(QUEUE, DEFINITION);
        publishers.put(publisherOnly, DEFINITION);
        try {
            assertEquals(Map.of(QUEUE, DEFINITION), RabbitMQPreStartup.getQueueConsumerDefinitions(firstPackage));
            assertEquals(Map.of(unrelated, DEFINITION), RabbitMQPreStartup.getQueueConsumerDefinitions(secondPackage));
            assertTrue(RabbitMQPreStartup.getQueueConsumerDefinitions("regression.missing").isEmpty());
            assertEquals(Map.of(QUEUE, DEFINITION, publisherOnly, DEFINITION),
                    RabbitMQPreStartup.getQueuePublisherDefinitions(firstPackage));
            assertTrue(RabbitMQPreStartup.getQueuePublisherDefinitions(secondPackage).isEmpty());
        } finally {
            exchanges.keySet().removeAll(List.of(firstPackage, secondPackage));
            queueExchanges.keySet().removeAll(List.of(QUEUE, publisherOnly, unrelated));
            consumers.keySet().removeAll(List.of(QUEUE, unrelated));
            publishers.keySet().removeAll(List.of(QUEUE, publisherOnly));
        }
    }

    private static RabbitMQClient publisherClient(Future<Void> publish, Future<Void> confirmation, List<String> calls) {
        return proxy(RabbitMQClient.class, (instance, method, arguments) -> {
            calls.add(method.getName());
            return switch (method.getName()) {
                case "basicPublish" -> {
                    assertEquals(EXCHANGE, arguments[0]);
                    assertEquals(ROUTING_KEY, arguments[1]);
                    assertEquals("message", arguments[2].toString());
                    yield publish;
                }
                case "waitForConfirms" -> confirmation;
                default -> throw new AssertionError(method.getName());
            };
        });
    }

    private static IllegalStateException trackedFailure(AtomicInteger rawStackTraces) {
        var failure = new IllegalStateException("test failure") {
            @Override
            public void printStackTrace() {
                rawStackTraces.incrementAndGet();
            }
        };
        failure.setStackTrace(new StackTraceElement[0]);
        return failure;
    }

    private static <T> T proxy(Class<T> type, InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, handler));
    }

    @QueueDefinition(value = QUEUE, options = @QueueOptions(consumerCount = 2, fetchCount = 4))
    static class Consumer implements QueueConsumer {
        @Override
        public void consume(RabbitMQMessage message) {
            throw new AssertionError("The test does not deliver messages");
        }
    }
}
