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
import com.rabbitmq.client.AMQP;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.json.JsonObject;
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
import static org.junit.jupiter.api.Assertions.assertSame;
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
    void queueDeclarationRetriesOnceThenBindsWithTheRequestedBrokerArguments() {
        var calls = new ArrayList<String>();
        var declaration = proxy(AMQP.Queue.DeclareOk.class, (instance, method, arguments) -> {
            throw new AssertionError("Unexpected declaration call: " + method.getName());
        });
        RabbitMQClient client = proxy(RabbitMQClient.class, (instance, method, arguments) -> {
            calls.add(method.getName());
            return switch (method.getName()) {
                case "queueDeclare" -> {
                    assertEquals(List.of("configured-queue", true, true, true, new JsonObject()
                                    .put("x-message-ttl", 5000).put("x-single-active-consumer", true)
                                    .put("x-max-priority", 7)),
                            List.of(arguments));
                    yield calls.size() == 1 ? Future.failedFuture("queue argument mismatch")
                            : Future.succeededFuture(declaration);
                }
                case "queueDelete" -> {
                    assertEquals(List.of("configured-queue"), List.of(arguments));
                    yield Future.succeededFuture();
                }
                case "queueBind" -> {
                    assertEquals(List.of("configured-queue", EXCHANGE, ROUTING_KEY, Map.of()), List.of(arguments));
                    yield Future.succeededFuture();
                }
                default -> throw new AssertionError(method.getName());
            };
        });

        var creation = new RabbitPostStartup().createQueue(client, ROUTING_KEY, ConfiguredConsumer.class, EXCHANGE);

        assertTrue(creation.succeeded());
        assertSame(declaration, creation.result());
        assertEquals(List.of("queueDeclare", "queueDelete", "queueDeclare", "queueBind"), calls);
    }

    @Test
    void aSecondDeclarationFailureStopsQueueStartup() {
        var calls = new ArrayList<String>();
        var secondFailure = new IllegalStateException("queue declaration still failing");
        RabbitMQClient client = proxy(RabbitMQClient.class, (instance, method, arguments) -> {
            calls.add(method.getName());
            return switch (method.getName()) {
                case "queueDeclare" -> calls.size() == 1 ? Future.failedFuture("first declaration failed")
                        : Future.failedFuture(secondFailure);
                case "queueDelete" -> Future.succeededFuture();
                default -> throw new AssertionError(method.getName());
            };
        });

        var creation = new RabbitPostStartup().createQueue(client, ROUTING_KEY, Consumer.class, EXCHANGE);

        assertTrue(creation.failed());
        assertSame(secondFailure, creation.cause());
        assertEquals(List.of("queueDeclare", "queueDelete", "queueDeclare"), calls);
    }

    @Test
    void aFailedBindPreventsConsumersFromStarting() {
        var calls = new ArrayList<String>();
        var bindFailure = new IllegalStateException("queue binding failed");
        RabbitMQClient client = proxy(RabbitMQClient.class, (instance, method, arguments) -> {
            calls.add(method.getName());
            return switch (method.getName()) {
                case "queueDeclare" -> Future.succeededFuture();
                case "queueBind" -> Future.failedFuture(bindFailure);
                default -> throw new AssertionError(method.getName());
            };
        });

        var creation = new RabbitPostStartup().createQueue(client, ROUTING_KEY, Consumer.class, EXCHANGE);

        assertTrue(creation.failed());
        assertSame(bindFailure, creation.cause());
        assertEquals(List.of("queueDeclare", "queueBind"), calls);
    }

    @Test
    void confirmsPublishingAndDeclaresDeadLetterExchangeBeforeStartingQueues() {
        var calls = new ArrayList<String>();
        Promise<Void> ready = Promise.promise();
        RabbitMQClient client = proxy(RabbitMQClient.class, (instance, method, arguments) -> {
            calls.add(method.getName());
            return switch (method.getName()) {
                case "confirmSelect", "queueDeclare" -> Future.succeededFuture();
                case "exchangeDeclare" -> {
                    if (arguments.length == 5) {
                        assertEquals(List.of(EXCHANGE, "direct", true, true,
                                        new JsonObject().put("x-dead-letter-exchange", EXCHANGE + ".DLX")),
                                List.of(arguments));
                    } else {
                        assertEquals(List.of(EXCHANGE + ".DLX", "direct", true, false), List.of(arguments));
                    }
                    yield Future.succeededFuture();
                }
                case "queueBind" -> {
                    assertEquals(List.of("configured-queue", "explicit-exchange", ROUTING_KEY, Map.of()),
                            List.of(arguments));
                    yield Future.succeededFuture();
                }
                default -> throw new AssertionError(method.getName());
            };
        });
        registerExchangeFixture(client, ready.future());
        try {
            var startup = new RabbitPostStartup().postLoad().getFirst().subscribeAsCompletionStage();
            assertFalse(startup.isDone());
            assertTrue(calls.isEmpty());

            ready.complete();

            assertTrue(startup.getNow(false));
            assertEquals(List.of("confirmSelect", "exchangeDeclare", "exchangeDeclare", "queueDeclare", "queueBind"),
                    calls);
            assertSame(client, RabbitMQModule.getExchangeClients().get(EXCHANGE));
            assertTrue(RabbitPostStartup.getQueueConsumerFutures().get("configured-queue").succeeded());
        } finally {
            new RabbitMQPreDestroy().onDestroy();
        }
    }

    @Test
    void propagatesFailureFromExchangeRedeclarationWithoutStartingQueues() {
        var calls = new ArrayList<String>();
        var retryFailure = new IllegalStateException("exchange redeclaration failed");
        RabbitMQClient client = proxy(RabbitMQClient.class, (instance, method, arguments) -> {
            calls.add(method.getName());
            return switch (method.getName()) {
                case "confirmSelect", "exchangeDelete" -> Future.succeededFuture();
                case "exchangeDeclare" -> {
                    assertEquals(EXCHANGE, arguments[0]);
                    yield arguments.length == 5 ? Future.failedFuture("exchange declaration failed")
                            : Future.failedFuture(retryFailure);
                }
                default -> throw new AssertionError(method.getName());
            };
        });
        registerExchangeFixture(client, Future.succeededFuture());
        try {
            var startup = new RabbitPostStartup().postLoad().getFirst().subscribeAsCompletionStage();
            assertTrue(startup.isCompletedExceptionally());
            assertSame(retryFailure, assertThrows(CompletionException.class, startup::join).getCause());
            assertEquals(List.of("confirmSelect", "exchangeDeclare", "exchangeDelete", "exchangeDeclare"), calls);
            assertTrue(RabbitPostStartup.getQueueConsumerFutures().isEmpty());
        } finally {
            new RabbitMQPreDestroy().onDestroy();
        }
    }

    private static void registerExchangeFixture(RabbitMQClient client, Future<Void> ready) {
        String root = "regression.coverage";
        var definition = ConfiguredConsumer.class.getAnnotation(QueueDefinition.class);
        var queue = definition.value();
        RabbitMQPreStartup.getPackageRabbitMqConnections().put(root,
                List.of(DeadLetterExchange.class.getAnnotation(RabbitConnectionOptions.class)));
        RabbitMQPreStartup.getPackageExchanges().put(root + ".child", EXCHANGE);
        RabbitMQPreStartup.getPackageExchanges().put(root + "unrelated", "unrelated-exchange");
        RabbitMQPreStartup.getExchangeDefinitions().put(EXCHANGE, DeadLetterExchange.class.getAnnotation(QueueExchange.class));
        RabbitMQPreStartup.getQueueExchangeNames().put(queue, EXCHANGE);
        RabbitMQPreStartup.getQueueRoutingKeys().put(queue, ROUTING_KEY);
        RabbitMQPreStartup.getQueueConsumerDefinitions().put(queue, definition);
        RabbitMQPreStartup.getQueueConsumerClass().put(queue, ConfiguredConsumer.class);
        RabbitMQModule.getPackageClients().put(root, client);
        RabbitMQModule.getPackageConnectionFutures().put(root, ready);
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

    @QueueDefinition(value = "configured-queue", exchange = "explicit-exchange",
            options = @QueueOptions(durable = true, consumerExclusive = true, delete = true,
                    singleConsumer = true, ttl = 5000, priority = 7, consumerCount = 0))
    static class ConfiguredConsumer implements QueueConsumer {
        @Override
        public void consume(RabbitMQMessage message) {
            throw new AssertionError("No consumers should be started");
        }
    }

    @RabbitConnectionOptions(confirmPublishes = true)
    @QueueExchange(value = EXCHANGE, exchangeType = QueueExchange.ExchangeType.Direct,
            createDeadLetter = true, durable = true, autoDelete = true)
    private static class DeadLetterExchange {}
}
