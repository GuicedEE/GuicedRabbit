package com.guicedee.rabbit.implementations;

import com.google.common.base.Strings;
import com.google.inject.AbstractModule;
import com.google.inject.Key;
import com.google.inject.Singleton;
import com.google.inject.name.Names;
import com.guicedee.client.Environment;
import com.guicedee.client.services.lifecycle.IGuiceModule;
import com.guicedee.rabbit.QueueConsumer;
import com.guicedee.rabbit.QueueDefinition;
import com.guicedee.rabbit.QueuePublisher;
import com.guicedee.rabbit.RabbitConnectionOptions;
import com.guicedee.vertx.spi.VertXPreStartup;
import io.vertx.core.Future;
import io.vertx.rabbitmq.RabbitMQClient;
import io.vertx.rabbitmq.RabbitMQOptions;
import lombok.Getter;
import lombok.extern.log4j.Log4j2;

import java.util.*;

/**
 * Guice module that binds RabbitMQ clients, publishers, and consumers based on
 * discovered annotations at startup.
 */
@Log4j2
public class RabbitMQModule extends AbstractModule implements IGuiceModule<RabbitMQModule> {
    @Getter
    private static final Map<String, RabbitMQClient> packageClients = new HashMap<>();

    @Getter
    private static final Map<String, Future<?>> packageConnectionFutures = new HashMap<>();

    @Getter
    private static final Map<String, RabbitMQClient> exchangeClients = new HashMap<>();

    static final Set<RabbitMQClient> ownedClients = Collections.newSetFromMap(new IdentityHashMap<>());

    /**
     * Binds RabbitMQ clients, consumers, and publishers discovered at pre-startup.
     */
    @Override
    protected void configure() {
        var connectionsByPackage = RabbitMQPreStartup.getPackageRabbitMqConnections();
        connectionsByPackage.forEach(this::bindConnections);
        RabbitMQPreStartup.getQueueConsumerDefinitions().forEach((queueName, definition) ->
                bindConsumer(RabbitMQPreStartup.getQueueConsumerClass().get(queueName), definition.value()));

        Set<String> completedPublishers = new HashSet<>();
        connectionsByPackage.forEach((packageName, connections) -> {
            if (!connections.isEmpty()) {
                bindPublishers(RabbitMQPreStartup.getQueuePublisherDefinitions(packageName), packageClients.get(packageName),
                        connections.getFirst().confirmPublishes(), completedPublishers);
            }
        });
        var packages = connectionsByPackage.entrySet().iterator();
        if (packages.hasNext()) {
            var fallback = packages.next();
            bindPublishers(RabbitMQPreStartup.getQueuePublisherDefinitions(), packageClients.get(fallback.getKey()),
                    fallback.getValue().getFirst().confirmPublishes(), completedPublishers);
        }
    }

    private void bindConnections(String packageName, List<RabbitConnectionOptions> connections) {
        for (var connection : connections) {
            var options = toOptions(connection);
            var port = Environment.getProperty("RABBIT_MQ_PORT", "5672");
            if (!"5672".equals(port)) {
                options.setPort(Integer.parseInt(port));
            }
            var client = RabbitMQClient.create(VertXPreStartup.getVertx(), options);
            ownedClients.add(client);
            packageClients.put(packageName, client);
            packageConnectionFutures.put(packageName, client.start());
            bind(Key.get(RabbitMQClient.class, Names.named(connection.value()))).toInstance(client);

            RabbitMQPreStartup.getPackageExchanges().forEach((exchangePackage, exchangeName) -> {
                if (exchangePackage.startsWith(packageName)) {
                    exchangeClients.putIfAbsent(exchangeName, client);
                }
            });
        }
    }

    private <T extends QueueConsumer> void bindConsumer(Class<T> consumer, String name) {
        bind(consumer).in(Singleton.class);
        bind(Key.get(consumer, Names.named(name))).to(consumer);
        bind(Key.get(QueueConsumer.class, Names.named(name))).to(consumer);
    }

    private void bindPublishers(Map<String, QueueDefinition> definitions, RabbitMQClient client,
                                boolean confirmPublishes, Set<String> completedPublishers) {
        definitions.forEach((queueName, definition) -> {
            if (completedPublishers.add(definition.value())) {
                bind(Key.get(QueuePublisher.class, Names.named(definition.value())))
                        .toProvider(() -> createPublisher(queueName, definition, client, confirmPublishes))
                        .in(Singleton.class);
            }
        });
    }

    private QueuePublisher createPublisher(String queueName, QueueDefinition definition, RabbitMQClient client,
                                           boolean confirmPublishes) {
        String exchangeName = RabbitMQPreStartup.getQueueExchangeNames().get(queueName);
        if (Strings.isNullOrEmpty(exchangeName)) {
            log.error("Queue {} has no exchange defined. Cannot publish to it.", queueName);
            return null;
        }
        String routingKey = exchangeName + "_" + definition.value();
        return new QueuePublisher(client, confirmPublishes, definition, exchangeName, routingKey);
    }

    /**
     * Converts {@link RabbitConnectionOptions} to Vert.x {@link RabbitMQOptions}.
     *
     * @param options The annotation-backed connection options.
     * @return A configured {@link RabbitMQOptions} instance.
     */
    public static RabbitMQOptions toOptions(RabbitConnectionOptions options) {
        RabbitMQOptions opt = new RabbitMQOptions();
        if (options.reconnectAttempts() != 0) {
            opt.setReconnectAttempts(options.reconnectAttempts());
        }
        if (!Strings.isNullOrEmpty(options.host())) {
            opt.setHost(options.host());
        }
        if (options.port() != 0) {
            opt.setPort(options.port());
        }
        if (!Strings.isNullOrEmpty(options.user())) {
            opt.setUser(options.user());
        }
        if (!Strings.isNullOrEmpty(options.password())) {
            opt.setPassword(options.password());
        }
        if (!Strings.isNullOrEmpty(options.value())) {
            opt.setConnectionName(options.value());
        }

        opt.setAutomaticRecoveryEnabled(options.automaticRecoveryEnabled());
        if (!Strings.isNullOrEmpty(options.uri())) {
            opt.setUri(options.uri());
        }
        if (!Strings.isNullOrEmpty(options.virtualHost())) {
            opt.setVirtualHost(options.virtualHost());
        }
        if (options.connectionTimeout() != 0) {
            opt.setConnectionTimeout(options.connectionTimeout());
        }
        if (options.handshakeTimeout() != 0) {
            opt.setHandshakeTimeout(options.handshakeTimeout());
        }

        if (options.useNio()) {
            opt.setUseNio(options.useNio());
        }
        if (options.requestedChannelMax() != 0) {
            opt.setRequestedChannelMax(options.requestedChannelMax());
        }
        if (options.networkRecoveryInterval() != 0L) {
            opt.setNetworkRecoveryInterval(options.networkRecoveryInterval());
        }

        if (options.addresses().length > 0) {
            opt.setAddresses(Arrays.stream(options.addresses())
                    .map(com.rabbitmq.client.Address::parseAddress)
                    .collect(java.util.stream.Collectors.toList()));
        }
        return opt;
    }
}
