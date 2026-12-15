package com.guicedee.rabbit.regression;

import com.google.inject.Guice;
import com.google.inject.Key;
import com.google.inject.name.Names;
import com.guicedee.rabbit.QueueConsumer;
import com.guicedee.rabbit.QueueDefinition;
import com.guicedee.rabbit.RabbitConnectionOptions;
import com.guicedee.rabbit.implementations.RabbitMQModule;
import com.guicedee.rabbit.implementations.RabbitMQPreStartup;
import com.rabbitmq.client.Address;
import io.vertx.rabbitmq.RabbitMQMessage;
import io.vertx.rabbitmq.RabbitMQOptions;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class RabbitModuleTest {
    @Test
    void mapsExplicitSettingsToVertxOptions() {
        var configuration = ExplicitConnection.class.getAnnotation(RabbitConnectionOptions.class);
        var options = RabbitMQModule.toOptions(configuration);

        assertEquals("coverage-module", options.getConnectionName());
        assertEquals("amqp://uri.example:5674", options.getUri());
        assertEquals("primary.example", options.getHost());
        assertEquals(5673, options.getPort());
        assertEquals("test-user", options.getUser());
        assertEquals("test-password", options.getPassword());
        assertEquals("/coverage", options.getVirtualHost());
        assertEquals(List.of(new Address("first.example", 5675), new Address("second.example", 5676)),
                options.getAddresses());
        assertEquals(3100, options.getConnectionTimeout());
        assertEquals(4100, options.getHandshakeTimeout());
        assertEquals(12, options.getRequestedChannelMax());
        assertEquals(4500L, options.getNetworkRecoveryInterval());
        assertEquals(2, options.getReconnectAttempts());
        assertTrue(options.isNioEnabled());
        assertFalse(options.isAutomaticRecoveryEnabled());
    }

    @Test
    void preservesVertxDefaultsForBlankAndZeroOptions() {
        var configuration = EmptyConnection.class.getAnnotation(RabbitConnectionOptions.class);
        var options = RabbitMQModule.toOptions(configuration);
        var defaults = new RabbitMQOptions();

        assertEquals(defaults.toJson(), options.toJson());
        assertEquals(defaults.getAddresses(), options.getAddresses());
    }

    @Test
    void aliasesTheNamedConsumerBindingsToTheSameSingletonWithoutAConnection() {
        var definition = Handler.class.getAnnotation(QueueDefinition.class);
        var queue = definition.value();
        var definitions = RabbitMQPreStartup.getQueueConsumerDefinitions();
        var types = RabbitMQPreStartup.getQueueConsumerClass();
        definitions.put(queue, definition);
        types.put(queue, Handler.class);
        try {
            var injector = Guice.createInjector(new RabbitMQModule());
            var handler = injector.getInstance(Handler.class);
            assertSame(handler, injector.getInstance(Key.get(Handler.class, Names.named(queue))));
            assertSame(handler, injector.getInstance(Key.get(QueueConsumer.class, Names.named(queue))));
            assertTrue(RabbitMQModule.getPackageClients().isEmpty());
        } finally {
            definitions.remove(queue);
            types.remove(queue);
        }
    }

    @RabbitConnectionOptions(value = "coverage-module", uri = "amqp://uri.example:5674",
            host = "primary.example", port = 5673, user = "test-user", password = "test-password",
            virtualHost = "/coverage", addresses = {"first.example:5675", "second.example:5676"},
            connectionTimeout = 3100, handshakeTimeout = 4100, requestedChannelMax = 12,
            networkRecoveryInterval = 4500, reconnectAttempts = 2, useNio = true, automaticRecoveryEnabled = false)
    private static class ExplicitConnection {}

    @RabbitConnectionOptions(value = "", user = "", password = "",
            automaticRecoveryEnabled = RabbitMQOptions.DEFAULT_AUTOMATIC_RECOVERY_ENABLED)
    private static class EmptyConnection {}

    @QueueDefinition("coverage-module-handler")
    public static class Handler implements QueueConsumer {
        @Override
        public void consume(RabbitMQMessage message) {}
    }
}
