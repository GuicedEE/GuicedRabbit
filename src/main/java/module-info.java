import com.guicedee.client.services.lifecycle.IGuiceModule;
import com.guicedee.client.services.lifecycle.IGuicePreDestroy;
import com.guicedee.client.services.lifecycle.IGuicePostStartup;
import com.guicedee.client.services.lifecycle.IGuicePreStartup;
import com.guicedee.rabbit.implementations.*;

module com.guicedee.rabbit {
    requires com.guicedee.jsonrepresentation;

    uses com.guicedee.rabbit.implementations.def.OnQueueExchangeDeclared;
    uses com.google.inject.gee.NamedAnnotationProvider;

    exports com.guicedee.rabbit;
    exports com.guicedee.rabbit.implementations.def;

    requires transitive io.vertx.rabbitmq;
    requires com.guicedee.vertx;
    requires com.guicedee.client;
    requires static lombok;
    requires com.rabbitmq.client;
    requires io.github.classgraph;
    requires org.apache.commons.lang3;

    provides IGuicePostStartup with
            RabbitPostStartup;
    provides IGuiceModule with
            RabbitMQModule;
    provides IGuicePreStartup with
            RabbitMQPreStartup;
    provides IGuicePreDestroy with
            RabbitMQPreDestroy;

    opens com.guicedee.rabbit to
            com.google.guice,
            tools.jackson.databind;
    opens com.guicedee.rabbit.implementations.def to
            com.google.guice,
            tools.jackson.databind;

    exports com.guicedee.rabbit.implementations;

    opens com.guicedee.rabbit.implementations to
            tools.jackson.databind,
            com.google.guice;
}
