module com.guicedee.rabbit.test {
    requires com.guicedee.rabbit;
    requires com.guicedee.guicedinjection;
    requires com.guicedee.vertx;
    requires com.rabbitmq.client;
    requires io.github.classgraph;
    requires org.junit.jupiter.api;
    requires org.testcontainers;

    opens com.guicedee.rabbit.test to com.google.guice, org.junit.platform.commons;
    opens com.guicedee.rabbit.regression to com.google.guice, org.junit.platform.commons;

    provides com.guicedee.client.services.IGuiceDiscovery with
            com.guicedee.rabbit.test.RabbitResetTest.Index;
}
