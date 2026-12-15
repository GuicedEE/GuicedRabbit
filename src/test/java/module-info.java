module com.guicedee.rabbit.test {
    requires com.guicedee.rabbit;
    requires com.guicedee.guicedinjection;
    requires com.rabbitmq.client;
    requires org.junit.jupiter.api;
    requires org.testcontainers;

    opens com.guicedee.rabbit.test to com.google.guice, org.junit.platform.commons;
    opens com.guicedee.rabbit.regression to org.junit.platform.commons;

    provides com.guicedee.client.services.IGuiceDiscovery with
            com.guicedee.rabbit.test.RabbitResetTest.Index;
}
