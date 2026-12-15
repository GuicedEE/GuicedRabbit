package com.guicedee.rabbit.implementations;

import com.guicedee.client.services.lifecycle.IGuicePreDestroy;
import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.rabbitmq.RabbitMQClient;

import java.util.ArrayList;
import java.util.concurrent.TimeUnit;

/** Stops owned connections and their subscriptions while Vert.x is still running. */
public final class RabbitMQPreDestroy implements IGuicePreDestroy<RabbitMQPreDestroy> {
    @Override
    public void onDestroy() {
        if (Context.isOnEventLoopThread()) {
            throw new IllegalStateException("RabbitMQ shutdown must run off the Vert.x event loop");
        }
        var closing = new ArrayList<Future<?>>();
        RabbitPostStartup.clearQueues();
        try {
            RabbitMQModule.ownedClients.forEach(client -> closing.add(stopClient(client)));
            Future.join(closing).toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while stopping RabbitMQ clients", interrupted);
        } catch (Exception failure) {
            throw new IllegalStateException("Could not stop all RabbitMQ clients", failure);
        } finally {
            RabbitMQModule.ownedClients.clear();
            RabbitMQModule.getPackageClients().clear();
            RabbitMQModule.getPackageConnectionFutures().clear();
            RabbitMQModule.getExchangeClients().clear();
            RabbitMQPreStartup.clearDiscovery();
        }
    }

    private static Future<Void> stopClient(RabbitMQClient client) {
        try {
            return client.stop();
        } catch (RuntimeException failure) {
            return Future.failedFuture(failure);
        }
    }

    @Override
    public Integer shutdownSortOrder() {
        return Integer.MAX_VALUE - 1000;
    }
}
