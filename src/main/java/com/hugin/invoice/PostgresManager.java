package com.hugin.invoice;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.Message;
import io.vertx.core.json.JsonObject;

import static com.hugin.invoice.EventBusAddresses.POSTGRES_SERVICE;

/**
 * PostgreSQL veritabanı erişim köprüsü (EventBus Client).
 * InvoiceRepository arayüzünü implemente eder; InvoiceManager'dan gelen
 * CRUD komutlarını tek bir EventBus kanalı (postgres.service) üzerinden
 * 'operation' bilgisiyle PostgresVerticle'a iletir.
 *
 * Katman sırası: InvoiceManager -> PostgresManager -> EventBus (postgres.service) -> PostgresVerticle
 */
public class PostgresManager implements InvoiceRepository {

    private final Vertx vertx;

    // Constructor Injection: EventBus erişimi için Vertx örneği dışarıdan verilir
    public PostgresManager(Vertx vertx) {
        this.vertx = vertx;
    }

    @Override
    public Future<Object> get(JsonObject query) {
        return vertx.eventBus()
                .request(POSTGRES_SERVICE, query.copy().put("operation", "get"))
                .map(Message::body);
    }

    @Override
    public Future<JsonObject> insert(JsonObject data) {
        return vertx.eventBus()
                .<JsonObject>request(POSTGRES_SERVICE, data.copy().put("operation", "insert"))
                .map(Message::body);
    }

    @Override
    public Future<JsonObject> update(JsonObject data) {
        return vertx.eventBus()
                .<JsonObject>request(POSTGRES_SERVICE, data.copy().put("operation", "update"))
                .map(Message::body);
    }

    @Override
    public Future<JsonObject> delete(JsonObject query) {
        return vertx.eventBus()
                .<JsonObject>request(POSTGRES_SERVICE, query.copy().put("operation", "delete"))
                .map(Message::body);
    }
}
