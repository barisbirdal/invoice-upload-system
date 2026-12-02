package com.hugin.invoice;

import io.vertx.core.Future;
import io.vertx.core.json.JsonObject;

/**
 * Domain veri yöneticisi (InvoiceService ile PostgresManager arasındaki ara katman).
 * Müşteri, ürün ve fatura işlemleri için anlamlı domain metotları sunar.
 * EventBus adreslerini veya PostgreSQL detayını bilmez; yalnızca InvoiceRepository
 * (PostgresManager) arayüzü üzerinden 4 tekil CRUD komutunu çağırır.
 *
 * Katman sırası: InvoiceService -> InvoiceManager -> PostgresManager -> PostgresVerticle
 */
public class InvoiceManager {

    private static final String ENTITY_CUSTOMER = "customer";
    private static final String ENTITY_ITEM = "item";
    private static final String ENTITY_INVOICE = "invoice";

    private final InvoiceRepository repository;

    // Constructor Injection: Veritabanı adaptörü (PostgresManager) arayüz üzerinden enjekte edilir
    public InvoiceManager(InvoiceRepository repository) {
        this.repository = repository;
    }

    // ==================== MÜŞTERİ YÖNETİMİ ====================

    public Future<Object> getCustomers() {
        return repository.get(new JsonObject().put("entity", ENTITY_CUSTOMER));
    }

    public Future<JsonObject> createCustomer(JsonObject data) {
        return repository.insert(data.copy().put("entity", ENTITY_CUSTOMER));
    }

    public Future<JsonObject> updateCustomer(int id, JsonObject data) {
        return repository.update(data.copy().put("entity", ENTITY_CUSTOMER).put("id", id));
    }

    public Future<JsonObject> deleteCustomer(int id) {
        return repository.delete(new JsonObject().put("entity", ENTITY_CUSTOMER).put("id", id));
    }

    // ==================== ÜRÜN YÖNETİMİ ====================

    public Future<Object> getItems() {
        return repository.get(new JsonObject().put("entity", ENTITY_ITEM));
    }

    public Future<JsonObject> createItem(JsonObject data) {
        return repository.insert(data.copy().put("entity", ENTITY_ITEM));
    }

    public Future<JsonObject> updateItem(int id, JsonObject data) {
        return repository.update(data.copy().put("entity", ENTITY_ITEM).put("id", id));
    }

    public Future<JsonObject> deleteItem(int id) {
        return repository.delete(new JsonObject().put("entity", ENTITY_ITEM).put("id", id));
    }

    // ==================== FATURA YÖNETİMİ ====================

    public Future<Object> getInvoices() {
        return repository.get(new JsonObject().put("entity", ENTITY_INVOICE));
    }

    public Future<Object> getInvoiceById(int id) {
        return repository.get(new JsonObject().put("entity", ENTITY_INVOICE).put("id", id));
    }

    public Future<Object> getInvoiceBySerialAndNo(String serial, String no) {
        return repository.get(new JsonObject()
                .put("entity", ENTITY_INVOICE)
                .put("serial", serial)
                .put("no", no));
    }

    public Future<JsonObject> createInvoice(JsonObject data) {
        return repository.insert(data.copy().put("entity", ENTITY_INVOICE));
    }

    public Future<JsonObject> updateInvoice(int id, JsonObject data) {
        return repository.update(data.copy().put("entity", ENTITY_INVOICE).put("id", id));
    }

    public Future<JsonObject> deleteInvoice(int id) {
        return repository.delete(new JsonObject().put("entity", ENTITY_INVOICE).put("id", id));
    }
}
