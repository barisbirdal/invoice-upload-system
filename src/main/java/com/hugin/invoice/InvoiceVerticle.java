package com.hugin.invoice;

import io.vertx.core.AbstractVerticle;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.eventbus.Message;
import io.vertx.core.eventbus.ReplyException;
import io.vertx.core.json.JsonObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static com.hugin.invoice.EventBusAddresses.INVOICE_SERVICE;

/**
 * İş mantığı Verticle'ı.
 * HttpServerVerticle'dan EventBus (invoice.service) üzerinden gelen istekleri karşılar
 * ve ilgili iş kuralını çalıştırmak üzere InvoiceService'e yönlendirir.
 *
 * Katman sırası:
 * HttpServerVerticle --(EventBus)--> InvoiceVerticle -> InvoiceService -> InvoiceManager -> PostgresManager --(EventBus)--> PostgresVerticle
 */
public class InvoiceVerticle extends AbstractVerticle {

    private static final Logger logger = LoggerFactory.getLogger(InvoiceVerticle.class);
    private InvoiceService invoiceService;

    @Override
    public void start(Promise<Void> startPromise) {
        // Alt katman bağlantılarını kur: PostgresManager -> InvoiceManager -> InvoiceService
        InvoiceRepository postgresManager = new PostgresManager(vertx);
        InvoiceManager invoiceManager = new InvoiceManager(postgresManager);
        this.invoiceService = new InvoiceService(vertx, invoiceManager);

        // EventBus'taki "invoice.service" kanalını dinle ve gelen aksiyona göre InvoiceService'i çağır
        vertx.eventBus().<JsonObject>consumer(INVOICE_SERVICE, this::handleRequest);

        logger.info("InvoiceVerticle: EventBus ({}) kanalını dinlemeye hazır!", INVOICE_SERVICE);
        startPromise.complete();
    }

    /** EventBus üzerinden gelen aksiyon isteğini ilgili InvoiceService metoduna dağıtır. */
    private void handleRequest(Message<JsonObject> msg) {
        JsonObject req = msg.body();
        String action = req.getString("action", "");
        JsonObject body = req.getJsonObject("body", new JsonObject());

        Future<?> resultFuture = switch (action) {
            // --- MÜŞTERİ AKSİYONLARI ---
            case "getCustomers" -> invoiceService.getCustomers();
            case "createCustomer" -> invoiceService.createCustomer(body);
            case "updateCustomer" -> invoiceService.updateCustomer(req.getInteger("id"), body);
            case "deleteCustomer" -> invoiceService.deleteCustomer(req.getInteger("id"));

            // --- ÜRÜN AKSİYONLARI ---
            case "getItems" -> invoiceService.getItems();
            case "createItem" -> invoiceService.createItem(body);
            case "updateItem" -> invoiceService.updateItem(req.getInteger("id"), body);
            case "deleteItem" -> invoiceService.deleteItem(req.getInteger("id"));

            // --- FATURA AKSİYONLARI ---
            case "calculateInvoice" -> invoiceService.calculateInvoice(body);
            case "getInvoices" -> invoiceService.getInvoices();
            case "getInvoiceBySerialAndNo" -> invoiceService.getInvoiceBySerialAndNo(req.getString("serial"), req.getString("no"));
            case "getInvoiceById" -> invoiceService.getInvoiceById(req.getInteger("id"));
            case "createInvoice" -> invoiceService.createInvoice(body);
            case "updateInvoice" -> invoiceService.updateInvoice(req.getInteger("id"), body);
            case "deleteInvoice" -> invoiceService.deleteInvoice(req.getInteger("id"));

            // --- EXPORT AKSİYONLARI ---
            case "exportJson" -> invoiceService.exportJson(req.getInteger("id"));
            case "exportXml" -> invoiceService.exportXml(req.getInteger("id"));

            default -> Future.failedFuture("Desteklenmeyen aksiyon: " + action);
        };

        resultFuture
                .onSuccess(msg::reply)
                .onFailure(err -> {
                    // Alt katmandan (PostgresVerticle) gelen HTTP/EventBus hata kodunu (404/500) koru;
                    // Service validasyon hataları için 400 (Bad Request) dön
                    int code = (err instanceof ReplyException re && re.failureCode() > 0) ? re.failureCode() : 400;
                    msg.fail(code, err.getMessage());
                });
    }
}
