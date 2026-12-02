package com.hugin.invoice;

import io.vertx.core.AbstractVerticle;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.eventbus.ReplyException;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.RoutingContext;
import io.vertx.ext.web.handler.BodyHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;

import static com.hugin.invoice.EventBusAddresses.USER_LOG;

/**
 * REST API sunucu katmanı.
 * Dış dünyadan (Postman / Frontend) gelen HTTP isteklerini karşılar,
 * iş mantığı için InvoiceService'i çağırır ve her isteğin sonucunu
 * EventBus üzerinden UserLogVerticle'a (Elasticsearch/Kibana) loglar.
 */
public class HttpServerVerticle extends AbstractVerticle {

    private static final Logger logger = LoggerFactory.getLogger(HttpServerVerticle.class);
    private InvoiceService invoiceService;

    @Override
    public void start(Promise<Void> startPromise) {
        // Katman bağlantıları: HttpServerVerticle -> InvoiceService -> InvoiceManager -> PostgresManager -> EventBus -> PostgresVerticle
        InvoiceRepository postgresManager = new PostgresManager(vertx);
        InvoiceManager invoiceManager = new InvoiceManager(postgresManager);
        this.invoiceService = new InvoiceService(vertx, invoiceManager);

        Router router = Router.router(vertx);

        // Gelen HTTP isteklerinin JSON body içeriğini okuyabilmek için BodyHandler eklenir
        router.route().handler(BodyHandler.create());

        // Global Middleware: Her isteğin başlangıç zamanını context'e kaydeder (durationMs ölçümü için)
        router.route().handler(ctx -> {
            ctx.put("startTime", System.currentTimeMillis());
            ctx.next();
        });

        // Global Failure Handler: Route içinde beklenmeyen hata (örn: geçersiz sayısal :id) oluşursa
        // düz metin yerine standart JSON hata döner ve ERROR seviyesinde user log basar
        router.route().failureHandler(ctx -> {
            Throwable failure = ctx.failure();
            String msg = failure != null ? failure.getMessage() : "Bilinmeyen sunucu hatası";
            sendUserLog(ctx, 400, "ERROR", msg);
            ctx.response()
                    .setStatusCode(400)
                    .putHeader("Content-Type", "application/json; charset=utf-8")
                    .end(new JsonObject().put("error", msg).encode());
        });

        // 404 Error Handler: Tanımlı olmayan bir URL/Path'e istek gelirse JSON 404 döner ve WARN logu basar
        router.errorHandler(404, ctx -> {
            String msg = "Endpoint bulunamadı: " + ctx.request().path();
            sendUserLog(ctx, 404, "WARN", msg);
            ctx.response()
                    .setStatusCode(404)
                    .putHeader("Content-Type", "application/json; charset=utf-8")
                    .end(new JsonObject().put("error", msg).encode());
        });

        // --- MÜŞTERİ ENDPOINT'LERİ (CRUD) ---
        router.get("/api/customers").handler(ctx -> respond(ctx, invoiceService.getCustomers()));
        router.post("/api/customers").handler(ctx -> respond(ctx, invoiceService.createCustomer(safeBody(ctx))));
        router.put("/api/customers/:id").handler(ctx -> respond(ctx, invoiceService.updateCustomer(pathId(ctx), safeBody(ctx))));
        router.delete("/api/customers/:id").handler(ctx -> respond(ctx, invoiceService.deleteCustomer(pathId(ctx))));

        // --- ÜRÜN ENDPOINT'LERİ (CRUD) ---
        router.get("/api/items").handler(ctx -> respond(ctx, invoiceService.getItems()));
        router.post("/api/items").handler(ctx -> respond(ctx, invoiceService.createItem(safeBody(ctx))));
        router.put("/api/items/:id").handler(ctx -> respond(ctx, invoiceService.updateItem(pathId(ctx), safeBody(ctx))));
        router.delete("/api/items/:id").handler(ctx -> respond(ctx, invoiceService.deleteItem(pathId(ctx))));

        // --- FATURA ENDPOINT'LERİ (Hesaplama, CRUD, Arama) ---
        router.post("/api/invoices/calculate").handler(ctx -> respond(ctx, invoiceService.calculateInvoice(safeBody(ctx))));
        router.get("/api/invoices").handler(ctx -> respond(ctx, invoiceService.getInvoices()));
        router.get("/api/invoices/search").handler(ctx ->
                respond(ctx, invoiceService.getInvoiceBySerialAndNo(ctx.request().getParam("serial"), ctx.request().getParam("no"))));
        router.get("/api/invoices/:id").handler(ctx -> respond(ctx, invoiceService.getInvoiceById(pathId(ctx))));
        router.post("/api/invoices").handler(ctx -> respond(ctx, invoiceService.createInvoice(safeBody(ctx))));
        router.put("/api/invoices/:id").handler(ctx -> respond(ctx, invoiceService.updateInvoice(pathId(ctx), safeBody(ctx))));
        router.delete("/api/invoices/:id").handler(ctx -> respond(ctx, invoiceService.deleteInvoice(pathId(ctx))));

        // --- XML VE JSON SERVİSİ ÇIKTI ENDPOINT'LERİ ---
        router.post("/api/invoices/:id/export/json").handler(ctx -> respond(ctx, invoiceService.exportJson(pathId(ctx))));
        router.post("/api/invoices/:id/export/xml").handler(ctx -> respond(ctx, invoiceService.exportXml(pathId(ctx))));

        // Port numarasını config.json'dan oku (varsayılan: 8080)
        int port = config().getJsonObject("http", new JsonObject()).getInteger("port", 8080);

        vertx.createHttpServer()
                .requestHandler(router)
                .listen(port)
                .onSuccess(server -> {
                    logger.info("HttpServerVerticle: http://localhost:{} adresinde istekleri dinliyor!", port);
                    startPromise.complete();
                })
                .onFailure(startPromise::fail);
    }

    /** URL yolundaki ':id' parametresini tamsayıya çevirir (sayı değilse failureHandler 400 döner). */
    private int pathId(RoutingContext ctx) {
        return Integer.parseInt(ctx.pathParam("id"));
    }

    /**
     * Gelen HTTP body'sini güvenli şekilde JsonObject'e çevirir.
     * Boş gövde veya kopyala-yapıştır kaynaklı görünmez boşluk (\u00A0) karakterlerinde çökmez.
     */
    private JsonObject safeBody(RoutingContext ctx) {
        try {
            Buffer buf = ctx.body().buffer();
            if (buf == null || buf.length() == 0) return new JsonObject();
            String raw = buf.toString("UTF-8").replace('\u00A0', ' ').trim();
            return raw.isEmpty() ? new JsonObject() : new JsonObject(raw);
        } catch (Exception e) {
            return new JsonObject();
        }
    }

    /**
     * Service katmanından dönen Future'ı HTTP cevabına dönüştürür.
     * Başarıda 200 OK + INFO log; hatada uygun HTTP durum kodu (400/404/500) + WARN/ERROR log üretir.
     */
    private void respond(RoutingContext ctx, Future<?> future) {
        future.onSuccess(result -> {
                    sendUserLog(ctx, 200, "INFO", "İşlem başarılı");
                    ctx.response()
                            .putHeader("Content-Type", "application/json; charset=utf-8")
                            .end(result.toString());
                })
                .onFailure(err -> {
                    int statusCode = (err instanceof ReplyException re) ? re.failureCode() : 400;
                    int finalCode = statusCode > 0 ? statusCode : 400;
                    String level = finalCode >= 500 ? "ERROR" : "WARN";
                    sendUserLog(ctx, finalCode, level, err.getMessage());

                    ctx.response()
                            .setStatusCode(finalCode)
                            .putHeader("Content-Type", "application/json; charset=utf-8")
                            .end(new JsonObject().put("error", err.getMessage()).encode());
                });
    }

    /**
     * İstek metriklerini ve kullanıcı bilgisini JSON olayına dönüştürüp
     * EventBus'a fire-and-forget (.send) ile gönderir; böylece HTTP yanıtı log yazımını beklemez.
     */
    private void sendUserLog(RoutingContext ctx, int statusCode, String level, String message) {
        long startTime = ctx.get("startTime") != null ? ctx.get("startTime") : System.currentTimeMillis();
        long durationMs = System.currentTimeMillis() - startTime;

        // İstek header'ında X-User varsa kullanıcı adını al, yoksa "anonymous" olarak kaydet
        String user = ctx.request().getHeader("X-User");
        if (user == null || user.isBlank()) {
            user = "anonymous";
        }

        // Kibana zaman serisi ve filtreleme için standart alanlar
        JsonObject logEvent = new JsonObject()
                .put("@timestamp", Instant.now().toString())
                .put("level", level)
                .put("user", user)
                .put("ip", ctx.request().remoteAddress() != null ? ctx.request().remoteAddress().host() : "unknown")
                .put("method", ctx.request().method().name())
                .put("path", ctx.request().path())
                .put("statusCode", statusCode)
                .put("durationMs", durationMs)
                .put("message", message != null ? message : "");

        vertx.eventBus().send(USER_LOG, logEvent);
    }
}
