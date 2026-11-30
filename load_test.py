import http.client
import json
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from collections import Counter

TOTAL_REQUESTS = int(sys.argv[1]) if len(sys.argv) > 1 else 5000
CONCURRENCY = int(sys.argv[2]) if len(sys.argv) > 2 else 100
HOST = "localhost"
PORT = 8080

def worker(worker_id, count):
    results = Counter()
    errors = Counter()
    latencies = []
    conn = None
    for i in range(count):
        t0 = time.perf_counter()
        try:
            if conn is None:
                conn = http.client.HTTPConnection(HOST, PORT, timeout=10)
            headers = {"X-User": f"load_user_{worker_id}"}
            conn.request("GET", "/api/items", headers=headers)
            resp = conn.getresponse()
            resp.read()
            results[resp.status] += 1
        except Exception as e:
            errors[type(e).__name__ + ": " + str(e)[:60]] += 1
            if conn:
                try:
                    conn.close()
                except Exception:
                    pass
                conn = None
        latencies.append((time.perf_counter() - t0) * 1000)
    if conn:
        try:
            conn.close()
        except Exception:
            pass
    return results, errors, latencies

def get_es_count():
    try:
        conn = http.client.HTTPConnection("localhost", 9200, timeout=5)
        conn.request("GET", "/user-logs/_count")
        resp = conn.getresponse()
        data = json.loads(resp.read().decode())
        conn.close()
        return data.get("count", 0)
    except Exception as e:
        return f"Hata: {e}"

if __name__ == "__main__":
    es_before = get_es_count()
    print(f"=== YUK TESTI BASLIYOR: {TOTAL_REQUESTS} istek, {CONCURRENCY} eszamanli worker ===")
    print(f"Test oncesi Elasticsearch user-logs sayisi: {es_before}")

    per_worker = TOTAL_REQUESTS // CONCURRENCY
    remainder = TOTAL_REQUESTS % CONCURRENCY
    counts = [per_worker + (1 if i < remainder else 0) for i in range(CONCURRENCY)]

    start = time.perf_counter()
    total_results = Counter()
    total_errors = Counter()
    all_latencies = []

    with ThreadPoolExecutor(max_workers=CONCURRENCY) as pool:
        futures = [pool.submit(worker, i, counts[i]) for i in range(CONCURRENCY)]
        for f in futures:
            res, err, lats = f.result()
            total_results.update(res)
            total_errors.update(err)
            all_latencies.extend(lats)

    elapsed = time.perf_counter() - start
    all_latencies.sort()
    avg_ms = sum(all_latencies) / len(all_latencies) if all_latencies else 0
    p95_ms = all_latencies[int(len(all_latencies) * 0.95)] if all_latencies else 0
    p99_ms = all_latencies[int(len(all_latencies) * 0.99)] if all_latencies else 0

    print(f"\n--- SONUCLAR ({elapsed:.2f} sn | {TOTAL_REQUESTS / elapsed:.1f} istek/sn) ---")
    print(f"HTTP Durum Kodlari : {dict(total_results)}")
    print(f"Baglanti/Timeout Hatalari: {dict(total_errors)}")
    print(f"Ortalama Sure: {avg_ms:.2f} ms | P95: {p95_ms:.2f} ms | P99: {p99_ms:.2f} ms")

    time.sleep(2)
    es_after = get_es_count()
    print(f"\nTest sonrasi (2 sn bekleme) Elasticsearch user-logs sayisi: {es_after}")
    if isinstance(es_before, int) and isinstance(es_after, int):
        diff = es_after - es_before
        lost = TOTAL_REQUESTS - diff
        print(f"ES'ye yazilan log: {diff} / {TOTAL_REQUESTS} (Kayip log: {lost})")
