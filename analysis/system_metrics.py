"""ClickHouse'a yazilan verilerden sistem (altyapi) metriklerini hesaplar.

Uc metrik:
  1) Gecikme: e2e ort./p50/p95/maks, Spark/Karar/TraCI kirilimi ve
     pencere kapanma gecikmesi (watermark bekleme dahil).
  2) Throughput: islenen kayit/sn.
  3) Akis surekliligi: ClickHouse'a yazilan pencere / beklenen pencere (%).

Kullanim:
  python analysis/system_metrics.py                  # en son kosum
  python analysis/system_metrics.py --run-id <id>    # belirli kosum
  python analysis/system_metrics.py --json out.json  # dosyaya da yaz
"""
import argparse
import json
import os
import sys

import clickhouse_connect

DB = os.getenv("CLICKHOUSE_DB", "traffic")


def get_client(args):
    return clickhouse_connect.get_client(
        host=args.host,
        port=args.port,
        username=args.user,
        password=args.password,
        database=DB,
    )


def latest_run_id(client):
    # en son veri yazilan kosum
    rows = client.query(
        f"SELECT run_id FROM {DB}.junction_metrics GROUP BY run_id "
        "ORDER BY max(spark_ts_ms) DESC LIMIT 1"
    ).result_rows
    return rows[0][0] if rows else None


def latency_metrics(client, run_id):
    """system_latency: karar kayitlarindan e2e gecikme ve katman kirilimi."""
    q = f"""
        SELECT count(),
               avg(e2e_latency_ms),
               quantileExact(0.5)(e2e_latency_ms),
               quantileExact(0.95)(e2e_latency_ms),
               max(e2e_latency_ms),
               avg(spark_ms), avg(decision_ms), avg(traci_ms)
        FROM {DB}.system_latency WHERE run_id = %(r)s
    """
    n, avg, p50, p95, mx, spark, dec, traci = client.query(q, parameters={"r": run_id}).result_rows[0]
    if n == 0:
        return {"decision_count": 0}
    return {
        "decision_count": n,
        "e2e_avg_ms": round(avg, 1),
        "e2e_p50_ms": p50,
        "e2e_p95_ms": p95,
        "e2e_max_ms": mx,
        "spark_avg_ms": round(spark, 1),
        "decision_avg_ms": round(dec, 1),
        "traci_avg_ms": round(traci, 1),
    }


def window_close_latency(client, run_id):
    """Pencere kapanma gecikmesi: penceredeki son olay ile Spark ciktisi arasi.

    Tum pencerelerden hesaplanir (sadece karar uretenlerden degil). Watermark
    bekleme suresi bu degere dahildir; raporda ayri satir olarak verilir.
    """
    q = f"""
        SELECT count(),
               avg(spark_ts_ms - max_event_ts_ms),
               quantileExact(0.5)(spark_ts_ms - max_event_ts_ms),
               quantileExact(0.95)(spark_ts_ms - max_event_ts_ms),
               max(spark_ts_ms - max_event_ts_ms)
        FROM {DB}.junction_metrics WHERE run_id = %(r)s
    """
    n, avg, p50, p95, mx = client.query(q, parameters={"r": run_id}).result_rows[0]
    if n == 0:
        return {"window_count": 0}
    return {
        "window_count": n,
        "window_close_avg_ms": round(avg, 1),
        "window_close_p50_ms": p50,
        "window_close_p95_ms": p95,
        "window_close_max_ms": mx,
    }


def throughput_metrics(client, run_id):
    """Islenen kayit sayisi / gercek (duvar saati) sure."""
    q = f"""
        SELECT sum(record_count),
               min(max_event_ts_ms), max(max_event_ts_ms),
               min(window_start_sim_s), max(window_end_sim_s)
        FROM {DB}.junction_metrics WHERE run_id = %(r)s
    """
    total, t0, t1, s0, s1 = client.query(q, parameters={"r": run_id}).result_rows[0]
    if not total:
        return {"records_total": 0}
    wall_s = max((t1 - t0) / 1000.0, 1e-9)
    sim_s = max(s1 - s0, 1e-9)
    return {
        "records_total": int(total),
        "wall_seconds": round(wall_s, 2),
        "sim_seconds": round(sim_s, 1),
        "records_per_wall_s": round(total / wall_s, 1),
        "records_per_sim_s": round(total / sim_s, 1),
    }


def written_windows(client, run_id):
    """Kavsak basina ClickHouse'a yazilmis farkli pencere sayisi."""
    q = f"""
        SELECT junction_id, uniqExact(window_start_sim_s)
        FROM {DB}.junction_metrics WHERE run_id = %(r)s GROUP BY junction_id ORDER BY junction_id
    """
    per_junction = {j: int(c) for j, c in client.query(q, parameters={"r": run_id}).result_rows}
    return per_junction


def build_continuity(per_junction, junctions, sim_duration, window_s):
    """Akis surekliligi = yazilan pencere / beklenen pencere (kavsak basina sim_duration / window_s).

    --junctions ile kavsaklar sabitlenir; hic yazmayan kavsak 0 pencere sayilir.
    """
    expected_each = int(sim_duration // window_s)
    names = junctions or sorted(per_junction)
    written = sum(min(per_junction.get(j, 0), expected_each) for j in names)
    expected = expected_each * len(names)
    pct = round(100.0 * written / expected, 2) if expected else 0.0
    return {
        "expected_windows": expected,
        "written_windows": written,
        "continuity_pct": pct,
        "per_junction": {j: per_junction.get(j, 0) for j in names},
    }


def collect(client, run_id, sim_duration, window_s, junctions):
    per_junction = written_windows(client, run_id)
    return {
        "run_id": run_id,
        "latency": latency_metrics(client, run_id),
        "window_close": window_close_latency(client, run_id),
        "throughput": throughput_metrics(client, run_id),
        "continuity": build_continuity(per_junction, junctions, sim_duration, window_s),
    }


def print_report(m):
    lat, wc, tp, ct = m["latency"], m["window_close"], m["throughput"], m["continuity"]
    print(f"Kosum: {m['run_id']}")
    print("\n[1] Gecikme (ms)")
    if lat.get("decision_count"):
        print(f"  e2e  ort {lat['e2e_avg_ms']}  p50 {lat['e2e_p50_ms']}  p95 {lat['e2e_p95_ms']}  maks {lat['e2e_max_ms']}"
              f"   ({lat['decision_count']} karar)")
        print(f"  kirilim  Spark {lat['spark_avg_ms']}  Karar {lat['decision_avg_ms']}  TraCI {lat['traci_avg_ms']}")
    else:
        print("  karar kaydi yok (system_latency bos)")
    if wc.get("window_count"):
        print(f"  pencere kapanma  ort {wc['window_close_avg_ms']}  p50 {wc['window_close_p50_ms']}"
              f"  p95 {wc['window_close_p95_ms']}  maks {wc['window_close_max_ms']}   ({wc['window_count']} pencere)")
    print("\n[2] Throughput")
    if tp.get("records_total"):
        print(f"  {tp['records_total']} kayit  |  {tp['records_per_wall_s']} kayit/sn (gercek sure {tp['wall_seconds']} sn)"
              f"  |  {tp['records_per_sim_s']} kayit/sim-sn")
    else:
        print("  kayit yok")
    print("\n[3] Akis surekliligi")
    flag = "OK" if ct["continuity_pct"] >= 99 else "DUSUK (hedef >= 99%)"
    print(f"  %{ct['continuity_pct']}  ({ct['written_windows']} / {ct['expected_windows']} pencere)  {flag}")
    print(f"  kavsak bazinda: {ct['per_junction']}")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--run-id", help="bos birakilirsa en son kosum")
    ap.add_argument("--host", default=os.getenv("CLICKHOUSE_HOST", "localhost"))
    ap.add_argument("--port", type=int, default=int(os.getenv("CLICKHOUSE_HTTP_PORT", "8123")))
    ap.add_argument("--user", default=os.getenv("CLICKHOUSE_USER", "default"))
    ap.add_argument("--password", default=os.getenv("CLICKHOUSE_PASSWORD", ""))
    ap.add_argument("--sim-duration", type=float, default=float(os.getenv("SIM_DURATION_S", "1200")))
    ap.add_argument("--window", type=float, default=10.0, help="pencere boyu (sim sn)")
    ap.add_argument("--junctions", default="K1,K2,K3", help="beklenen kavsaklar, virgullu")
    ap.add_argument("--json", help="sonucu bu dosyaya JSON olarak yaz")
    args = ap.parse_args()

    client = get_client(args)
    run_id = args.run_id or latest_run_id(client)
    if not run_id:
        print("junction_metrics bos, kosum bulunamadi", file=sys.stderr)
        return 1
    junctions = [j.strip() for j in args.junctions.split(",") if j.strip()]
    m = collect(client, run_id, args.sim_duration, args.window, junctions)
    print_report(m)
    if args.json:
        with open(args.json, "w", encoding="utf-8") as f:
            json.dump(m, f, indent=2, ensure_ascii=False)
        print(f"\nJSON yazildi: {args.json}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
