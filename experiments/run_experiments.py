#!/usr/bin/env python3
"""18 deney kosucusu (3 senaryo x 2 kontrol modu x 3 seed).

Her kosum oncesi v3.0 watermark kurali geregi Spark konteyneri yeni TARGET_RUN_ID ile
sifirdan (--force-recreate, --reset-checkpoint) baslatilir ve healthy olana dek beklenir.
Ardindan producer SYNC_MODE=true ve SAVE_SUMO_OUTPUTS=true ile calistirilir,
uretilen tripinfo/summary/queue XML dosyalari ayristirilarak:
  1) experiments/results/summary.csv dosyasina (her kosum sonunda artimli),
  2) ClickHouse traffic.experiment_summary tablosuna
yazilir.

Kullanim ornekleri:
  # Sadece plani gor (konteyner calistirmadan)
  python experiments/run_experiments.py --dry-run

  # Tek kosumluk hizli dogrulama (S2, adaptive, seed 42)
  python experiments/run_experiments.py --scenarios S2 --modes adaptive --seeds 42

  # Tum 18 kosum (kaldigi yerden devam etmek icin --skip-existing ekle)
  python experiments/run_experiments.py --build --skip-existing

  # Mevcut XML ciktilarini yeniden ayristirip CSV + ClickHouse guncelle
  python experiments/run_experiments.py --parse-only
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from experiments.sumo_xml_parser import (  # noqa: E402
    DEFAULT_LANE_MAP,
    parse_run_outputs,
    to_clickhouse_row,
)

DEFAULT_SCENARIOS = ("S1", "S2", "S3")
DEFAULT_MODES = ("fixed", "adaptive")
DEFAULT_SEEDS = (42, 100, 2026)

DEFAULT_OUTPUTS_DIR = PROJECT_ROOT / "sumo" / "outputs"
DEFAULT_SUMMARY_CSV = PROJECT_ROOT / "experiments" / "results" / "summary.csv"

CSV_COLUMNS: tuple[str, ...] = (
    "run_id",
    "scenario",
    "control_mode",
    "seed",
    "avg_waiting_s",
    "avg_queue",
    "max_queue",
    "avg_travel_time_s",
    "throughput_veh_h",
    "avg_speed_mps",
    "avg_stops",
    "completed_vehicles",
    "avg_queue_m",
    "max_queue_m",
    "avg_main_queue",
    "avg_side_queue",
    "teleports",
    "collisions",
    "loaded_vehicles",
    "running_at_end",
    "continuity_pct",
    "written_windows",
    "decision_count",
    "e2e_avg_ms",
    "e2e_p95_ms",
    "window_close_avg_ms",
    "records_per_wall_s",
    "wall_elapsed_s",
)


@dataclass(frozen=True)
class RunSpec:
    scenario: str
    control_mode: str
    seed: int
    run_id: str

    @property
    def sort_key(self) -> tuple[str, str, int]:
        return (self.scenario, self.control_mode, self.seed)


def _sql_quote(value: str) -> str:
    escaped = value.replace("\\", "\\\\").replace("'", "\\'")
    return f"'{escaped}'"


class ClickHouseHTTPClient:
    """Ek kutuphane gerektirmeyen hafif ClickHouse HTTP (8123) istemcisi."""

    def __init__(
        self,
        host: str = "localhost",
        port: int = 8123,
        database: str = "traffic",
        user: str = "default",
        password: str = "",
        timeout_s: float = 30.0,
    ) -> None:
        self.base_url = f"http://{host}:{port}"
        self.database = database
        self.user = user
        self.password = password
        self.timeout_s = timeout_s

    def _headers(self) -> dict[str, str]:
        headers = {"X-ClickHouse-User": self.user}
        if self.password:
            headers["X-ClickHouse-Key"] = self.password
        return headers

    def ping(self) -> bool:
        req = urllib.request.Request(f"{self.base_url}/ping", method="GET")
        try:
            with urllib.request.urlopen(req, timeout=5.0) as resp:
                return resp.read().decode("utf-8", errors="ignore").strip().startswith("Ok")
        except Exception:
            return False

    def execute(self, sql: str, body: bytes | None = None, params: dict[str, str] | None = None) -> str:
        qs: dict[str, str] = {"database": self.database}
        if params:
            qs.update(params)
        if body is None:
            url = f"{self.base_url}/?{urllib.parse.urlencode(qs)}"
            data = sql.encode("utf-8")
        else:
            qs["query"] = sql
            url = f"{self.base_url}/?{urllib.parse.urlencode(qs)}"
            data = body

        req = urllib.request.Request(url, data=data, headers=self._headers(), method="POST")
        try:
            with urllib.request.urlopen(req, timeout=self.timeout_s) as resp:
                return resp.read().decode("utf-8")
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", errors="replace").strip()
            raise RuntimeError(f"ClickHouse HTTP {exc.code}: {detail}") from exc

    def query_json(self, sql: str) -> list[dict[str, Any]]:
        raw = self.execute(f"{sql.rstrip(';')} FORMAT JSON")
        payload = json.loads(raw)
        return payload.get("data", [])

    def clear_run_tables(self, spec: RunSpec) -> None:
        """Ayni run_id veya (scenario, mode, seed) tekrar kosulurken eski satirlari temizler."""
        rid = _sql_quote(spec.run_id)
        for table in ("junction_metrics", "signal_changes", "system_latency"):
            self.execute(
                f"ALTER TABLE {self.database}.{table} DELETE WHERE run_id = {rid} "
                "SETTINGS mutations_sync = 1"
            )
        self.clear_experiment_summary(spec)

    def clear_experiment_summary(self, spec: RunSpec) -> None:
        sc = _sql_quote(spec.scenario)
        md = _sql_quote(spec.control_mode)
        rid = _sql_quote(spec.run_id)
        self.execute(
            f"ALTER TABLE {self.database}.experiment_summary DELETE "
            f"WHERE run_id = {rid} OR (scenario = {sc} AND control_mode = {md} AND seed = {int(spec.seed)}) "
            "SETTINGS mutations_sync = 1"
        )

    def insert_experiment_summary(self, record: dict[str, Any], spec: RunSpec) -> None:
        self.clear_experiment_summary(spec)
        row = to_clickhouse_row(record)
        body = (json.dumps(row, ensure_ascii=False) + "\n").encode("utf-8")
        self.execute(
            f"INSERT INTO {self.database}.experiment_summary FORMAT JSONEachRow",
            body=body,
        )

    def fetch_system_metrics(
        self,
        run_id: str,
        sim_duration_s: float = 1200.0,
        window_s: float = 10.0,
        junctions: tuple[str, ...] = ("K1", "K2", "K3"),
    ) -> dict[str, Any]:
        """ClickHouse junction_metrics ve system_latency tablolarindan kosum ozetini ceker."""
        rid = _sql_quote(run_id)
        expected_each = int(sim_duration_s // window_s)
        expected_total = expected_each * len(junctions)

        j_rows = self.query_json(
            f"SELECT junction_id, uniqExact(window_start_sim_s) AS w "
            f"FROM {self.database}.junction_metrics WHERE run_id = {rid} GROUP BY junction_id"
        )
        per_j = {str(r["junction_id"]): int(r["w"]) for r in j_rows}
        written = sum(min(per_j.get(j, 0), expected_each) for j in junctions)
        continuity_pct = round(100.0 * written / expected_total, 2) if expected_total else 0.0

        wc_rows = self.query_json(
            f"SELECT count() AS n, avg(spark_ts_ms - max_event_ts_ms) AS wc_avg, "
            f"sum(record_count) AS total_rec, "
            f"min(max_event_ts_ms) AS t0, max(max_event_ts_ms) AS t1 "
            f"FROM {self.database}.junction_metrics WHERE run_id = {rid}"
        )
        wc_avg = 0.0
        rec_per_wall_s = 0.0
        if wc_rows and int(wc_rows[0].get("n", 0)) > 0:
            wc_avg = round(float(wc_rows[0]["wc_avg"]), 1)
            total_rec = int(wc_rows[0]["total_rec"] or 0)
            t0 = int(wc_rows[0]["t0"] or 0)
            t1 = int(wc_rows[0]["t1"] or 0)
            wall_s = max((t1 - t0) / 1000.0, 1e-9)
            rec_per_wall_s = round(total_rec / wall_s, 1) if total_rec else 0.0

        lat_rows = self.query_json(
            f"SELECT count() AS n, avg(e2e_latency_ms) AS e2e_avg, "
            f"quantileExact(0.95)(e2e_latency_ms) AS e2e_p95 "
            f"FROM {self.database}.system_latency WHERE run_id = {rid}"
        )
        decision_count = 0
        e2e_avg = ""
        e2e_p95 = ""
        if lat_rows and int(lat_rows[0].get("n", 0)) > 0:
            decision_count = int(lat_rows[0]["n"])
            e2e_avg = round(float(lat_rows[0]["e2e_avg"]), 1)
            e2e_p95 = round(float(lat_rows[0]["e2e_p95"]), 1)

        return {
            "continuity_pct": continuity_pct,
            "written_windows": written,
            "decision_count": decision_count,
            "e2e_avg_ms": e2e_avg,
            "e2e_p95_ms": e2e_p95,
            "window_close_avg_ms": wc_avg,
            "records_per_wall_s": rec_per_wall_s,
        }


def build_matrix(
    scenarios: list[str],
    modes: list[str],
    seeds: list[int],
    run_id_prefix: str = "",
) -> list[RunSpec]:
    specs: list[RunSpec] = []
    prefix = f"{run_id_prefix.strip()}_" if run_id_prefix.strip() else ""
    for sc in scenarios:
        for md in modes:
            for sd in seeds:
                rid = f"{prefix}{sc}_{md}_seed{sd}"
                specs.append(RunSpec(scenario=sc, control_mode=md, seed=sd, run_id=rid))
    return specs


def load_existing_csv(csv_path: Path) -> dict[tuple[str, str, int], dict[str, Any]]:
    """Mevcut summary.csv satirlarini (scenario, control_mode, seed) anahtariyla yukler."""
    if not csv_path.exists():
        return {}
    rows: dict[tuple[str, str, int], dict[str, Any]] = {}
    with csv_path.open("r", encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        for raw in reader:
            try:
                key = (raw["scenario"], raw["control_mode"], int(raw["seed"]))
            except (KeyError, ValueError):
                continue
            rows[key] = dict(raw)
    return rows


def save_summary_csv(csv_path: Path, rows_by_key: dict[tuple[str, str, int], dict[str, Any]]) -> None:
    """Tum deney satirlarini sirali ve atomik olarak summary.csv dosyasina yazar."""
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = csv_path.with_suffix(".csv.tmp")
    ordered_keys = sorted(rows_by_key.keys(), key=lambda k: (k[0], k[1], k[2]))
    with tmp_path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(CSV_COLUMNS), extrasaction="ignore")
        writer.writeheader()
        for key in ordered_keys:
            row = {col: rows_by_key[key].get(col, "") for col in CSV_COLUMNS}
            writer.writerow(row)
    tmp_path.replace(csv_path)


def run_cmd(cmd: list[str], env: dict[str, str] | None = None, capture: bool = False) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd,
        cwd=str(PROJECT_ROOT),
        env=env,
        text=True,
        capture_output=capture,
        check=False,
    )


def get_container_health(container_name: str) -> str:
    res = run_cmd(
        ["docker", "inspect", "-f", "{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}", container_name],
        capture=True,
    )
    if res.returncode != 0:
        return "missing"
    return res.stdout.strip()


def wait_for_healthy(container_name: str, timeout_s: int = 240, poll_s: float = 2.0) -> None:
    deadline = time.monotonic() + timeout_s
    last_status = ""
    while time.monotonic() < deadline:
        status = get_container_health(container_name)
        if status != last_status:
            print(f"    [{container_name}] durum: {status}", flush=True)
            last_status = status
        if status == "healthy":
            return
        if status in ("exited", "dead"):
            raise RuntimeError(f"Konteyner beklenmedik sekilde durdu: {container_name} ({status})")
        time.sleep(poll_s)
    raise TimeoutError(f"{container_name} {timeout_s} sn icinde healthy olmadi (son durum: {last_status})")


def ensure_core_stack(build: bool, ch_client: ClickHouseHTTPClient | None) -> None:
    if build:
        print("[hazirlik] Docker imajlari derleniyor (spark, producer, decision_service, decision_sink)...", flush=True)
        res = run_cmd(["docker", "compose", "build", "spark", "producer", "decision_service", "decision_sink"])
        if res.returncode != 0:
            raise RuntimeError("docker compose build basarisiz oldu.")

    print("[hazirlik] Cekirdek servisler ayaga kaldiriliyor (kafka, clickhouse, decision_service, decision_sink, grafana)...", flush=True)
    res = run_cmd(
        ["docker", "compose", "up", "-d", "kafka", "kafka-init", "clickhouse", "decision_service", "decision_sink", "grafana"]
    )
    if res.returncode != 0:
        raise RuntimeError("Cekirdek servisler baslatilamadi. Docker Desktop acik mi?")

    wait_for_healthy("kafka", timeout_s=120)
    wait_for_healthy("clickhouse", timeout_s=120)

    if ch_client is not None:
        for _ in range(15):
            if ch_client.ping():
                break
            time.sleep(1.0)
        else:
            raise RuntimeError(f"ClickHouse HTTP erisilemedi: {ch_client.base_url}")


def reset_spark_and_decision(run_id: str, spark_timeout_s: int) -> None:
    """v3.0 watermark kurali: her kosum oncesi Spark yeniden olusturulur (checkpoint sifir) ve decision_service yenilenir."""
    env = os.environ.copy()
    env["TARGET_RUN_ID"] = run_id

    print(f"    [v3.0] Spark yeniden baslatiliyor (TARGET_RUN_ID={run_id}, --reset-checkpoint)...", flush=True)
    res = run_cmd(["docker", "compose", "up", "-d", "--force-recreate", "--no-deps", "spark"], env=env)
    if res.returncode != 0:
        raise RuntimeError(f"Spark yeniden baslatilamadi (run_id={run_id})")

    # decision_service bellek ici durumunu temizle
    res_dec = run_cmd(["docker", "compose", "restart", "decision_service"])
    if res_dec.returncode != 0:
        raise RuntimeError(f"decision_service yeniden baslatilamadi (run_id={run_id})")

    wait_for_healthy("spark", timeout_s=spark_timeout_s, poll_s=2.0)
    # Spark Kafka aboneliginin yerlesmesi icin kisa bekleme
    time.sleep(2.0)


def run_producer_container(
    spec: RunSpec,
    sim_duration_s: int,
    step_delay_ms: int,
    sync_mode: bool,
    command_wait_ms: int | None,
) -> float:
    cmd = [
        "docker",
        "compose",
        "run",
        "--rm",
        "--no-deps",
        "-e",
        f"SCENARIO={spec.scenario}",
        "-e",
        f"CONTROL_MODE={spec.control_mode}",
        "-e",
        f"SEED={spec.seed}",
        "-e",
        f"RUN_ID={spec.run_id}",
        "-e",
        f"SIM_DURATION_S={sim_duration_s}",
        "-e",
        f"SIM_STEP_DELAY_MS={step_delay_ms}",
        "-e",
        f"SYNC_MODE={'true' if sync_mode else 'false'}",
        "-e",
        "SAVE_SUMO_OUTPUTS=true",
        "-e",
        "SUMO_OUTPUTS_DIR=/app/sumo/outputs",
    ]
    if command_wait_ms is not None:
        cmd.extend(["-e", f"COMMAND_WAIT_MS={int(command_wait_ms)}"])
    cmd.append("producer")

    t0 = time.monotonic()
    res = run_cmd(cmd)
    elapsed = round(time.monotonic() - t0, 2)
    if res.returncode != 0:
        raise RuntimeError(f"Producer basarisiz (exit={res.returncode}, run_id={spec.run_id})")
    return elapsed


def parse_csv_arg(raw: str, valid: tuple[str, ...]) -> list[str]:
    items = [part.strip() for part in raw.split(",") if part.strip()]
    invalid = [x for x in items if x not in valid]
    if invalid:
        raise ValueError(f"Gecersiz secenek(ler): {invalid} (izin verilen: {list(valid)})")
    return items


def build_arg_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(
        description="18 deney kosucusu (3 senaryo x 2 mod x 3 seed) — Docker + SUMO XML + ClickHouse",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    ap.add_argument("--scenarios", default="S1,S2,S3", help="Kosulacak senaryolar (varsayilan: S1,S2,S3)")
    ap.add_argument("--modes", default="fixed,adaptive", help="Kontrol modlari (varsayilan: fixed,adaptive)")
    ap.add_argument("--seeds", default="42,100,2026", help="Seed listesi (varsayilan: 42,100,2026)")
    ap.add_argument("--run-id-prefix", default="", help="Opsiyonel run_id oneki (varsayilan: bos)")
    ap.add_argument("--sim-duration", type=int, default=1200, help="Simulasyon suresi sn (varsayilan: 1200)")
    ap.add_argument("--step-delay-ms", type=int, default=50, help="SUMO adim gecikmesi ms (deney: 50-100, varsayilan: 50)")
    ap.add_argument("--sync-mode", dest="sync_mode", action="store_true", default=True, help="SYNC_MODE=true (varsayilan)")
    ap.add_argument("--no-sync-mode", dest="sync_mode", action="store_false", help="SYNC_MODE=false (asenkron)")
    ap.add_argument("--command-wait-ms", type=int, default=None, help="Opsiyonel COMMAND_WAIT_MS ust siniri (varsayilan: thresholds.yaml)")
    ap.add_argument("--spark-timeout-s", type=int, default=240, help="Spark healthy bekleme suresi sn (varsayilan: 240)")
    ap.add_argument("--drain-wait-s", type=float, default=6.0, help="Producer bitisinden sonra Spark/sink bosaltma beklemesi sn")
    ap.add_argument("--outputs-dir", type=Path, default=DEFAULT_OUTPUTS_DIR, help="SUMO XML cikti klasoru (host)")
    ap.add_argument("--summary-csv", type=Path, default=DEFAULT_SUMMARY_CSV, help="Cikti ozet CSV yolu")
    ap.add_argument("--lane-map", type=Path, default=DEFAULT_LANE_MAP, help="lane_map.json yolu")
    ap.add_argument("--ch-host", default="localhost", help="ClickHouse host (varsayilan: localhost)")
    ap.add_argument("--ch-port", type=int, default=8123, help="ClickHouse HTTP port (varsayilan: 8123)")
    ap.add_argument("--ch-db", default=os.getenv("CLICKHOUSE_DB", "traffic"), help="ClickHouse veritabani")
    ap.add_argument("--ch-user", default=os.getenv("CLICKHOUSE_USER", "default"), help="ClickHouse kullanicisi")
    ap.add_argument("--ch-password", default=os.getenv("CLICKHOUSE_PASSWORD", ""), help="ClickHouse parolasi")
    ap.add_argument("--no-clickhouse", action="store_true", help="ClickHouse yazma/okuma adimlarini atla")
    ap.add_argument("--build", action="store_true", help="Baslamadan once Docker imajlarini --build ile derle")
    ap.add_argument("--skip-existing", action="store_true", help="summary.csv icinde zaten bulunan kosumlari atla")
    ap.add_argument("--parse-only", action="store_true", help="Docker calistirmadan mevcut XML'leri ayristir ve CSV/ClickHouse guncelle")
    ap.add_argument("--dry-run", action="store_true", help="Sadece kosum matrisini yazdir, islem yapma")
    return ap


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)

    scenarios = parse_csv_arg(args.scenarios, DEFAULT_SCENARIOS)
    modes = parse_csv_arg(args.modes, DEFAULT_MODES)
    seeds = [int(x.strip()) for x in args.seeds.split(",") if x.strip()]
    for sd in seeds:
        if sd not in DEFAULT_SEEDS:
            raise ValueError(f"Gecersiz seed: {sd} (izin verilen: {list(DEFAULT_SEEDS)})")

    specs = build_matrix(scenarios, modes, seeds, run_id_prefix=args.run_id_prefix)
    existing = load_existing_csv(args.summary_csv)

    print(
        f"Deney matrisi: {len(specs)} kosum | sim={args.sim_duration}s | step_delay={args.step_delay_ms}ms | "
        f"SYNC_MODE={args.sync_mode} | CSV={args.summary_csv}",
        flush=True,
    )

    if args.dry_run:
        for idx, spec in enumerate(specs, start=1):
            mark = " [ATLANACAK - mevcut]" if (args.skip_existing and spec.sort_key in existing) else ""
            print(f"  {idx:2d}/{len(specs)}  {spec.run_id:<24}  ({spec.scenario}, {spec.control_mode}, seed={spec.seed}){mark}")
        return 0

    ch_client: ClickHouseHTTPClient | None = None
    if not args.no_clickhouse:
        ch_client = ClickHouseHTTPClient(
            host=args.ch_host,
            port=args.ch_port,
            database=args.ch_db,
            user=args.ch_user,
            password=args.ch_password,
        )

    if not args.parse_only:
        ensure_core_stack(build=args.build, ch_client=ch_client)
    elif ch_client is not None and not ch_client.ping():
        print(f"[uyari] ClickHouse erisilemedi ({ch_client.base_url}), sadece CSV yazilacak.", file=sys.stderr)
        ch_client = None

    completed_in_session = 0
    session_t0 = time.monotonic()

    for idx, spec in enumerate(specs, start=1):
        if args.skip_existing and spec.sort_key in existing and not args.parse_only:
            print(f"[{idx:2d}/{len(specs)}] ATLANDI (mevcut): {spec.run_id}", flush=True)
            continue

        print(f"\n[{idx:2d}/{len(specs)}] BASLIYOR: {spec.run_id} ({spec.scenario} / {spec.control_mode} / seed={spec.seed})", flush=True)

        wall_elapsed_s = 0.0
        if not args.parse_only:
            if ch_client is not None:
                ch_client.clear_run_tables(spec)
            reset_spark_and_decision(spec.run_id, spark_timeout_s=args.spark_timeout_s)
            wall_elapsed_s = run_producer_container(
                spec=spec,
                sim_duration_s=args.sim_duration,
                step_delay_ms=args.step_delay_ms,
                sync_mode=args.sync_mode,
                command_wait_ms=args.command_wait_ms,
            )
            if args.drain_wait_s > 0:
                print(f"    [bekleme] Spark ve decision_sink son pencereleri yaziyor ({args.drain_wait_s:.0f} sn)...", flush=True)
                time.sleep(args.drain_wait_s)

        record = parse_run_outputs(
            outputs_dir=args.outputs_dir,
            run_id=spec.run_id,
            scenario=spec.scenario,
            control_mode=spec.control_mode,
            seed=spec.seed,
            sim_duration_s=float(args.sim_duration),
            lane_map_path=args.lane_map,
        )
        record["wall_elapsed_s"] = wall_elapsed_s

        if ch_client is not None:
            sys_m = ch_client.fetch_system_metrics(spec.run_id, sim_duration_s=float(args.sim_duration))
            record.update(sys_m)
            ch_client.insert_experiment_summary(record, spec)

        existing[spec.sort_key] = record
        save_summary_csv(args.summary_csv, existing)
        completed_in_session += 1

        warn = ""
        if record["teleports"] > 0 or record["collisions"] > 0:
            warn = f"  [UYARI: teleports={record['teleports']} collisions={record['collisions']}]"
        cont_txt = (
            f" | sureklilik=%{record.get('continuity_pct', '-')}"
            f" | karar={record.get('decision_count', '-')}"
            f" | e2e_ort={record.get('e2e_avg_ms', '-')}ms"
            if ch_client is not None
            else ""
        )
        print(
            f"    [OK] bekleme={record['avg_waiting_s']}s | kuyruk={record['avg_queue']} (maks {record['max_queue']}) | "
            f"seyahat={record['avg_travel_time_s']}s | throughput={record['throughput_veh_h']} arac/sa | "
            f"hiz={record['avg_speed_mps']}m/s | durus={record['avg_stops']} | tamamlanan={record['completed_vehicles']}"
            f"{cont_txt}{warn}",
            flush=True,
        )

        if not args.parse_only and completed_in_session > 0:
            remaining = sum(
                1 for s in specs[idx:] if not (args.skip_existing and s.sort_key in existing)
            )
            if remaining > 0:
                avg_s = (time.monotonic() - session_t0) / completed_in_session
                eta_min = (avg_s * remaining) / 60.0
                print(f"    [ilerleme] kalan={remaining} kosum | tahmini kalan sure ~{eta_min:.1f} dk", flush=True)

    print(f"\nTamamlandi. Toplam kayitli kosum: {len(existing)} -> {args.summary_csv}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
