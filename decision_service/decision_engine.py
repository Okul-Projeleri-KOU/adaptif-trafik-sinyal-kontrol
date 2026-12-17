"""Durumlu esik, hysteresis, ardisik pencere ve cooldown tabanli karar motoru.

Kafka bagimliligi olmadan saf Python ile calisir. Her (run_id, junction_id) cifti
icin bagimsiz durum (JunctionState) tutar.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any, Callable

from decision_service.config import DecisionConfig

LEVEL_RANK: dict[str, int] = {"LOW": 0, "MEDIUM": 1, "HIGH": 2}


@dataclass
class JunctionState:
    current_level: str = "LOW"
    current_plan: str = "PLAN_FIXED"
    pending_level: str | None = None
    pending_count: int = 0
    pending_direction: str | None = None
    pending_direction_count: int = 0
    last_change_sim_s: float | None = None


class ThresholdDecisionEngine:
    """configs/thresholds.yaml kurallarina gore traffic.control.commands uretir."""

    def __init__(
        self,
        cfg: DecisionConfig,
        clock_ms: Callable[[], int] | None = None,
    ) -> None:
        self.cfg = cfg
        self._clock_ms = clock_ms or (lambda: int(time.time() * 1000))
        self._states: dict[tuple[str, str], JunctionState] = {}

    def get_state(self, run_id: str, junction_id: str) -> JunctionState:
        key = (run_id, junction_id)
        if key not in self._states:
            self._states[key] = JunctionState(
                current_level="LOW",
                current_plan=self.cfg.plans.initial_fixed,
            )
        return self._states[key]

    def classify_candidate_level(self, current_level: str, metric: dict[str, Any]) -> str:
        """Hysteresis bantlarina gore mevcut pencere icin aday yogunluk seviyesini belirler."""
        t = self.cfg.thresholds
        q = float(metric["total_queue"])
        occ = float(metric["avg_occupancy_pct"])
        spd = float(metric["avg_speed_mps"])
        rec_cnt = int(metric["record_count"])

        # Bos/sifir aracli pencerede dusuk hiz kaynakli yanlis HIGH tetiklenmesini engelle
        has_traffic = rec_cnt > 0 and (
            q >= t.medium_exit_queue_sum or occ >= t.medium_exit_occupancy_pct
        )
        low_speed_congested = has_traffic and (spd <= t.high_enter_max_speed_mps)

        is_high_enter = (
            (q >= t.high_enter_queue_sum)
            or (occ >= t.high_enter_occupancy_pct)
            or low_speed_congested
        )
        is_high_exit = (q <= t.high_exit_queue_sum) and (occ <= t.high_exit_occupancy_pct)
        is_medium_enter = (q >= t.medium_enter_queue_sum) or (occ >= t.medium_enter_occupancy_pct)
        is_medium_exit = (q <= t.medium_exit_queue_sum) and (occ <= t.medium_exit_occupancy_pct)

        if current_level == "LOW":
            if is_high_enter:
                return "HIGH"
            if is_medium_enter:
                return "MEDIUM"
            return "LOW"

        if current_level == "MEDIUM":
            if is_high_enter:
                return "HIGH"
            if is_medium_exit:
                return "LOW"
            return "MEDIUM"

        # current_level == "HIGH"
        if is_high_exit:
            if is_medium_exit:
                return "LOW"
            return "MEDIUM"
        return "HIGH"

    def _select_plan(self, level: str, main_queue_sum: float, side_queue_sum: float) -> tuple[str, str]:
        p = self.cfg.plans
        if level == "LOW":
            return p.low, "low"
        if level == "MEDIUM":
            return p.medium, "medium"
        if main_queue_sum >= side_queue_sum:
            return p.high_main, "high_main"
        return p.high_side, "high_side"

    def _is_in_cooldown(self, state: JunctionState, sim_time: float) -> bool:
        if state.last_change_sim_s is None:
            return False
        return (sim_time - state.last_change_sim_s) < self.cfg.cooldown_sim_s

    def _build_command(
        self,
        metric: dict[str, Any],
        density_level: str,
        prev_plan: str,
        target_plan: str,
        reason: str,
    ) -> dict[str, Any]:
        spark_ts_ms = int(metric["spark_ts_ms"])
        now_ms = int(self._clock_ms())
        decision_ts_ms = max(now_ms, spark_ts_ms)
        return {
            "run_id": str(metric["run_id"]),
            "junction_id": str(metric["junction_id"]),
            "sim_time_trigger": float(metric["window_end_sim_s"]),
            "density_level": density_level,
            "prev_plan": prev_plan,
            "target_plan": target_plan,
            "reason": reason,
            "max_event_ts_ms": int(metric["max_event_ts_ms"]),
            "spark_ts_ms": spark_ts_ms,
            "decision_ts_ms": decision_ts_ms,
        }

    def evaluate(self, metric: dict[str, Any]) -> dict[str, Any] | None:
        """Tek bir traffic.metrics.windowed penceresini degerlendirir.

        Plan degisikligi gerekmiyorsa None, gerekiyorsa traffic.control.commands kaydi dondurur.
        """
        if str(metric.get("control_mode", "")).lower() == "fixed":
            return None

        run_id = str(metric["run_id"])
        if self.cfg.target_run_id and run_id != self.cfg.target_run_id:
            return None

        junction_id = str(metric["junction_id"])
        sim_time = float(metric["window_end_sim_s"])
        main_q = float(metric["main_queue_sum"])
        side_q = float(metric["side_queue_sum"])

        state = self.get_state(run_id, junction_id)
        candidate_level = self.classify_candidate_level(state.current_level, metric)
        in_cooldown = self._is_in_cooldown(state, sim_time)

        # 1. Seviye degisimi (yukari veya asagi)
        if candidate_level != state.current_level:
            state.pending_direction = None
            state.pending_direction_count = 0

            if state.pending_level == candidate_level:
                state.pending_count += 1
            else:
                state.pending_level = candidate_level
                state.pending_count = 1

            is_up = LEVEL_RANK[candidate_level] > LEVEL_RANK[state.current_level]
            required = (
                self.cfg.consecutive_windows_up if is_up else self.cfg.consecutive_windows_down
            )

            if state.pending_count < required or in_cooldown:
                return None

            target_plan, plan_tag = self._select_plan(candidate_level, main_q, side_q)
            prev_plan = state.current_plan
            state.current_level = candidate_level
            state.pending_level = None
            state.pending_count = 0

            if target_plan == prev_plan:
                return None

            state.current_plan = target_plan
            state.last_change_sim_s = sim_time
            direction_tag = plan_tag if is_up else f"hysteresis_down_{plan_tag}"
            reason = f"{required}_consecutive_windows_{direction_tag}"
            return self._build_command(metric, candidate_level, prev_plan, target_plan, reason)

        # 2. Seviye ayni kaldi — seviye sayacini sifirla
        state.pending_level = None
        state.pending_count = 0

        # 3. Zaten HIGH seviyesindeyken baskin yon degisimi (PLAN_HIGH_MAIN <-> PLAN_HIGH_SIDE)
        if state.current_level == "HIGH":
            dom_dir = "main" if main_q >= side_q else "side"
            desired_plan = (
                self.cfg.plans.high_main if dom_dir == "main" else self.cfg.plans.high_side
            )
            if desired_plan != state.current_plan:
                if state.pending_direction == dom_dir:
                    state.pending_direction_count += 1
                else:
                    state.pending_direction = dom_dir
                    state.pending_direction_count = 1

                req_up = self.cfg.consecutive_windows_up
                if state.pending_direction_count < req_up or in_cooldown:
                    return None

                prev_plan = state.current_plan
                state.current_plan = desired_plan
                state.last_change_sim_s = sim_time
                state.pending_direction = None
                state.pending_direction_count = 0
                reason = f"{req_up}_consecutive_windows_high_{dom_dir}_shift"
                return self._build_command(metric, "HIGH", prev_plan, desired_plan, reason)

            state.pending_direction = None
            state.pending_direction_count = 0

        return None
