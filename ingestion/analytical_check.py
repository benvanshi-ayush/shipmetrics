"""Analytical check (Section 6): evaluate whether early-period priority rankings predict later-period lateness."""

from __future__ import annotations

import json
from pathlib import Path

from ingestion.db import get_connection


def run_analytical_check() -> dict:
    with get_connection() as conn:
        with conn.cursor() as cur:
            # 1. Top 10 full-history routes under standard eligibility (delivered >= 50, >= 10 late & >= 10 on-time reviews)
            cur.execute(
                """
                SELECT
                    priority_rank,
                    route_name,
                    delivered_orders,
                    late_orders,
                    ROUND(late_rate * 100, 2) AS late_rate_pct,
                    excess_late_orders,
                    avg_review_score_ontime,
                    avg_review_score_late,
                    review_penalty,
                    priority_score,
                    baseline_late_count_rank
                FROM marts.mart_route_priority
                WHERE evaluation_window = 'full_history'
                  AND meets_min_threshold = TRUE
                ORDER BY priority_rank
                LIMIT 10
                """
            )
            top10_cols = [d.name for d in cur.description]
            top10_full = [dict(zip(top10_cols, row)) for row in cur.fetchall()]

            # 2. Sensitivity across thresholds (30/5 vs 50/10 vs 100/20)
            cur.execute(
                """
                SELECT
                    COUNT(*) AS total_routes_full,
                    COUNT(*) FILTER (WHERE meets_relaxed_threshold) AS eligible_30_5,
                    COUNT(*) FILTER (WHERE meets_min_threshold) AS eligible_50_10,
                    COUNT(*) FILTER (WHERE meets_strict_threshold) AS eligible_100_20
                FROM marts.mart_route_priority
                WHERE evaluation_window = 'full_history'
                """
            )
            thresh_row = cur.fetchone()
            threshold_counts = {
                "total_routes_full": thresh_row[0],
                "eligible_30_5": thresh_row[1],
                "eligible_50_10": thresh_row[2],
                "eligible_100_20": thresh_row[3],
            }

            # 3. Exclusions & open overdue summary
            cur.execute(
                """
                SELECT
                    COUNT(*) AS total_fact_orders,
                    COUNT(*) FILTER (WHERE is_multi_seller) AS multi_seller_orders,
                    COUNT(*) FILTER (WHERE has_delivery_dates AND is_multi_seller) AS excluded_multi_seller_delivered,
                    COUNT(*) FILTER (WHERE is_route_eligible) AS route_eligible_delivered,
                    COUNT(*) FILTER (WHERE is_open_overdue) AS open_overdue_orders
                FROM marts.fact_orders
                """
            )
            ex_row = cur.fetchone()
            exclusions = {
                "total_fact_orders": ex_row[0],
                "multi_seller_orders": ex_row[1],
                "excluded_multi_seller_delivered": ex_row[2],
                "route_eligible_delivered": ex_row[3],
                "open_overdue_orders": ex_row[4],
            }

            # 4. Early (2016-2017) -> Later (2018) stability & baseline comparison
            cur.execute(
                """
                WITH early AS (
                    SELECT
                        route_name,
                        delivered_orders AS early_delivered,
                        late_orders AS early_late_orders,
                        late_rate AS early_late_rate,
                        priority_score AS early_priority_score,
                        priority_rank AS early_priority_rank,
                        baseline_late_count_rank AS early_baseline_rank
                    FROM marts.mart_route_priority
                    WHERE evaluation_window = 'train_early'
                      AND meets_min_threshold = TRUE
                ),
                later AS (
                    SELECT
                        route_name,
                        delivered_orders AS later_delivered,
                        late_orders AS later_late_orders,
                        late_rate AS later_late_rate,
                        overall_late_rate AS later_overall_late_rate,
                        priority_score AS later_priority_score
                    FROM marts.mart_route_priority
                    WHERE evaluation_window = 'eval_later'
                )
                SELECT
                    e.route_name,
                    e.early_delivered,
                    e.early_late_orders,
                    ROUND(e.early_late_rate * 100, 2) AS early_late_pct,
                    e.early_priority_score,
                    e.early_priority_rank,
                    e.early_baseline_rank,
                    COALESCE(l.later_delivered, 0) AS later_delivered,
                    COALESCE(l.later_late_orders, 0) AS later_late_orders,
                    ROUND(COALESCE(l.later_late_rate, 0) * 100, 2) AS later_late_pct,
                    ROUND(COALESCE(l.later_overall_late_rate, 0) * 100, 2) AS later_overall_late_pct
                FROM early e
                LEFT JOIN later l ON l.route_name = e.route_name
                ORDER BY e.early_priority_rank
                """
            )
            cols = [d.name for d in cur.description]
            paired = [dict(zip(cols, row)) for row in cur.fetchall()]

            top10_priority = sorted(paired, key=lambda r: r["early_priority_rank"])[:10]
            top10_baseline = sorted(paired, key=lambda r: r["early_baseline_rank"])[:10]

            def summarize_cohort(cohort: list[dict]) -> dict:
                tot_deliv = sum(int(r["later_delivered"]) for r in cohort)
                tot_late = sum(int(r["later_late_orders"]) for r in cohort)
                above_avg = sum(1 for r in cohort if float(r["later_late_pct"]) > float(r["later_overall_late_pct"]))
                return {
                    "routes_count": len(cohort),
                    "routes": [r["route_name"] for r in cohort],
                    "later_delivered_orders": tot_deliv,
                    "later_late_orders": tot_late,
                    "later_weighted_late_rate_pct": round(100.0 * tot_late / tot_deliv, 2) if tot_deliv else 0.0,
                    "routes_still_above_later_overall_rate": above_avg,
                }

            result = {
                "exclusions": exclusions,
                "threshold_counts": threshold_counts,
                "top10_full_history": top10_full,
                "early_eligible_routes_count": len(paired),
                "holdout_comparison": {
                    "priority_score_top10": summarize_cohort(top10_priority),
                    "baseline_late_count_top10": summarize_cohort(top10_baseline),
                },
                "early_vs_later_detail": paired,
            }
            return result


if __name__ == "__main__":
    report = run_analytical_check()
    print(json.dumps(report, indent=2, default=str))
