"""Pure-Python paired-block t CI, difference-of-ratios CI, central-t MDE,
null-arm equivalence-band simulator, and Campaign A (#84) decision table.

Primary source for Student-t quantiles:
  Abramowitz, M., & Stegun, I. A. (1964), Handbook of Mathematical Functions,
  Table 26.7 (verified against scipy.stats.t.ppf within 1e-12).

MDE uses the central-t approximation:
  MDE_80 = (t_{0.975, df} + t_{0.80, df}) * sd / sqrt(B).

Zero global state, zero I/O, ValueError on invalid inputs (AGENTS.md §8.8).
"""

from __future__ import annotations

import math
import random
from dataclasses import dataclass
from typing import Literal

PredicateState = Literal["P", "F", "I"]
CellHealth = Literal["OK", "UNRUN", "INVALID_NULL"]
AblationOutcome = Literal[
    "UNRUN",
    "CANDIDATE_PR_ARM_C",
    "STOP_D",
    "PROCEED_D",
    "INTERMEDIATE",
]

VALID_PREDICATES: frozenset[str] = frozenset({"P", "F", "I"})
VALID_CELL_HEALTH: frozenset[str] = frozenset({"OK", "UNRUN", "INVALID_NULL"})

T_CRIT_95: dict[int, float] = {
    3: 3.182446305284263,   # B = 4 blocks
    4: 2.7764451051977987,  # B = 5 blocks
    5: 2.5705818366147395,  # B = 6 blocks
    7: 2.3646242510102993,  # B = 8 blocks
    9: 2.2621571627409915,  # B = 10 blocks
}
T_BETA_80: dict[int, float] = {
    3: 0.9784723120612789,
    4: 0.9409645936916808,
    5: 0.9195437801021242,
    7: 0.8960302579939821,
    9: 0.8834039095479928,
}


@dataclass(frozen=True)
class AblationDecision:
    """Result of evaluating the Campaign A (#84) decision truth table."""

    case_id: int
    outcome: AblationOutcome
    reason: str


def block_t_ci95(values: list[float]) -> tuple[float, float, float, float]:
    """Return (mean, ci_lo, ci_hi, sample_sd) for B paired block values."""
    n = len(values)
    df = n - 1
    if df not in T_CRIT_95:
        raise ValueError(f"unsupported df={df}; supported df: {sorted(T_CRIT_95)}")
    for v in values:
        if not math.isfinite(v):
            raise ValueError(f"non-finite value in block_t_ci95: {v}")
    mean = sum(values) / n
    sd = math.sqrt(sum((x - mean) ** 2 for x in values) / df)
    hw = T_CRIT_95[df] * (sd / math.sqrt(n))
    return mean, mean - hw, mean + hw, sd


def paired_diff_ci95(
    a_ratios: list[float], c_ratios: list[float]
) -> tuple[float, float, float, float]:
    """Paired block-level difference-of-ratios (a[b] - c[b]) 95% t-interval."""
    if len(a_ratios) != len(c_ratios):
        raise ValueError(
            f"block ratio length mismatch: {len(a_ratios)} vs {len(c_ratios)}"
        )
    return block_t_ci95([a - c for a, c in zip(a_ratios, c_ratios)])


def mde_paired_t_central(sd: float, n_blocks: int) -> tuple[float, float]:
    """Return (expected_ci95_half_width, mde_80pct_power) via central-t approx."""
    df = n_blocks - 1
    if not math.isfinite(sd) or sd < 0.0:
        raise ValueError(f"invalid sd={sd}")
    if df not in T_CRIT_95:
        raise ValueError(f"unsupported n_blocks={n_blocks}")
    se = sd / math.sqrt(n_blocks)
    return T_CRIT_95[df] * se, (T_CRIT_95[df] + T_BETA_80[df]) * se


def classify_lower_bound(ci_lo: float, ci_hi: float, threshold: float) -> PredicateState:
    """Single verdict rule (AGENTS.md §8.4) for a lower-bound threshold T.

    - 'P' iff unrounded ci_lo >= threshold
    - 'F' iff unrounded ci_hi < threshold
    - 'I' iff ci_lo < threshold <= ci_hi
    """
    if not (math.isfinite(ci_lo) and math.isfinite(ci_hi) and math.isfinite(threshold)):
        raise ValueError("non-finite CI or threshold")
    if ci_lo > ci_hi:
        raise ValueError(f"inverted CI: [{ci_lo}, {ci_hi}]")
    if ci_lo >= threshold:
        return "P"
    if ci_hi < threshold:
        return "F"
    return "I"


def check_null_equivalence(
    ci_lo: float, ci_hi: float, half_band: float = 0.04
) -> CellHealth:
    """Return 'OK' iff null CI lies entirely within [1 - half_band, 1 + half_band]."""
    if not (math.isfinite(ci_lo) and math.isfinite(ci_hi) and math.isfinite(half_band)):
        raise ValueError("non-finite null equivalence arguments")
    if half_band <= 0.0 or ci_lo > ci_hi:
        raise ValueError(f"invalid half_band={half_band} or CI=[{ci_lo}, {ci_hi}]")
    if ci_lo >= (1.0 - half_band) and ci_hi <= (1.0 + half_band):
        return "OK"
    return "INVALID_NULL"


def sim_null_invalid_rate(
    sd: float,
    n_blocks: int,
    half_band: float,
    trials: int = 40_000,
    seed: int = 42,
) -> float:
    """Fraction of true-null (mean=1.0) draws whose B-block t 95% CI exits
    [1 - half_band, 1 + half_band]."""
    df = n_blocks - 1
    if (
        not math.isfinite(sd)
        or sd < 0.0
        or not math.isfinite(half_band)
        or half_band <= 0.0
        or df not in T_CRIT_95
        or trials < 1
    ):
        raise ValueError("invalid simulation arguments")
    rng = random.Random(seed)
    t_crit = T_CRIT_95[df]
    inv = 0
    for _ in range(trials):
        xs = [1.0 + rng.gauss(0.0, sd) for _ in range(n_blocks)]
        m = sum(xs) / n_blocks
        s = math.sqrt(sum((x - m) ** 2 for x in xs) / df)
        hw = t_crit * s / math.sqrt(n_blocks)
        if (m - hw) < (1.0 - half_band) or (m + hw) > (1.0 + half_band):
            inv += 1
    return inv / trials


def decide_aof_ablation(
    *,
    rw_status: CellHealth,
    mix_status: CellHealth,
    invalid_null_cell_count: int,
    c_rw: PredicateState,
    c_mix: PredicateState,
    a_rw: PredicateState,
    a_mix: PredicateState,
    d_rw: PredicateState,
    d_mix: PredicateState,
) -> AblationDecision:
    """Evaluate the exhaustive Campaign A (#84) decision truth table.

    Predicates (each in {'P', 'F', 'I'} from unrounded 4-block t 95% bounds):
      - c_rw:  arm_c / main on rw50_p16_everysec vs 0.90
      - c_mix: arm_c / main on rw50_mix16_p16_everysec vs 0.85
      - a_rw:  arm_a / main on rw50_p16_everysec vs 0.90
      - a_mix: arm_a / main on rw50_mix16_p16_everysec vs 0.85
      - d_rw:  paired block diff (arm_a - arm_c) / main on rw50_p16_everysec vs +0.10
      - d_mix: paired block diff (arm_a - arm_c) / main on rw50_mix16_p16_everysec vs +0.10

    Case 3 requires a_rw != 'F' and a_mix != 'F' (never proceed to redesign D
    when the reply-path write(2) no-op arm clearly misses target on either workload).
    An INVALID_NULL campaign is never rerun without explicit owner approval.
    """
    if rw_status not in VALID_CELL_HEALTH or mix_status not in VALID_CELL_HEALTH:
        raise ValueError(f"invalid cell health: rw={rw_status}, mix={mix_status}")
    if invalid_null_cell_count < 0:
        raise ValueError(f"negative invalid_null_cell_count={invalid_null_cell_count}")
    for name, val in (
        ("c_rw", c_rw),
        ("c_mix", c_mix),
        ("a_rw", a_rw),
        ("a_mix", a_mix),
        ("d_rw", d_rw),
        ("d_mix", d_mix),
    ):
        if val not in VALID_PREDICATES:
            raise ValueError(f"invalid predicate {name}={val!r}")

    # Case 0: UNRUN / INVALID_NULL short-circuit (AGENTS.md §8.9).
    if rw_status != "OK" or mix_status != "OK" or invalid_null_cell_count >= 2:
        return AblationDecision(
            case_id=0,
            outcome="UNRUN",
            reason=(
                f"governing cell or null control invalid "
                f"(rw={rw_status}, mix={mix_status}, "
                f"invalid_null_cells={invalid_null_cell_count})"
            ),
        )

    # Case 1: arm_c clears both primary targets.
    if c_rw == "P" and c_mix == "P":
        return AblationDecision(
            case_id=1,
            outcome="CANDIDATE_PR_ARM_C",
            reason="arm_c cleared both rw50 (>=0.90) and mix (>=0.85) targets",
        )

    # Case 2: reply-path no-op misses target on both workloads.
    if a_rw == "F" and a_mix == "F":
        return AblationDecision(
            case_id=2,
            outcome="STOP_D",
            reason=(
                "arm_a missed target on both rw50 (<0.90) and mix (<0.85); "
                "reply-path write(2) is not the dominant bottleneck"
            ),
        )

    # Case 3: >=+10 pp reply-path write(2) headroom with ceiling proven on that
    # workload and neither workload's no-op ceiling clearly below target.
    if (
        a_rw != "F"
        and a_mix != "F"
        and (
            (d_rw == "P" and (a_rw == "P" or c_rw == "P"))
            or (d_mix == "P" and (a_mix == "P" or c_mix == "P"))
        )
    ):
        return AblationDecision(
            case_id=3,
            outcome="PROCEED_D",
            reason=(
                "reply-path write(2) headroom >=+0.10 on a target-clearing workload "
                "with neither workload's no-op ceiling clearly below target"
            ),
        )

    # Case 4: reply-path write(2) headroom is <+10 pp on both workloads.
    if d_rw == "F" and d_mix == "F":
        return AblationDecision(
            case_id=4,
            outcome="STOP_D",
            reason=(
                "reply-path write(2) headroom is <+0.10 on both rw50 and mix; "
                "D's other changes remain unmeasured"
            ),
        )

    # Case 5: remaining indeterminate or mixed-workload states -> escalate to owner.
    return AblationDecision(
        case_id=5,
        outcome="INTERMEDIATE",
        reason=(
            "remaining indeterminate or single-workload-ceiling-failure state; "
            "escalate to owner without post-hoc threshold edits or auto-rerun"
        ),
    )
