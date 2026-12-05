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
RedesignDOutcome = Literal[
    "UNRUN",
    "PASS",
    "FAIL",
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


def _betacf(a: float, b: float, x: float) -> float:
    """Evaluate the continued fraction for the incomplete beta function.

    Primary source: Abramowitz & Stegun (1964), eq. 26.5.8 (modified Lentz's
    method). Pure function, no I/O, no global state.
    """
    max_iter = 200
    eps = 3.0e-15
    fpmin = 1.0e-300
    qab = a + b
    qap = a + 1.0
    qam = a - 1.0
    c = 1.0
    d = 1.0 - qab * x / qap
    if abs(d) < fpmin:
        d = fpmin
    d = 1.0 / d
    h = d
    for m in range(1, max_iter + 1):
        m2 = 2 * m
        aa = m * (b - m) * x / ((qam + m2) * (a + m2))
        d = 1.0 + aa * d
        if abs(d) < fpmin:
            d = fpmin
        c = 1.0 + aa / c
        if abs(c) < fpmin:
            c = fpmin
        d = 1.0 / d
        h *= d * c
        aa = -(a + m) * (qab + m) * x / ((a + m2) * (qap + m2))
        d = 1.0 + aa * d
        if abs(d) < fpmin:
            d = fpmin
        c = 1.0 + aa / c
        if abs(c) < fpmin:
            c = fpmin
        d = 1.0 / d
        delta = d * c
        h *= delta
        if abs(delta - 1.0) < eps:
            break
    return h


def _reg_inc_beta(a: float, b: float, x: float) -> float:
    """Regularized incomplete beta function I_x(a, b)."""
    if x <= 0.0:
        return 0.0
    if x >= 1.0:
        return 1.0
    bt = math.exp(
        math.lgamma(a + b)
        - math.lgamma(a)
        - math.lgamma(b)
        + a * math.log(x)
        + b * math.log(1.0 - x)
    )
    if x < (a + 1.0) / (a + b + 2.0):
        return bt * _betacf(a, b, x) / a
    return 1.0 - bt * _betacf(b, a, 1.0 - x) / b


def t_crit_95(df: int) -> float:
    """Return the two-sided 95% Student-t quantile t_{0.975, df} for any df >= 1.

    Solves the exact two-tailed Student-t area I_{df / (df + t^2)}(df/2, 1/2) = 0.05
    (Abramowitz & Stegun 1964, eq. 26.7.1 & Table 26.7) by monotone bisection.
    """
    if isinstance(df, bool) or not isinstance(df, int) or df < 1:
        raise ValueError(f"df must be an integer >= 1, got {df!r}")
    lo, hi = 0.0, 20.0
    while _reg_inc_beta(df / 2.0, 0.5, df / (df + hi * hi)) > 0.05:
        hi *= 2.0
    for _ in range(100):
        mid = 0.5 * (lo + hi)
        if _reg_inc_beta(df / 2.0, 0.5, df / (df + mid * mid)) > 0.05:
            lo = mid
        else:
            hi = mid
    return 0.5 * (lo + hi)


def max_sd_for_half_width(n_blocks: int, half_width: float) -> float:
    """Return the maximum sample block-ratio SD s such that a centered B-block
    95% paired-t CI has half-width <= half_width:
      t_{0.975, B - 1} * s / sqrt(B) <= half_width  =>  s <= half_width * sqrt(B) / t_{0.975, B - 1}.
    """
    if isinstance(n_blocks, bool) or not isinstance(n_blocks, int) or n_blocks < 2:
        raise ValueError(f"n_blocks must be an integer >= 2, got {n_blocks!r}")
    if not math.isfinite(half_width) or half_width <= 0.0:
        raise ValueError(f"half_width must be finite and > 0, got {half_width!r}")
    return half_width * math.sqrt(n_blocks) / t_crit_95(n_blocks - 1)


def blocks_needed_for_half_width(
    sd: float, half_width: float, max_blocks: int = 10_000
) -> int:
    """Return the smallest integer B >= 2 such that a B-block 95% paired-t CI
    at sample standard deviation `sd` has half-width <= half_width:
      t_{0.975, B - 1} * sd / sqrt(B) <= half_width.

    When sd == 0.0, returns 2 (minimum blocks for df >= 1).
    """
    if not math.isfinite(sd) or sd < 0.0:
        raise ValueError(f"sd must be finite and >= 0, got {sd!r}")
    if not math.isfinite(half_width) or half_width <= 0.0:
        raise ValueError(f"half_width must be finite and > 0, got {half_width!r}")
    if isinstance(max_blocks, bool) or not isinstance(max_blocks, int) or max_blocks < 2:
        raise ValueError(f"max_blocks must be an integer >= 2, got {max_blocks!r}")
    if sd == 0.0:
        return 2
    for n_blocks in range(2, max_blocks + 1):
        hw = t_crit_95(n_blocks - 1) * sd / math.sqrt(n_blocks)
        if hw <= half_width:
            return n_blocks
    raise ValueError(
        f"required blocks exceed max_blocks={max_blocks} for sd={sd}, half_width={half_width}"
    )


V2_ARMS: tuple[str, ...] = ("main", "main_null", "arm_a", "arm_b", "arm_c")
_V2_BASE_STRIDE2: tuple[int, ...] = (0, 2, 4, 1, 3)
_V2_BASE_STRIDE1: tuple[int, ...] = (0, 1, 2, 3, 4)


def aof_ablation_v2_arm_order(block: int, cell_idx: int) -> tuple[str, ...]:
    """Return the deterministic 5-arm execution order for (block, cell_idx) in
    Campaign A (#84) v2 cell-major interleaving (B = 8 blocks, 6 cells).

    - Blocks 0..4 use cyclic shifts of stride-2 base (0, 2, 4, 1, 3) with
      shift = (block + cell_idx) % 5 (each arm appears once in every position).
    - Blocks 5..7 use cyclic shifts of stride-1 base (0, 1, 2, 3, 4) with
      shift = ((block - 5) + cell_idx) % 5 (each arm hits 3 distinct positions).

    Across 8 blocks per cell, every arm appears in every position 1 or 2 times;
    across all 48 (block, cell) slots, every arm appears in every position 9 or
    10 times, and |pos(main_null) - pos(main)| matches |pos(arm_c) - pos(main)|
    with counts {1: 14, 2: 18, 3: 12, 4: 4}.
    """
    if isinstance(block, bool) or not isinstance(block, int) or not (0 <= block < 8):
        raise ValueError(f"block must be an integer in 0..7, got {block!r}")
    if (
        isinstance(cell_idx, bool)
        or not isinstance(cell_idx, int)
        or not (0 <= cell_idx < 6)
    ):
        raise ValueError(f"cell_idx must be an integer in 0..5, got {cell_idx!r}")
    if block < 5:
        base = _V2_BASE_STRIDE2
        shift = (block + cell_idx) % 5
    else:
        base = _V2_BASE_STRIDE1
        shift = ((block - 5) + cell_idx) % 5
    return tuple(V2_ARMS[base[(i + shift) % 5]] for i in range(5))


def replicate_noise_ratio_sd(within_block_cv: float, reps_per_block: int) -> float:
    """Return the delta-method paired block-ratio SD floor from within-block
    replicate noise alone:
      sd_floor = within_block_cv * sqrt(2 / reps_per_block).

    Each arm's block mean over r replicates has relative SE cv / sqrt(r), so
    the ratio of two independent block means has relative SD sqrt(2) * cv / sqrt(r).
    """
    if not math.isfinite(within_block_cv) or within_block_cv < 0.0:
        raise ValueError(
            f"within_block_cv must be finite and >= 0, got {within_block_cv!r}"
        )
    if (
        isinstance(reps_per_block, bool)
        or not isinstance(reps_per_block, int)
        or reps_per_block < 1
    ):
        raise ValueError(
            f"reps_per_block must be an integer >= 1, got {reps_per_block!r}"
        )
    return within_block_cv * math.sqrt(2.0 / reps_per_block)


def residual_drift_headroom_sd(target_sd: float, floor_sd: float) -> float:
    """Return the remaining orthogonal inter-arm drift SD budget under a total
    paired-SD target:
      sd_drift = sqrt(max(0, target_sd^2 - floor_sd^2)).
    """
    if not math.isfinite(target_sd) or target_sd < 0.0:
        raise ValueError(f"target_sd must be finite and >= 0, got {target_sd!r}")
    if not math.isfinite(floor_sd) or floor_sd < 0.0:
        raise ValueError(f"floor_sd must be finite and >= 0, got {floor_sd!r}")
    rem = target_sd * target_sd - floor_sd * floor_sd
    return math.sqrt(rem) if rem > 0.0 else 0.0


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


# ---------------------------------------------------------------------------
# Redesign D (#139 / #84): Step 0 math-first bounds, sensitivity table,
# 3-arm cell-major schedule, and exhaustive 27-state decision table.
# ---------------------------------------------------------------------------

REDESIGN_D_ARMS: tuple[str, ...] = ("main", "main_null", "redesign_d")
_REDESIGN_D_PERMS: tuple[tuple[str, ...], ...] = (
    ("main", "main_null", "redesign_d"),
    ("main", "redesign_d", "main_null"),
    ("main_null", "main", "redesign_d"),
    ("main_null", "redesign_d", "main"),
    ("redesign_d", "main", "main_null"),
    ("redesign_d", "main_null", "main"),
)


@dataclass(frozen=True)
class RedesignDSensitivityRow:
    """One grid point of the Redesign D serialized-write(2) sensitivity table.

    ``write_syscall_us`` and ``coalesced_batches_per_write`` are unmeasured
    empirical residuals; ``clears_target`` records only whether the necessary
    single-server service-rate ceiling clears ``target_ratio``, NOT a PASS prior.
    """

    write_syscall_us: float
    coalesced_batches_per_write: float
    throughput_cap_qps: float
    ratio_cap: float
    syscalls_per_sec_at_target: float
    clears_target: bool


@dataclass(frozen=True)
class RedesignDDecision:
    """Deterministic decision outcome for the Redesign D (#139 / #84) campaign."""

    case_id: int
    outcome: RedesignDOutcome
    reason: str


def _validate_positive_finite(name: str, value: float) -> None:
    if not math.isfinite(value) or value <= 0.0:
        raise ValueError(f"{name} must be finite and > 0, got {value}")


def serialized_write_throughput_cap(
    ops_per_write: float,
    write_syscall_us: float,
) -> float:
    """Single-server utilization/saturation throughput limit (ops/s) of a
    serialized ``write(2)`` lock.

    If a single serialized ``io_mutex`` executes one ``write(2)`` taking service
    time ``S = write_syscall_us * 1e-6`` seconds per ``ops_per_write``
    operations, the single-server utilization/saturation limit
    (``rho = lambda * S <= 1``, i.e. ``lambda <= 1 / S``) yields:
        lambda_max = ops_per_write / (write_syscall_us * 1e-6).

    Primary source:
      - Kleinrock, L. (1975), Queueing Systems, Vol. I: Theory, Chapter 1
        (single-server utilization/saturation limit rho = lambda / mu <= 1).

    This is a necessary upper bound on throughput, not a prediction:
    ``write_syscall_us`` and ``ops_per_write`` are unmeasured empirical residuals.
    """
    _validate_positive_finite("ops_per_write", ops_per_write)
    _validate_positive_finite("write_syscall_us", write_syscall_us)
    return ops_per_write / (write_syscall_us * 1e-6)


def coalesced_syscall_rate(
    qps: float,
    ops_per_batch: float,
    coalesced_batches_per_write: float,
) -> float:
    """Expected ``write(2)`` syscall rate (syscalls/s) under batch coalescing.

    When each flushing batch corresponds to ``ops_per_batch`` client operations
    and leader-follower group commit coalesces ``coalesced_batches_per_write``
    batches per ``write(2)``, the syscall rate is:
        r_write = qps / (ops_per_batch * coalesced_batches_per_write).

    Relative to uncoalesced per-batch flushing (``coalesced_batches_per_write = 1``),
    syscall rate decreases by the exact factor ``coalesced_batches_per_write``.
    """
    _validate_positive_finite("qps", qps)
    _validate_positive_finite("ops_per_batch", ops_per_batch)
    _validate_positive_finite(
        "coalesced_batches_per_write", coalesced_batches_per_write
    )
    return qps / (ops_per_batch * coalesced_batches_per_write)


def min_coalescing_for_target(
    base_qps: float,
    target_ratio: float,
    ops_per_batch: float,
    write_syscall_us: float,
) -> float:
    """Algebraic coalescing ratio ``k_raw`` needed for the serialized
    ``io_mutex`` saturation limit to clear ``target_ratio * base_qps``.

    Derived directly from ``serialized_write_throughput_cap(ops_per_batch * k,
    write_syscall_us) >= target_ratio * base_qps`` (Kleinrock 1975, Chapter 1):
        k_raw = (target_ratio * base_qps * write_syscall_us * 1e-6) / ops_per_batch.

    Note: ``k_raw < 1`` is not a physical coalescing factor (at most one
    ``write(2)`` occurs per batch). Use ``required_coalescing_for_target`` for
    the physically clamped ``max(1.0, k_raw)`` factor and human-readable label.
    Necessary condition only; clearing it does not guarantee PASS because
    ``buf_mutex`` contention, queueing delay, and ``fdatasync`` are excluded.
    """
    _validate_positive_finite("base_qps", base_qps)
    _validate_positive_finite("target_ratio", target_ratio)
    _validate_positive_finite("ops_per_batch", ops_per_batch)
    _validate_positive_finite("write_syscall_us", write_syscall_us)
    return (target_ratio * base_qps * write_syscall_us * 1e-6) / ops_per_batch


def required_coalescing_for_target(
    base_qps: float,
    target_ratio: float,
    ops_per_batch: float,
    write_syscall_us: float,
) -> tuple[float, str]:
    """Physically clamped minimum coalescing factor ``(k_eff, label)`` for
    ``serialized_write_throughput_cap >= target_ratio * base_qps``.

    Because at most one ``write(2)`` occurs per batch, any algebraic ratio
    ``k_raw <= 1.0`` is clamped to ``k_eff = 1.0`` and labeled
    ``"clears with no coalescing (k = 1)"``.
    """
    k_raw = min_coalescing_for_target(
        base_qps, target_ratio, ops_per_batch, write_syscall_us
    )
    if k_raw <= 1.0:
        return (1.0, "clears with no coalescing (k = 1)")
    return (k_raw, f"{k_raw:.3f}")


def max_write_us_for_target(
    base_qps: float,
    target_ratio: float,
    ops_per_batch: float,
    coalesced_batches_per_write: float,
) -> float:
    """Maximum per-``write(2)`` latency (us) at coalescing factor ``k`` for the
    serialized ``io_mutex`` saturation limit to clear ``target_ratio * base_qps``.

    Inverse of ``min_coalescing_for_target`` (Kleinrock 1975, Chapter 1):
        max_us = (ops_per_batch * coalesced_batches_per_write)
                 / (target_ratio * base_qps) * 1e6.
    """
    _validate_positive_finite("base_qps", base_qps)
    _validate_positive_finite("target_ratio", target_ratio)
    _validate_positive_finite("ops_per_batch", ops_per_batch)
    _validate_positive_finite(
        "coalesced_batches_per_write", coalesced_batches_per_write
    )
    return (
        (ops_per_batch * coalesced_batches_per_write)
        / (target_ratio * base_qps)
        * 1e6
    )


def redesign_d_sensitivity_table(
    *,
    base_qps: float,
    target_ratio: float,
    ops_per_batch: float,
    write_syscall_us_grid: list[float],
    coalescing_grid: list[float],
    non_io_ratio_cap: float = 1.0,
) -> list[RedesignDSensitivityRow]:
    """Compute a sensitivity grid over unmeasured empirical residuals
    ``(write_syscall_us, coalesced_batches_per_write)`` for Redesign D.

    For each grid pair, computes the serialized ``io_mutex`` saturation limit
    ``serialized_write_throughput_cap(ops_per_batch * k, write_syscall_us)``
    (Kleinrock 1975, Chapter 1), caps the resulting ratio against
    ``non_io_ratio_cap``, and flags whether ``ratio_cap >= target_ratio``.

    Does NOT invert Amdahl's law from a single ratio and does NOT imply a PASS
    prior: both grid axes remain unmeasured empirical residuals until timed.
    """
    _validate_positive_finite("base_qps", base_qps)
    _validate_positive_finite("target_ratio", target_ratio)
    _validate_positive_finite("ops_per_batch", ops_per_batch)
    _validate_positive_finite("non_io_ratio_cap", non_io_ratio_cap)
    if not write_syscall_us_grid or not coalescing_grid:
        raise ValueError("write_syscall_us_grid and coalescing_grid must be non-empty")

    rows: list[RedesignDSensitivityRow] = []
    target_qps = target_ratio * base_qps
    for write_us in write_syscall_us_grid:
        for k in coalescing_grid:
            cap_qps = serialized_write_throughput_cap(ops_per_batch * k, write_us)
            ratio_cap = min(non_io_ratio_cap, cap_qps / base_qps)
            syscalls_s = coalesced_syscall_rate(target_qps, ops_per_batch, k)
            rows.append(
                RedesignDSensitivityRow(
                    write_syscall_us=write_us,
                    coalesced_batches_per_write=k,
                    throughput_cap_qps=cap_qps,
                    ratio_cap=ratio_cap,
                    syscalls_per_sec_at_target=syscalls_s,
                    clears_target=(ratio_cap >= target_ratio),
                )
            )
    return rows


def redesign_d_arm_order(block: int, cell_idx: int) -> tuple[str, ...]:
    """Return the deterministic 3-arm execution order for Redesign D cell-major
    interleaving at ``(block, cell_idx)`` with ``B = 8`` blocks and ``6`` cells.

    Cycles across all ``3! = 6`` permutations of ``("main", "main_null",
    "redesign_d")`` via ``(block + cell_idx) % 6``. Across all 48 ``(block,
    cell)`` slots:
      - Every arm occupies each of the 3 positions exactly 16/48 times.
      - ``|pos(main_null) - pos(main)|`` has distribution ``{1: 32, 2: 16}``,
        identical to ``|pos(redesign_d) - pos(main)|``.
      - ``main`` precedes ``main_null`` in 24/48 slots and ``redesign_d`` in
        24/48 slots.
    """
    if block < 0 or block >= 8:
        raise ValueError(f"block must be in 0..7, got {block}")
    if cell_idx < 0 or cell_idx >= 6:
        raise ValueError(f"cell_idx must be in 0..5, got {cell_idx}")
    return _REDESIGN_D_PERMS[(block + cell_idx) % len(_REDESIGN_D_PERMS)]


def decide_redesign_d(
    *,
    sigkill_gate_passed: bool,
    rw_everysec_status: CellHealth,
    mix_everysec_status: CellHealth,
    rw_no_status: CellHealth,
    invalid_null_cell_count: int,
    g_rw_everysec: PredicateState,
    g_mix_everysec: PredicateState,
    g_rw_no: PredicateState,
) -> RedesignDDecision:
    """Evaluate the exhaustive Redesign D (#139 / #84) decision truth table.

    Hard gates (each in {'P', 'F', 'I'} from unrounded 8-block t 95% bounds):
      - g_rw_everysec:  redesign_d / main on rw50_p16_everysec vs 0.90
      - g_mix_everysec: redesign_d / main on rw50_mix16_p16_everysec vs 0.85
      - g_rw_no:        redesign_d / main on rw50_p16_no vs 0.90 (no fdatasync)

    Case 0 short-circuits to UNRUN if the pre-timing SIGKILL correctness gate
    failed, any of the 3 governing cells is not OK, or >= 2 cells have
    INVALID_NULL. Over the 3^3 = 27 valid predicate states:
      - Case 1 (PASS):         all 3 hard gates are P (1 state).
      - Case 2 (FAIL):         any hard gate is F (19 states).
      - Case 3 (INTERMEDIATE): no F, at least one I (7 states).
    """
    if not isinstance(sigkill_gate_passed, bool):
        raise ValueError(
            f"sigkill_gate_passed must be bool, got {type(sigkill_gate_passed).__name__}"
        )
    for name, st in (
        ("rw_everysec_status", rw_everysec_status),
        ("mix_everysec_status", mix_everysec_status),
        ("rw_no_status", rw_no_status),
    ):
        if st not in VALID_CELL_HEALTH:
            raise ValueError(f"invalid cell health {name}={st!r}")
    if invalid_null_cell_count < 0:
        raise ValueError(f"negative invalid_null_cell_count={invalid_null_cell_count}")
    for name, val in (
        ("g_rw_everysec", g_rw_everysec),
        ("g_mix_everysec", g_mix_everysec),
        ("g_rw_no", g_rw_no),
    ):
        if val not in VALID_PREDICATES:
            raise ValueError(f"invalid predicate {name}={val!r}")

    # Case 0: fail-closed UNRUN on SIGKILL gate failure, invalid governing cell,
    # or >= 2 INVALID_NULL cells (AGENTS.md §8.1, §8.9).
    if (
        not sigkill_gate_passed
        or rw_everysec_status != "OK"
        or mix_everysec_status != "OK"
        or rw_no_status != "OK"
        or invalid_null_cell_count >= 2
    ):
        return RedesignDDecision(
            case_id=0,
            outcome="UNRUN",
            reason=(
                f"pre-timing SIGKILL gate or governing cell/null control invalid "
                f"(sigkill_ok={sigkill_gate_passed}, rw_everysec={rw_everysec_status}, "
                f"mix_everysec={mix_everysec_status}, rw_no={rw_no_status}, "
                f"invalid_null_cells={invalid_null_cell_count})"
            ),
        )

    # Case 1: all three hard gates clear their floors (CI lower bound >= floor).
    if g_rw_everysec == "P" and g_mix_everysec == "P" and g_rw_no == "P":
        return RedesignDDecision(
            case_id=1,
            outcome="PASS",
            reason=(
                "redesign_d cleared all three hard gates "
                "(rw50_p16_everysec >= 0.90, rw50_mix16_p16_everysec >= 0.85, "
                "rw50_p16_no >= 0.90) with SIGKILL gate passed"
            ),
        )

    # Case 2: at least one hard gate's CI upper bound is strictly below floor.
    if g_rw_everysec == "F" or g_mix_everysec == "F" or g_rw_no == "F":
        return RedesignDDecision(
            case_id=2,
            outcome="FAIL",
            reason=(
                f"redesign_d failed at least one hard gate "
                f"(rw_everysec={g_rw_everysec}, mix_everysec={g_mix_everysec}, "
                f"rw_no={g_rw_no})"
            ),
        )

    # Case 3: no gate failed, at least one straddles its floor -> escalate.
    return RedesignDDecision(
        case_id=3,
        outcome="INTERMEDIATE",
        reason=(
            f"no hard gate failed but at least one straddles its floor "
            f"(rw_everysec={g_rw_everysec}, mix_everysec={g_mix_everysec}, "
            f"rw_no={g_rw_no}); escalate without post-hoc edits or auto-rerun"
        ),
    )


def render_redesign_d_sensitivity_markdown(bench_data: dict[str, object]) -> str:
    """Render the Step 0 Redesign D sensitivity table from a parsed v2 bench JSON.

    Reads ``cells.<cell>.qps_mean.main`` directly from the committed
    ``results/phase4/aof_ablation_v2/aof_ablation_v2_bench.json`` payload (zero
    I/O in this function). Op-count basis for ``ops_per_batch`` (total client
    ops per flushing writer batch):
      - ``rw50_p16_everysec`` and ``rw50_p16_no``: all 32 connections execute
        50/50 ``P = 16`` pipelines, so ``ops_per_batch = 16``.
      - ``rw50_mix16_p16_everysec``: 16 of 32 connections are read-only (never
        flushing AOF) and 16 execute 50/50 ``P = 16`` pipelines; under balanced
        reader/writer throughput, ``ops_per_batch = 32`` total ops per flushing
        writer batch (conservative ``ops_per_batch = 16`` would halve ``max_write_us``
        and double ``k_min``).
    """
    cells_obj = bench_data.get("cells")
    if not isinstance(cells_obj, dict):
        raise ValueError("bench_data missing 'cells' dict")

    specs: tuple[tuple[str, float, float, str], ...] = (
        ("rw50_p16_everysec", 0.90, 16.0, "16 (32 writer conns, P=16)"),
        ("rw50_p16_no", 0.90, 16.0, "16 (32 writer conns, P=16)"),
        (
            "rw50_mix16_p16_everysec",
            0.85,
            32.0,
            "32 (16 reader + 16 writer conns, P=16)",
        ),
    )

    lines: list[str] = [
        "| Hard-Gate Cell | V2 `main` `qps_mean` `(measured: c7a.4xlarge, f7cbd5d)` | `ops_per_batch` Basis | Ratio `(target)` | Required Coalescing @ `write_us = 10 / 20 / 30 us` `(projected)` | `max_write_us` @ `k = 1 / 2 / 4` `(projected)` |",
        "| :--- | :---: | :--- | :---: | :--- | :---: |",
    ]

    for cell, target, ops_per_batch, basis in specs:
        cell_entry = cells_obj.get(cell)
        if not isinstance(cell_entry, dict):
            raise ValueError(f"bench_data missing cell {cell!r}")
        qps_mean = cell_entry.get("qps_mean")
        if not isinstance(qps_mean, dict) or not isinstance(qps_mean.get("main"), (int, float)):
            raise ValueError(f"bench_data missing numeric qps_mean.main for {cell!r}")
        base_qps = float(qps_mean["main"])

        k_labels = [
            required_coalescing_for_target(base_qps, target, ops_per_batch, w_us)[1]
            for w_us in (10.0, 20.0, 30.0)
        ]
        max_us_vals = [
            f"{max_write_us_for_target(base_qps, target, ops_per_batch, k):.3f}"
            for k in (1.0, 2.0, 4.0)
        ]
        lines.append(
            f"| `{cell}` | `{base_qps:,.1f}` QPS | {basis} | `{target:.2f}` "
            f"| {k_labels[0]} / {k_labels[1]} / {k_labels[2]} "
            f"| `{max_us_vals[0]}` / `{max_us_vals[1]}` / `{max_us_vals[2]} us` |"
        )
    return "\n".join(lines)


if __name__ == "__main__":
    import json
    import pathlib
    import sys

    bench_path = (
        pathlib.Path(sys.argv[1])
        if len(sys.argv) > 1
        else pathlib.Path("results/phase4/aof_ablation_v2/aof_ablation_v2_bench.json")
    )
    payload = json.loads(bench_path.read_text(encoding="utf-8"))
    print(render_redesign_d_sensitivity_markdown(payload))
