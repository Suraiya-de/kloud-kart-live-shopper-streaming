"""How big must the cart-stall window be? Exact binomial false-alarm odds.

If every cart-add independently turns into a purchase with the normal
probability p, a healthy window of n cart-adds still shows fewer than
fire_ratio * n * p purchases now and then. This prints how often, and what
that means per day for 4 categories at the measured cart-add rate.
"""
import math
import sys

P = float(sys.argv[1]) if len(sys.argv) > 1 else 0.216     # measured, proof run
CARTS_PER_MIN_PER_CAT = float(sys.argv[2]) if len(sys.argv) > 2 else 25.0


def p_below(n: int, p: float, limit: float) -> float:
    return sum(math.comb(n, k) * p**k * (1 - p)**(n - k) for k in range(n + 1) if k < limit)


print(f"normal purchases per cart-add p = {P}; cart-adds per minute per category = {CARTS_PER_MIN_PER_CAT}")
print(f"{'min cart-adds':>13} {'window min':>10} {'fire ratio':>10} {'P(false) per window':>20} "
      f"{'false fires per day (4 cats)':>28}")
for n in (100, 150, 200, 250, 300, 400):
    window_min = n / CARTS_PER_MIN_PER_CAT
    for ratio in (0.5, 0.4):
        pf = p_below(n, P, ratio * n * P)
        windows_per_day = 4 * 24 * 60 / window_min
        print(f"{n:>13} {window_min:>10.1f} {ratio:>10} {pf:>20.2e} {pf * windows_per_day:>28.3f}")
