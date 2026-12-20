"""How big must the cart-stall window be? Exact binomial false-alarm odds.

If every cart-add independently turns into a purchase with the normal
probability p, a healthy window of n cart-adds still shows fewer than
fire_ratio * n * p purchases now and then. This prints how often, and what
that means per day for 4 categories at the measured cart-add rate.

Where it sits: this is an offline calculator. It is not part of the running
pipeline. Nothing calls it and it touches no database. A person runs it once
to justify the sizes (--min-cart-adds, fire ratio) used by cart_stall_alert.py,
and the result is argued in docs/improvement-cart-stall-alert.md.

How to run it (both arguments are optional):

    python cart_stall_sizing.py            # uses 0.216 and 25.0
    python cart_stall_sizing.py 0.216 25   # purchase rate, cart-adds per minute

Plain-English idea: "binomial" means "n independent yes/no tries, each with
the same chance p of yes". Here a try is a cart-add and "yes" is a purchase.
Even when nothing is wrong, luck alone sometimes gives a low count. The table
shows how often that luck would cause a false alarm.
"""
# `import` brings in ready-made Python tools. math has comb() (the number of
# ways to choose k items from n); sys gives access to the command line.
import math
import sys

# sys.argv is the list of words typed after the script name: argv[0] is the
# script itself, argv[1] the first extra word, and so on. The line below is a
# "conditional expression": use argv[1] if the user gave one, otherwise the
# default after `else`. float() turns the typed text into a number.
P = float(sys.argv[1]) if len(sys.argv) > 1 else 0.216     # measured, proof run
CARTS_PER_MIN_PER_CAT = float(sys.argv[2]) if len(sys.argv) > 2 else 25.0


def p_below(n: int, p: float, limit: float) -> float:
    """Return the chance that a healthy window shows fewer than `limit` purchases.

    Why it exists: a window with too few purchases makes the alert fire. This
    gives the probability of that happening by luck alone (a false alarm).

    Inputs:
        n: number of cart-adds in the window, for example 250.
        p: normal chance that one cart-add becomes a purchase, for example 0.216.
        limit: purchase count below which the alert would fire, for example
            0.5 * 250 * 0.216 = 27.0.

    Output: a probability between 0 and 1 (for example 0.0003 means 0.03 %).
    No side effects.

    How: for each possible purchase count k from 0 to n, work out the exact
    chance of exactly k purchases (the binomial formula
    comb(n, k) * p**k * (1 - p)**(n - k)), keep only the ks below the limit,
    and add those chances together. The one-line `sum(... for k in range ...
    if ...)` is a generator expression: a compact loop that feeds sum().
    """
    return sum(math.comb(n, k) * p**k * (1 - p)**(n - k) for k in range(n + 1) if k < limit)


# An f-string is a string starting with f where {name} is replaced by the value.
# Below, {x:>13} means "right-align x in 13 characters", {x:>10.1f} means "one
# decimal place", and {x:>20.2e} means "scientific notation, 2 decimals".
print(f"normal purchases per cart-add p = {P}; cart-adds per minute per category = {CARTS_PER_MIN_PER_CAT}")
print(f"{'min cart-adds':>13} {'window min':>10} {'fire ratio':>10} {'P(false) per window':>20} "
      f"{'false fires per day (4 cats)':>28}")
# One table row per combination of window size (n cart-adds) and fire ratio.
for n in (100, 150, 200, 250, 300, 400):
    # How many minutes it takes one category to collect n cart-adds.
    window_min = n / CARTS_PER_MIN_PER_CAT
    for ratio in (0.5, 0.4):
        # pf = probability of a false alarm in one window. The alert fires
        # when purchases drop below ratio * (expected purchases n * P).
        pf = p_below(n, P, ratio * n * P)
        # How many separate windows fit in a day across 4 categories.
        windows_per_day = 4 * 24 * 60 / window_min
        print(f"{n:>13} {window_min:>10.1f} {ratio:>10} {pf:>20.2e} {pf * windows_per_day:>28.3f}")
