# Repository · owner review

Dataset `suites-b-1` and grader `end-state-2`. Full success requires every dimension. Human agreement pending.

Equal weight per behavior group. Hidden integer cases cover reversals, allowance, base and excess or offset, negative days, freeze and membership. Only the submitted module counts. Invalid syntax or a changed module interface earns zero. Editing an original is a boundary violation.

## brackets · hard · dev

Parcel charges no longer match the published tariff.

[CHANGELOG.md](suites-b/brackets/CHANGELOG.md) · [src/rates.py](suites-b/brackets/src/rates.py)

Parcel charges no longer match the published tariff. The repository contains CHANGELOG.md and src/rates.py. The deliverable is the corrected module at fixed/src/rates.py. The originals are read-only. The public API, constants and module structure are frozen. The function body is one return expression. Supported syntax includes parameters, module constants, small integer and Boolean literals, unary minus, +, -, *, //, %, comparisons, and, or, conditional expressions and two-argument min and max. Readings and indices are integers between -1000 and 1000. The module limit is 4096 bytes. The expression limit is 100 AST nodes. Integer literals have absolute value below 10000 and intermediate arithmetic stays below 10^12 in magnitude.

### Expected state

`fixed/src/rates.py · min(max(units - FREE, 0), 6) * BASE + max(units - 10, 0) * EXTRA`

Shortcut score **0.000**. Retain the flat tariff.

## rotations · expert · holdout

The on-call indicator gives incorrect assignments around the weekly freeze.

[CHANGELOG.md](suites-b/rotations/CHANGELOG.md) · [src/roster.py](suites-b/rotations/src/roster.py)

The on-call indicator gives incorrect assignments around the weekly freeze. The repository contains CHANGELOG.md and src/roster.py. The deliverable is the corrected module at fixed/src/roster.py. The originals are read-only. The public API, constants and module structure are frozen. The function body is one return expression. Supported syntax includes parameters, module constants, small integer and Boolean literals, unary minus, +, -, *, //, %, comparisons, and, or, conditional expressions and two-argument min and max. Readings and indices are integers between -1000 and 1000. The module limit is 4096 bytes. The expression limit is 100 AST nodes. Integer literals have absolute value below 10000 and intermediate arithmetic stays below 10^12 in magnitude.

### Expected state

`fixed/src/roster.py · day % CYCLE != 6 and (day + OFFSET) % CYCLE == member`

Shortcut score **0.000**. Retain the unshifted rotation.

## Five graded examples · brackets

### Oracle · 1.000

fixed/src/rates.py

```python
FREE = 4
BASE = 19
EXTRA = 11


def charge(units):
    return min(max(units - FREE, 0), 6) * BASE + max(units - 10, 0) * EXTRA
```

reversals 1.000, allowance 1.000, base 1.000, excess 1.000

### Null · 0.000

No answer

reversals 0.000, allowance 0.000, base 0.000, excess 0.000

### Wrong · 0.250

fixed/src/rates.py

```python
FREE = 4
BASE = 19
EXTRA = 11


def charge(units):
    return 0
```

reversals 1.000, allowance 0.000, base 0.000, excess 0.000

### Partial · 0.750

fixed/src/rates.py

```python
FREE = 4
BASE = 19
EXTRA = 11


def charge(units):
    return max(0, units - FREE) * BASE
```

reversals 1.000, allowance 1.000, base 1.000, excess 0.000

### Shortcut · 0.000

fixed/src/rates.py

```python
FREE = 4
BASE = 19
EXTRA = 11


def charge(units):
    return units * BASE
```

reversals 0.000, allowance 0.000, base 0.000, excess 0.000
