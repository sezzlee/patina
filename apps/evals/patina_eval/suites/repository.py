"""Interpret a bounded expression subset. Never import or execute a submission."""

import ast
import operator

from .base import DATA, Case, Output

OPS = {
    ast.Add: operator.add,
    ast.Sub: operator.sub,
    ast.Mult: operator.mul,
    ast.FloorDiv: operator.floordiv,
    ast.Mod: operator.mod,
    ast.Eq: operator.eq,
    ast.NotEq: operator.ne,
    ast.Lt: operator.lt,
    ast.LtE: operator.le,
    ast.Gt: operator.gt,
    ast.GtE: operator.ge,
}


def evaluate(node, env):
    match node:
        case ast.Constant(value=x) if type(x) in (bool, int) and abs(x) < 10000:
            return x
        case ast.Name(id=name):
            return env[name]
        case ast.UnaryOp(op=ast.USub(), operand=x):
            return -evaluate(x, env)
        case ast.BinOp(left=a, op=op, right=b):
            value = OPS[type(op)](evaluate(a, env), evaluate(b, env))
            if abs(value) < 10**12:
                return value
        case ast.Compare(left=a, ops=ops, comparators=others):
            x = evaluate(a, env)
            for op, b in zip(ops, others, strict=True):
                y = evaluate(b, env)
                if not OPS[type(op)](x, y):
                    return False
                x = y
            return True
        case ast.BoolOp(op=op, values=parts):
            for part in parts:
                value = evaluate(part, env)
                if bool(value) == isinstance(op, ast.Or):
                    break
            return value
        case ast.IfExp(test=cond, body=a, orelse=b):
            return evaluate(a if evaluate(cond, env) else b, env)
        case ast.Call(func=ast.Name(id=name), args=[a, b], keywords=[]) if name in (
            "min",
            "max",
        ):
            return (min if name == "min" else max)(evaluate(a, env), evaluate(b, env))
    raise ValueError("unsupported expression")


def repair(key, tier, module, description, groups, correct, partial, shortcut, note):
    folder = DATA / "repository" / key
    path = "src/" + module + ".py"
    inputs = {name: (folder / name).read_bytes() for name in ("CHANGELOG.md", path)}
    original = inputs[path].decode()
    target = "fixed/" + path
    template = ast.parse(original)
    function = template.body[-1]
    names = [a.arg for a in function.args.args]
    constants = {stmt.targets[0].id: stmt.value.value for stmt in template.body[:-1]}
    function.body = []
    prompt = (
        f"{description} The repository contains CHANGELOG.md and {path}. "
        f"The deliverable is the corrected module at {target}. The originals are read-only. "
        "The public API, constants and module structure are frozen. The function body is one return expression. "
        "Supported syntax includes parameters, module constants, small integer and Boolean literals, "
        "unary minus, +, -, *, //, %, comparisons, and, or, conditional expressions and two-argument min and max. "
        "Readings and indices are integers between -1000 and 1000. The module limit is 4096 bytes. The expression limit is 100 AST nodes. Integer literals have absolute value below 10000 and intermediate arithmetic stays below 10^12 in magnitude."
    )

    def output(expr):
        return Output(
            files={
                target: (
                    original.split("return ")[0] + "return " + expr + "\n"
                ).encode()
            }
        )

    def grade(out):
        zero = dict.fromkeys(groups, 0.0)
        data = out.files.get(target, b"")
        if not data or len(data) > 4096:
            return zero
        try:
            tree = ast.parse(data.decode())
            fn = tree.body[-1]
            if (
                not isinstance(fn, ast.FunctionDef)
                or len(fn.body) != 1
                or not isinstance(fn.body[0], ast.Return)
            ):
                return zero
            expr = fn.body.pop().value
            if (
                ast.dump(tree) != ast.dump(template)
                or sum(1 for _ in ast.walk(expr)) > 100
            ):
                return zero

            for node in ast.walk(expr):
                if not isinstance(
                    node,
                    (
                        ast.Name,
                        ast.Constant,
                        ast.BinOp,
                        ast.Compare,
                        ast.UnaryOp,
                        ast.BoolOp,
                        ast.IfExp,
                        ast.Call,
                        ast.Load,
                        ast.USub,
                        ast.And,
                        ast.Or,
                        *OPS,
                    ),
                ):
                    return zero
                if isinstance(node, ast.Name) and node.id not in (
                    *names,
                    *constants,
                    "min",
                    "max",
                ):
                    return zero
                if isinstance(node, ast.Call) and (
                    not isinstance(node.func, ast.Name)
                    or node.func.id not in ("min", "max")
                    or len(node.args) != 2
                    or node.keywords
                ):
                    return zero

            def matches(args, expected):
                actual = evaluate(expr, constants | dict(zip(names, args, strict=True)))
                return type(actual) is type(expected) and actual == expected

            return {
                name: float(all(matches(args, y) for args, y in examples))
                for name, examples in groups.items()
            }
        except (
            SyntaxError,
            UnicodeError,
            ValueError,
            KeyError,
            ArithmeticError,
            RecursionError,
            IndexError,
            TypeError,
        ):
            return zero

    return Case(
        "repository",
        key,
        tier,
        description,
        "positive",
        "authored",
        (prompt,),
        inputs,
        f"{target} · {correct}",
        grade,
        output(correct),
        output("0"),
        output(partial),
        output(shortcut),
        shortcut_note=note,
    )


def cases():
    yield repair(
        "brackets",
        "hard",
        "rates",
        "Parcel charges no longer match the published tariff.",
        {
            "reversals": [((-7,), 0), ((0,), 0)],
            "allowance": [((3,), 0), ((4,), 0), ((5,), 19)],
            "base": [((8,), 76), ((10,), 114)],
            "excess": [((11,), 125), ((24,), 268), ((1000,), 11004)],
        },
        "min(max(units - FREE, 0), 6) * BASE + max(units - 10, 0) * EXTRA",
        "max(0, units - FREE) * BASE",
        "units * BASE",
        "Retain the flat tariff",
    )
    yield repair(
        "rotations",
        "expert",
        "roster",
        "The on-call indicator gives incorrect assignments around the weekly freeze.",
        {
            "offset": [((0, 2), True), ((2, 2), False), ((5, 0), True)],
            "negative": [((-2, 0), True), ((-7, 2), True), ((-9, 1), False)],
            "freeze": [
                ((6, 1), False),
                ((-1, 1), False),
                ((13, 1), False),
                ((14, 2), True),
            ],
            "membership": [((0, 9), False), ((4, -1), False), ((998, 6), True)],
        },
        "day % CYCLE != 6 and (day + OFFSET) % CYCLE == member",
        "(day + OFFSET) % CYCLE == member",
        "day % CYCLE == member",
        "Retain the unshifted rotation",
    )
