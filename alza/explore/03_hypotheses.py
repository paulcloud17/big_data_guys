"""Test hypotheses H1-H4 about December demand.

Backtests on Dec 2013-2015 plus the validation month Dec 2016.
"""

import numpy as np
import pandas as pd

pd.set_option("display.width", 170)
pd.set_option("display.max_columns", 20)
tr = pd.read_parquet("data/Product_Demand_Train_Test_All").dropna(subset=["Date"])
va = pd.read_parquet("data/Product_Demand_Validation_All")
tr["Date"] = pd.to_datetime(tr["Date"])
tr["Y"] = tr.Date.dt.year
tr["M"] = tr.Date.dt.month
cat_of = tr.groupby("Product_Code").Product_Category.first()
W = (
    tr.groupby(["Product_Code", "Y", "M"]).Demand.sum().unstack(["Y", "M"]).fillna(0)
)  # product x (Y,M), 0 = no sales
W[(2016, 12)] = va.set_index("Product_Code").Demand.reindex(W.index).fillna(0)
W = W.sort_index(axis=1)
tot = W.sum()
YEARS = [2013, 2014, 2015, 2016]


def truth(y):
    s = W[(y, 12)]
    return s[s > 0]  # like validation: only products that sold in Dec


def err(t, p):
    p = p.reindex(t.index).fillna(0).clip(lower=0)
    e = t - p
    return dict(RMSE=np.sqrt((e**2).mean()), MAE=e.abs().mean())


def table(rules):
    res = {(k, y): err(truth(y), f(y)) for k, f in rules.items() for y in YEARS}
    df = pd.DataFrame(res).T.unstack()
    rm = df["RMSE"]
    rm["mean_rank"] = rm.rank().mean(axis=1)
    return (df["RMSE"] / 1e3).round(1), (df["MAE"] / 1e3).round(1)


def lvl(y):
    return W[[(y, m) for m in range(1, 11)]].mean(
        axis=1
    )  # product level Jan-Oct (known at end of Oct)


def dec_over_janoct(s_dec, s_lvl):
    return s_dec / s_lvl.replace(0, np.nan)


print("=" * 30, "H1: market-wide vs category vs product-own seasonality", "=" * 30)


def g(y):
    return (
        tot[(y - 1, 12)] / tot[[(y - 1, m) for m in range(1, 11)]].mean()
    )  # last year's global uplift


def cat_f(y):
    c = W.groupby(cat_of)
    num = c.apply(lambda d: d[(y - 1, 12)].sum())
    den = c.apply(lambda d: d[[(y - 1, m) for m in range(1, 11)]].sum().sum() / 10)
    return cat_of.map(num / den)


def own(y):
    return dec_over_janoct(W[(y - 1, 12)], lvl(y - 1))


def shrunk(y, k=0.2):  # mostly global, a little own
    o = np.log(own(y)).replace([np.inf, -np.inf], np.nan)
    gg = np.log(g(y))
    return np.exp(gg + k * (o - gg).fillna(0))


rules = {
    "level x GLOBAL factor": lambda y: lvl(y) * g(y),
    "level x CATEGORY factor": lambda y: lvl(y) * cat_f(y),
    "level x PRODUCT-OWN factor": lambda y: lvl(y) * own(y).fillna(g(y)),
    "level x 80/20 global/own": lambda y: lvl(y) * shrunk(y),
    "copy last December": lambda y: W[(y - 1, 12)],
}
r, m = table(rules)
print("RMSE (thousands) by target December\n", r)
print("MAE (thousands)\n", m)
print("global factor used each year:", {y: round(g(y), 2) for y in YEARS})

print("\n" + "=" * 30, "H2: forecast at end of October vs end of November", "=" * 30)


def ratio(y, a):
    return tot[(y - 1, 12)] / tot[(y - 1, a)]


rules2 = {
    "OCT x last yr Dec/Oct": lambda y: W[(y, 10)] * ratio(y, 10),
    "NOV x last yr Dec/Nov": lambda y: W[(y, 11)] * ratio(y, 11),
    "SEP+OCT avg x last yr ratio": lambda y: (
        W[[(y, 9), (y, 10)]].mean(axis=1) * tot[(y - 1, 12)] / tot[[(y - 1, 9), (y - 1, 10)]].mean()
    ),
    "OCT+NOV avg x last yr ratio": lambda y: (
        W[[(y, 10), (y, 11)]].mean(axis=1)
        * tot[(y - 1, 12)]
        / tot[[(y - 1, 10), (y - 1, 11)]].mean()
    ),
    "Jan-Oct level x global": lambda y: lvl(y) * g(y),
    "copy Nov": lambda y: W[(y, 11)],
}
r, m = table(rules2)
print("RMSE (thousands)\n", r)
print("MAE (thousands)\n", m)

print("\n" + "=" * 30, "H3: is 2016 different? (weak Oct, strong Nov)", "=" * 30)
days = tr.groupby(["Y", "M"]).Date.nunique().unstack()
busd = (
    {
        (y, mo): int(
            np.is_busday(
                pd.date_range(f"{y}-{mo:02d}-01", periods=1, freq="MS")
                .union(pd.date_range(f"{y}-{mo:02d}-01", f"{y}-{mo:02d}-01", freq="D"))
                .values.astype("datetime64[D]")
            ).sum()
        )
        for y in [0]
        for mo in [0]
    }
    if False
    else None
)
print("distinct dates with data, Sep/Oct/Nov:\n", days[[9, 10, 11]])
bd = pd.DataFrame(
    {
        mo: {
            y: int(
                np.is_busday(
                    pd.date_range(
                        f"{y}-{mo:02d}-01", periods=pd.Period(f"{y}-{mo:02d}").days_in_month
                    ).values.astype("datetime64[D]")
                ).sum()
            )
            for y in range(2012, 2017)
        }
        for mo in [9, 10, 11]
    }
)
print("weekdays (Mon-Fri) per month:\n", bd)
dly = tr.groupby(["Y", "M"]).Demand.sum().unstack()[[9, 10, 11]] / days[[9, 10, 11]] / 1e6
print("demand per active day (millions):\n", dly.round(2))
sh = pd.DataFrame(
    {
        y: {
            "Oct/Sep": tot[(y, 10)] / tot[(y, 9)],
            "Nov/Oct": tot[(y, 11)] / tot[(y, 10)],
            "share products Oct<Sep": (W[(y, 10)] < W[(y, 9)]).mean(),
            "share products Nov>Oct": (W[(y, 11)] > W[(y, 10)]).mean(),
        }
        for y in range(2012, 2017)
    }
).T
print(sh.round(2))
oct_gap = (W[(2015, 10)] - W[(2016, 10)]).sort_values(ascending=False)
print(
    "Oct 2015 -> Oct 2016 drop: total",
    round(oct_gap.sum() / 1e6, 2),
    "M; top 10 products explain",
    round(oct_gap.head(10).sum() / oct_gap.sum(), 2),
    "of it",
)
top = oct_gap.head(5).index
print(
    "top-5 Oct droppers, monthly demand Aug-Dec 2016 (thousands):\n",
    (W.loc[top, [(2016, m) for m in range(8, 13)]] / 1e3).round(0),
)
dd = tr[(tr.Y == 2016) & (tr.M.isin([10, 11]))].groupby("Date").Demand.sum() / 1e6
print("Oct-Nov 2016 weekly totals (millions):\n", dd.resample("W").sum().round(2).to_dict())

print("\n" + "=" * 30, "H4: is Dec 2015 a good stand-in for Dec 2016?", "=" * 30)
allr = {**rules, **rules2}
res = pd.DataFrame({k: {y: err(truth(y), f(y))["RMSE"] for y in YEARS} for k, f in allr.items()}).T
rk = res.rank()
print("rank of each rule (1 = best RMSE)\n", rk.astype(int))
print(
    "Spearman rank-corr of rule rankings vs Dec 2016:", rk.corr("spearman")[2016].round(2).to_dict()
)
prof = pd.DataFrame(
    {
        y: {
            "products": len(truth(y)),
            "total_M": truth(y).sum() / 1e6,
            "median": truth(y).median(),
            "top1%_share": truth(y).nlargest(max(1, len(truth(y)) // 100)).sum() / truth(y).sum(),
            "new_vs_last_Dec": (W.loc[truth(y).index, (y - 1, 12)] == 0).mean(),
        }
        for y in YEARS
    }
).T
print(prof.round(2))
