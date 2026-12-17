"""Deep dive: December seasonality and Dec(y-1) -> Dec(y) relationship."""

import numpy as np
import pandas as pd

pd.set_option("display.width", 170)
pd.set_option("display.max_columns", 20)
tr = pd.read_parquet("data/Product_Demand_Train_Test_All").dropna(subset=["Date"])
va = pd.read_parquet("data/Product_Demand_Validation_All")
tr["Date"] = pd.to_datetime(tr["Date"])
tr["Y"] = tr.Date.dt.year
tr["M"] = tr.Date.dt.month
pm = tr.groupby(["Product_Code", "Y", "M"]).Demand.sum()  # product x month (only months with rows)
cat_of = tr.groupby("Product_Code").Product_Category.first()

print("== 1. December vs the rest of the year (totals, millions) ==")
tot = tr.groupby(["Y", "M"]).Demand.sum().unstack() / 1e6
rows = []
for y in range(2012, 2016):
    r = tot.loc[y]
    rows.append(
        dict(
            year=y,
            Oct=r[10],
            Nov=r[11],
            Dec=r[12],
            JanSep_avg=r[1:9].mean(),
            Dec_vs_JanSep=r[12] / r[1:9].mean(),
            Dec_vs_Nov=r[12] / r[11],
            Dec_vs_Oct=r[12] / r[10],
        )
    )
rows.append(
    dict(
        year=2016,
        Oct=tot.loc[2016, 10],
        Nov=tot.loc[2016, 11],
        Dec=va.Demand.sum() / 1e6,
        JanSep_avg=tot.loc[2016, 1:9].mean(),
    )
)
r = rows[-1]
r.update(
    Dec_vs_JanSep=r["Dec"] / r["JanSep_avg"],
    Dec_vs_Nov=r["Dec"] / r["Nov"],
    Dec_vs_Oct=r["Dec"] / r["Oct"],
)
print(pd.DataFrame(rows).set_index("year").round(2))
print("(2016 Dec = validation set total; validation only has products with sales)")

print(
    "\n== 2. Is the Dec->Dec link real, or driven by a few giants? "
    "(product level, products selling in both Decembers) =="
)


def dec(y):
    return pm.xs((y, 12), level=["Y", "M"]) if y < 2016 else va.set_index("Product_Code").Demand


out = []
for y in range(2013, 2017):
    a, b = dec(y - 1), dec(y)
    j = pd.concat([a.rename("prev"), b.rename("cur")], axis=1).dropna()
    big = j.prev >= j.prev.quantile(0.99)
    out.append(
        dict(
            pair=f"{y - 1}->{y}",
            n=len(j),
            pearson=j.corr().iloc[0, 1],
            pearson_log=np.log1p(j).corr().iloc[0, 1],
            spearman=j.corr("spearman").iloc[0, 1],
            pearson_without_top1pct=j[~big].corr().iloc[0, 1],
            only_in_cur=len(b.index.difference(a.index)),
            only_in_prev=len(a.index.difference(b.index)),
        )
    )
print(pd.DataFrame(out).set_index("pair").round(3))

print(
    "\n== 3. Is December seasonality the same for every category? "
    "Dec / Jan-Sep monthly avg, 2012-2015 pooled =="
)
cm = tr.groupby(["Product_Category", "Y", "M"]).Demand.sum().unstack("M")
cm = cm[cm.index.get_level_values("Y") < 2016]
idx = (cm[12] / cm.loc[:, 1:9].mean(axis=1)).groupby(level=0).agg(["mean", "min", "max"])
share = tr.groupby("Product_Category").Demand.sum() / tr.Demand.sum()
idx["demand_share"] = share
print(idx.sort_values("demand_share", ascending=False).head(12).round(2))

print("\n== 4. Product-level December uplift: how stable is it year to year? ==")
pa = pm.unstack("M")
upl = (pa[12] / pa.loc[:, 1:9].mean(axis=1)).unstack("Y")
upl = upl[[2013, 2014, 2015]].replace([np.inf, -np.inf], np.nan)
print("median product Dec uplift by year:", upl.median().round(2).to_dict())
lu = np.log(upl).dropna()
print(
    "corr of a product's log-uplift between years:",
    lu.corr().round(2).values[np.triu_indices(3, 1)].tolist(),
    f"(n={len(lu)})",
)
print(
    "share of products whose Dec is BELOW their Jan-Sep avg (2015):",
    round((upl[2015] < 1).mean(), 2),
)

print(
    "\n== 5. Inside December: when does the demand happen? "
    "(2012-2015, share of Dec demand by day-of-month block) =="
)
d = tr[tr.M == 12].copy()
d["block"] = pd.cut(
    d.Date.dt.day, [0, 7, 14, 21, 24, 31], labels=["1-7", "8-14", "15-21", "22-24", "25-31"]
)
print(
    (
        d.groupby(["Y", "block"], observed=True)
        .Demand.sum()
        .unstack()
        .div(d.groupby("Y").Demand.sum(), axis=0)
    ).round(2)
)
print(
    "working days in December:",
    {
        y: int(
            np.is_busday(
                pd.date_range(f"{y}-12-01", f"{y}-12-31").values.astype("datetime64[D]")
            ).sum()
        )
        for y in range(2012, 2017)
    },
)

print(
    "\n== 6. Simple rules scored on the real target (Dec 2016 validation) "
    "and a backtest (Dec 2015) =="
)


def score(y):
    truth = dec(y)

    def m(yy, mm):
        return pm.xs((yy, mm), level=["Y", "M"]).reindex(truth.index)

    growth = (
        tot.loc[y, 1:10].sum() / tot.loc[y - 1, 1:10].sum()
    )  # Jan-Oct YoY growth (known by end of Oct)
    seas_oct = tot.loc[y - 1, 12] / tot.loc[y - 1, 10]  # last year's Dec/Oct ratio
    rules = {
        "Dec last year": m(y - 1, 12),
        "Dec last year x growth": m(y - 1, 12) * growth,
        "Nov this year (uses Nov!)": m(y, 11),
        "Oct this year": m(y, 10),
        "Oct this year x last Dec/Oct": m(y, 10) * seas_oct,
        "avg Jan-Oct this year": pm.loc[pd.IndexSlice[:, y, 1:10]]
        .groupby(level=0)
        .sum()
        .reindex(truth.index)
        / 10,
    }
    res = {}
    for k, p in rules.items():
        p = p.fillna(0)
        e = truth - p
        res[k] = dict(
            MAE=e.abs().mean(),
            RMSE=np.sqrt((e**2).mean()),
            MAE_log=(np.log1p(truth) - np.log1p(p.clip(lower=0))).abs().mean(),
        )
    return pd.DataFrame(res).T


for y in (2016, 2015):
    print(
        f"\n-- target Dec {y} "
        f"({'validation' if y == 2016 else 'backtest on train data, products with Dec sales'}); "
        "missing history -> predict 0 --"
    )
    print(score(y).round(2).sort_values("RMSE"))
