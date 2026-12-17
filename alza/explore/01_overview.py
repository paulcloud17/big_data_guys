"""Quick fact sheet of the raw data (pandas, data is only ~3 MB)."""

import pandas as pd

pd.set_option("display.width", 160)
D = "data/"
tr = pd.read_parquet(D + "Product_Demand_Train_Test_All")
va = pd.read_parquet(D + "Product_Demand_Validation_All")
tr["Date"] = pd.to_datetime(tr["Date"])

print("== TRAIN/TEST ==")
print(tr.dtypes.to_dict())
print(
    "rows",
    len(tr),
    "| products",
    tr.Product_Code.nunique(),
    "| categories",
    tr.Product_Category.nunique(),
)
print("date range", tr.Date.min(), "->", tr.Date.max(), "| null dates", tr.Date.isna().sum())
print("nulls\n", tr.isna().sum().to_dict())
d = tr.Demand
print(
    "Demand: neg",
    (d < 0).sum(),
    "zero",
    (d == 0).sum(),
    "fractional",
    ((d % 1) != 0).sum(),
    "| quantiles",
    d.quantile([0, 0.25, 0.5, 0.75, 0.9, 0.99, 1]).round(1).to_dict(),
)
dup = tr.duplicated(["Product_Code", "Date"]).sum()
print(
    "rows sharing product+date with another row:",
    dup,
    "| exact duplicate rows:",
    tr.duplicated().sum(),
)
print("products in >1 category:", (tr.groupby("Product_Code").Product_Category.nunique() > 1).sum())

print("\nrows per year\n", tr.Date.dt.year.value_counts().sort_index().to_dict())
m = tr.set_index("Date").Demand.resample("MS").sum()
print("\nmonthly total demand (millions), last 14 months\n", (m.tail(14) / 1e6).round(2).to_dict())
print("\nfirst 3 months\n", (m.head(3) / 1e6).round(3).to_dict())

full = tr[(tr.Date >= "2012-01-01") & (tr.Date < "2016-12-01")]
mm = full.set_index("Date").Demand.resample("MS").sum()
season = mm.groupby(mm.index.month).mean() / mm.mean()
print(
    "\nseasonality index by calendar month (2012-01..2016-11, 1.0 = average)\n",
    season.round(2).to_dict(),
)
print(
    "weekday share of rows\n", tr.Date.dt.day_name().value_counts(normalize=True).round(3).to_dict()
)

pt = tr.groupby("Product_Code").Demand.sum().sort_values(ascending=False)
for q in [0.01, 0.05, 0.2]:
    k = int(len(pt) * q)
    print(f"top {q:.0%} products = {pt.head(k).sum() / pt.sum():.1%} of total demand")
cat = tr.groupby("Product_Category").agg(
    products=("Product_Code", "nunique"), demand=("Demand", "sum")
)
cat["share"] = cat.demand / cat.demand.sum()
print(
    "\ncategories by demand share (top 8)\n",
    cat.sort_values("demand", ascending=False).head(8).round(3),
)

# lifecycle / intermittency on monthly grid
tr["Month"] = tr.Date.dt.to_period("M")
pm = tr.groupby(["Product_Code", "Month"]).Demand.sum()
life = tr.groupby("Product_Code").Date.agg(["min", "max"])
print(
    "\nproducts first seen after 2015-01:",
    (life["min"] >= "2015-01-01").sum(),
    "| last seen before 2016-06:",
    (life["max"] < "2016-06-01").sum(),
)
active_months = pm.groupby(level=0).size()
span = (life["max"].dt.to_period("M") - life["min"].dt.to_period("M")).apply(lambda x: x.n) + 1
gap = 1 - active_months / span
print(
    "share of months with no sales inside product lifespan: median",
    round(gap.median(), 2),
    "| products with >50% empty months:",
    (gap > 0.5).sum(),
)
print("rows per product: median", tr.groupby("Product_Code").size().median())

print("\n== VALIDATION ==")
print(va.dtypes.to_dict())
print(
    "rows",
    len(va),
    "| products",
    va.Product_Code.nunique(),
    "| Year/Month",
    va.groupby(["Year", "Month"]).size().to_dict(),
)
print(
    "Demand: neg",
    (va.Demand < 0).sum(),
    "zero",
    (va.Demand == 0).sum(),
    "fractional",
    ((va.Demand % 1) != 0).sum(),
    "| quantiles",
    va.Demand.quantile([0, 0.5, 0.9, 0.99, 1]).round(1).to_dict(),
)
vp, tp = set(va.Product_Code), set(tr.Product_Code)
print(
    "validation products not in train:",
    len(vp - tp),
    "| train products not in validation:",
    len(tp - vp),
)
nov = set(tr[tr.Month == pd.Period("2016-11")].Product_Code)
print(
    "train products with sales in Nov 2016:", len(nov), "| of those in validation:", len(nov & vp)
)
dec15 = tr[tr.Month == pd.Period("2015-12")].groupby("Product_Code").Demand.sum()
j = va.set_index("Product_Code").Demand.to_frame("dec16").join(dec15.rename("dec15"), how="left")
print(
    "validation products with Dec 2015 sales:",
    j.dec15.notna().sum(),
    "| corr(Dec15, Dec16):",
    round(j.dropna().corr().iloc[0, 1], 3),
)
