"""Biến đổi dùng chung cho huấn luyện và streaming; không dùng nhãn."""
import numpy as np
import pandas as pd

TARGET = "Is Fraudulent"
DATE = "Transaction Date"
RAW_FIELDS = ["Transaction ID", DATE, "Transaction Amount", "Quantity",
              "Customer Age", "Account Age Days", "Payment Method",
              "Product Category", "Device Used", "Shipping Address", "Billing Address"]
CAT = ["payment", "category", "device"]
NUM = ["amount_log", "quantity", "customer_age", "account_age_days", "hour",
       "is_night", "is_new_account", "address_mismatch", "new_x_night",
       "amount_x_new", "amount_x_night", "hour_sin", "hour_cos"]

def make_features(raw):
    missing = set(RAW_FIELDS) - set(raw.columns)
    if missing:
        raise ValueError(f"Thiếu trường: {sorted(missing)}")
    x = pd.DataFrame(index=raw.index)
    dt = pd.to_datetime(raw[DATE], errors="coerce", format="mixed")
    if dt.isna().any():
        raise ValueError("Timestamp không hợp lệ")
    amount = pd.to_numeric(raw["Transaction Amount"], errors="coerce")
    age = pd.to_numeric(raw["Customer Age"], errors="coerce")
    account = pd.to_numeric(raw["Account Age Days"], errors="coerce")
    x["amount_log"] = np.log1p(amount.where(amount >= 0))
    x["quantity"] = pd.to_numeric(raw["Quantity"], errors="coerce")
    x["customer_age"] = age.where(age.between(18, 100))
    x["account_age_days"] = account.where(account >= 0)
    x["hour"] = dt.dt.hour.astype(float)
    x["is_night"] = (x["hour"] < 6).astype(float)
    x["is_new_account"] = (account <= 30).astype(float).where(account >= 0)
    a = raw["Shipping Address"].astype("string").str.strip().str.lower()
    b = raw["Billing Address"].astype("string").str.strip().str.lower()
    x["address_mismatch"] = (a != b).astype("Float64").astype(float)
    x["new_x_night"] = x["is_new_account"] * x["is_night"]
    x["amount_x_new"] = x["amount_log"] * x["is_new_account"]
    x["amount_x_night"] = x["amount_log"] * x["is_night"]
    x["hour_sin"] = np.sin(2*np.pi*x["hour"]/24)
    x["hour_cos"] = np.cos(2*np.pi*x["hour"]/24)
    for out, inp in zip(CAT, ["Payment Method", "Product Category", "Device Used"]):
        x[out] = raw[inp].fillna("__missing__").astype(str)
    return x[NUM + CAT]
