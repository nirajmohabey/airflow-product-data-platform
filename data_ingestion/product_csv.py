"""Convert a complete replacement file before acquiring a destructive table lock."""
from datetime import datetime, timezone
from io import BytesIO
from math import isfinite

import pandas as pd

from data_quality.checks import DataQualityError

_COLUMNS = ["id", "category", "subcategory", "likes_count", "discount", "raw_price"]


def replacement_rows(content: bytes, minimum: int) -> list[tuple]:
    try:
        df = pd.read_csv(BytesIO(content), usecols=_COLUMNS, dtype={"id": "Int64"})
        df = df.drop_duplicates(subset=["id"], keep="last")
        if len(df) < max(1, minimum):
            raise DataQualityError(f"Replacement has {len(df)} unique rows, need {max(1, minimum)}")
        timestamp = datetime.now(timezone.utc)
        rows = []
        for rid, category, sub, likes, discount, price in df[_COLUMNS].itertuples(index=False, name=None):
            if pd.isna(rid) or pd.isna(category) or not str(category).strip():
                raise DataQualityError("Missing product ID or category")
            likes = 0 if pd.isna(likes) else float(likes)
            discount = 0.0 if pd.isna(discount) else float(discount)
            price = float(price)
            if not likes.is_integer() or not isfinite(discount) or not isfinite(price):
                raise DataQualityError("Invalid product numeric value")
            rows.append((int(rid), str(category), None if pd.isna(sub) else str(sub),
                         int(likes), discount, price, timestamp))
        return rows
    except (ValueError, TypeError, OverflowError) as exc:
        raise DataQualityError("Invalid replacement CSV") from exc
