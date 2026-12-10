"""Optional advanced analytics: 7-day forecast parsing, time-aware Ridge PM2.5 forecast, and z-score anomalies."""
import numpy as np
import pandas as pd

from pipeline_utils import ist_now, load_cities


FORECAST_DAILY_VARS = (
    "temperature_2m_max",
    "temperature_2m_min",
    "apparent_temperature_max",
    "precipitation_sum",
    "wind_speed_10m_max",
)


def parse_7d_weather_forecast(payload, cities=None):
    """Parse Open-Meteo 7-day daily weather forecast JSON into a normalized DataFrame."""
    city_list = tuple(cities) if cities is not None else load_cities()
    if not isinstance(payload, list) or len(payload) != len(city_list):
        raise ValueError(f"Expected {len(city_list)} city forecast responses")

    fetched_at = ist_now()
    frames = []
    for city_meta, item in zip(city_list, payload):
        if item.get("error"):
            raise ValueError(f"Forecast error for {city_meta['name']}: {item.get('reason')}")
        daily = item.get("daily")
        if not isinstance(daily, dict) or "time" not in daily:
            raise ValueError(f"Missing daily forecast block for {city_meta['name']}")
        times = daily["time"]
        n = len(times)
        data = {
            "forecast_date": pd.to_datetime(times).date,
            "city": city_meta["name"],
            "latitude": city_meta["latitude"],
            "longitude": city_meta["longitude"],
            "is_forecast": True,
            "fetched_at": fetched_at,
        }
        for var in FORECAST_DAILY_VARS:
            arr = daily.get(var, [])
            if len(arr) != n:
                raise ValueError(f"Forecast array length mismatch for {city_meta['name']}.{var}")
            data[var] = pd.to_numeric(pd.Series(arr, dtype="object"), errors="coerce")
        frames.append(pd.DataFrame(data))

    return pd.concat(frames, ignore_index=True).sort_values(["city", "forecast_date"]).reset_index(drop=True)


def _fit_ridge(X_train, y_train, alpha=1.0):
    """Fit standardized Ridge regression using closed-form normal equations."""
    mean = X_train.mean(axis=0)
    std = np.where(X_train.std(axis=0) > 1e-8, X_train.std(axis=0), 1.0)
    Z = (X_train - mean) / std
    Z_aug = np.column_stack([np.ones(len(Z)), Z])
    reg = alpha * np.eye(Z_aug.shape[1])
    reg[0, 0] = 0.0
    weights = np.linalg.solve(Z_aug.T @ Z_aug + reg, Z_aug.T @ y_train)
    return weights, mean, std


def _predict_ridge(X, weights, mean, std):
    Z = (X - mean) / std
    Z_aug = np.column_stack([np.ones(len(Z)), Z])
    return Z_aug @ weights


def forecast_pm25_next_day(features_df, alpha=5.0, min_rows=20, cities=None):
    """Time-aware next-day PM2.5 Ridge forecast per city compared against persistence baseline."""
    if features_df is None or features_df.empty:
        return pd.DataFrame()

    city_lookup = {c["name"]: c for c in (tuple(cities) if cities is not None else load_cities())}
    feature_cols = ["pm25_mean", "pm25_7d_avg", "temp_mean", "humidity_mean", "wind_max_kmh"]
    outputs = []

    for city_name, group in features_df.groupby("city", sort=True):
        g = group.sort_values("date").copy()
        g["target_next_pm25"] = g["pm25_mean"].shift(-1)
        g["baseline_pred"] = g["pm25_mean"]

        valid = g.dropna(subset=[*feature_cols, "target_next_pm25"]).copy()
        latest_row = g.dropna(subset=feature_cols).iloc[-1:] if not g.dropna(subset=feature_cols).empty else None
        if len(valid) < min_rows or latest_row is None:
            continue

        split_idx = max(int(len(valid) * 0.75), 10)
        if split_idx >= len(valid):
            continue

        train = valid.iloc[:split_idx]
        test = valid.iloc[split_idx:]

        X_train = train[feature_cols].to_numpy(dtype=float)
        y_train = train["target_next_pm25"].to_numpy(dtype=float)
        X_test = test[feature_cols].to_numpy(dtype=float)
        y_test = test["target_next_pm25"].to_numpy(dtype=float)
        baseline_test = test["baseline_pred"].to_numpy(dtype=float)

        weights, mean, std = _fit_ridge(X_train, y_train, alpha=alpha)
        preds_test = np.maximum(0.0, _predict_ridge(X_test, weights, mean, std))

        model_mae = float(np.mean(np.abs(y_test - preds_test)))
        model_rmse = float(np.sqrt(np.mean((y_test - preds_test) ** 2)))
        baseline_mae = float(np.mean(np.abs(y_test - baseline_test)))
        baseline_rmse = float(np.sqrt(np.mean((y_test - baseline_test) ** 2)))

        # Refit on all complete labeled rows up to today before forecasting tomorrow (still no leakage).
        X_all = valid[feature_cols].to_numpy(dtype=float)
        y_all = valid["target_next_pm25"].to_numpy(dtype=float)
        final_w, final_mean, final_std = _fit_ridge(X_all, y_all, alpha=alpha)
        next_pred = float(np.maximum(0.0, _predict_ridge(latest_row[feature_cols].to_numpy(dtype=float), final_w, final_mean, final_std)[0]))

        last_date = pd.to_datetime(latest_row["date"].iloc[0]).date()
        coords = city_lookup.get(city_name, {})
        outputs.append(
            {
                "forecast_date": last_date + pd.Timedelta(days=1),
                "based_on_date": last_date,
                "city": city_name,
                "latitude": coords.get("latitude"),
                "longitude": coords.get("longitude"),
                "predicted_pm25": round(next_pred, 2),
                "persistence_baseline_pm25": round(float(latest_row["pm25_mean"].iloc[0]), 2),
                "is_forecast": True,
                "model_name": "ridge_regression_np",
                "train_rows": int(len(train)),
                "test_rows": int(len(test)),
                "model_mae": round(model_mae, 2),
                "model_rmse": round(model_rmse, 2),
                "baseline_mae": round(baseline_mae, 2),
                "baseline_rmse": round(baseline_rmse, 2),
                "beats_baseline": bool(model_mae < baseline_mae),
            }
        )

    return pd.DataFrame(outputs)


def detect_environmental_anomalies(features_df, z_threshold=2.0, window_days=21):
    """Detect rolling z-score anomalies across pm25_mean, aqi_max, and temp_max."""
    if features_df is None or features_df.empty:
        return pd.DataFrame()

    monitored_metrics = ("pm25_mean", "aqi_max", "temp_max")
    anomalies = []

    for city_name, group in features_df.groupby("city", sort=True):
        g = group.sort_values("date").copy()
        for metric in monitored_metrics:
            series = pd.to_numeric(g[metric], errors="coerce")
            # Shift by 1 day so the observation being evaluated does not contaminate its own baseline.
            roll_mean = series.shift(1).rolling(window_days, min_periods=7).mean()
            roll_std = series.shift(1).rolling(window_days, min_periods=7).std()
            valid = series.notna() & roll_mean.notna() & roll_std.notna() & (roll_std > 1e-6)
            z_scores = (series - roll_mean) / roll_std

            flagged = g[valid & (z_scores.abs() >= z_threshold)]
            for idx, row in flagged.iterrows():
                z_val = float(z_scores.loc[idx])
                anomalies.append(
                    {
                        "date": row["date"],
                        "city": city_name,
                        "metric_name": metric,
                        "observed_value": round(float(series.loc[idx]), 2),
                        "baseline_mean": round(float(roll_mean.loc[idx]), 2),
                        "baseline_std": round(float(roll_std.loc[idx]), 2),
                        "z_score": round(z_val, 2),
                        "anomaly_direction": "HIGH" if z_val > 0 else "LOW",
                    }
                )

    if not anomalies:
        return pd.DataFrame(
            columns=[
                "date",
                "city",
                "metric_name",
                "observed_value",
                "baseline_mean",
                "baseline_std",
                "z_score",
                "anomaly_direction",
            ]
        )
    return pd.DataFrame(anomalies).sort_values(["date", "city", "metric_name"], ascending=[False, True, True]).reset_index(drop=True)
