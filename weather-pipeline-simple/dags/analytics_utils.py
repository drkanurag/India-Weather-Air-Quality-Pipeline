"""Optional advanced analytics: 7-day forecast parsing, time-aware Ridge PM2.5 forecast, and MAD anomalies."""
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


def _select_city_model(dev_df, feature_cols, alphas=(1.0, 5.0, 20.0, 50.0, 100.0)):
    """Select the best city model strictly on a chronological validation slice inside dev_df."""
    val_idx = max(int(len(dev_df) * 0.75), 8)
    if val_idx >= len(dev_df) - 1:
        val_idx = max(len(dev_df) - max(len(dev_df) // 4, 2), 6)
    if val_idx >= len(dev_df):
        return "persistence", None, float("nan"), 0

    sub_train = dev_df.iloc[:val_idx]
    sub_val = dev_df.iloc[val_idx:]
    sub_X_tr = sub_train[feature_cols].to_numpy(dtype=float)
    sub_y_tr = sub_train["target_next_pm25"].to_numpy(dtype=float)
    sub_X_va = sub_val[feature_cols].to_numpy(dtype=float)
    sub_y_va = sub_val["target_next_pm25"].to_numpy(dtype=float)

    candidates = []
    for alpha in alphas:
        w, m, s = _fit_ridge(sub_X_tr, sub_y_tr, alpha=alpha)
        preds = np.maximum(0.0, _predict_ridge(sub_X_va, w, m, s))
        mae = float(np.mean(np.abs(sub_y_va - preds)))
        candidates.append((mae, f"ridge_np_alpha_{int(alpha)}", alpha))

    pers_preds = sub_val["baseline_pred"].to_numpy(dtype=float)
    ma7_preds = sub_val["baseline_7d_pred"].to_numpy(dtype=float)
    damped_preds = np.maximum(0.0, 0.75 * pers_preds + 0.25 * ma7_preds)
    candidates.append((float(np.mean(np.abs(sub_y_va - pers_preds))), "persistence", None))
    candidates.append((float(np.mean(np.abs(sub_y_va - ma7_preds))), "moving_avg_7d", None))
    candidates.append((float(np.mean(np.abs(sub_y_va - damped_preds))), "damped_persistence", None))

    best_val_mae, best_name, best_alpha = min(candidates, key=lambda item: item[0])
    return best_name, best_alpha, round(float(best_val_mae), 2), int(len(sub_val))


def forecast_pm25_next_day(features_df, min_rows=20, cities=None):
    """City-wise chronological model selection (Ridge vs baselines) with untouched test evaluation."""
    if features_df is None or features_df.empty:
        return pd.DataFrame()

    city_lookup = {c["name"]: c for c in (tuple(cities) if cities is not None else load_cities())}
    core_cols = ["pm25_mean", "pm25_7d_avg", "temp_mean", "humidity_mean", "wind_max_kmh", "doy_sin", "doy_cos"]
    optional_cols = ["pressure_mean_hpa", "cloud_cover_mean_pct", "co_mean"]
    outputs = []

    for city_name, group in features_df.groupby("city", sort=True):
        g = group.copy()
        g["date"] = pd.to_datetime(g["date"]).dt.normalize()
        g = g.sort_values("date").drop_duplicates(subset=["date"], keep="last")
        if "data_completeness_pct" in g.columns:
            comp = pd.to_numeric(g["data_completeness_pct"], errors="coerce")
            g = g[comp >= 75.0].copy()
        if "pm25_mean" in g.columns:
            pm = pd.to_numeric(g["pm25_mean"], errors="coerce")
            g = g[pm.notna() & (pm >= 0.0)].copy()
        if g.empty:
            continue

        # Reindex to consecutive calendar dates before shift(-1) so targets never jump across missing days.
        full_dates = pd.date_range(g["date"].min(), g["date"].max(), freq="D")
        g = g.set_index("date").reindex(full_dates).rename_axis("date").reset_index()

        doy = g["date"].dt.dayofyear.astype(float)
        g["doy_sin"] = np.sin(2.0 * np.pi * doy / 365.25)
        g["doy_cos"] = np.cos(2.0 * np.pi * doy / 365.25)
        g["target_next_pm25"] = pd.to_numeric(g["pm25_mean"], errors="coerce").shift(-1)
        g["baseline_pred"] = pd.to_numeric(g["pm25_mean"], errors="coerce")
        g["baseline_7d_pred"] = pd.to_numeric(g["pm25_7d_avg"], errors="coerce")

        active_cols = list(core_cols)
        for opt in optional_cols:
            if opt in g.columns and g[opt].notna().sum() >= min_rows:
                active_cols.append(opt)

        valid = g.dropna(subset=[*active_cols, "target_next_pm25"]).copy()
        latest_candidates = g.dropna(subset=active_cols)
        latest_row = latest_candidates.iloc[-1:] if not latest_candidates.empty else None
        if len(valid) < min_rows or latest_row is None:
            continue

        split_idx = max(int(len(valid) * 0.75), 10)
        if split_idx >= len(valid):
            continue

        train = valid.iloc[:split_idx]
        test = valid.iloc[split_idx:]

        selected_name, chosen_alpha, val_mae, val_rows = _select_city_model(train, active_cols)

        X_train = train[active_cols].to_numpy(dtype=float)
        y_train = train["target_next_pm25"].to_numpy(dtype=float)
        X_test = test[active_cols].to_numpy(dtype=float)
        y_test = test["target_next_pm25"].to_numpy(dtype=float)
        baseline_test = test["baseline_pred"].to_numpy(dtype=float)
        baseline_7d_test = test["baseline_7d_pred"].to_numpy(dtype=float)

        if selected_name.startswith("ridge_np_alpha_"):
            weights, mean, std = _fit_ridge(X_train, y_train, alpha=chosen_alpha)
            preds_test = np.maximum(0.0, _predict_ridge(X_test, weights, mean, std))
        elif selected_name == "persistence":
            preds_test = baseline_test
        elif selected_name == "moving_avg_7d":
            preds_test = baseline_7d_test
        else:
            preds_test = np.maximum(0.0, 0.75 * baseline_test + 0.25 * baseline_7d_test)

        model_mae = float(np.mean(np.abs(y_test - preds_test)))
        model_rmse = float(np.sqrt(np.mean((y_test - preds_test) ** 2)))
        baseline_mae = float(np.mean(np.abs(y_test - baseline_test)))
        baseline_rmse = float(np.sqrt(np.mean((y_test - baseline_test) ** 2)))
        baseline_7d_mae = float(np.mean(np.abs(y_test - baseline_7d_test)))

        # Refit only the selected model architecture on labeled history up to latest complete day.
        if selected_name.startswith("ridge_np_alpha_"):
            X_all = valid[active_cols].to_numpy(dtype=float)
            y_all = valid["target_next_pm25"].to_numpy(dtype=float)
            final_w, final_mean, final_std = _fit_ridge(X_all, y_all, alpha=chosen_alpha)
            next_pred = float(
                np.maximum(0.0, _predict_ridge(latest_row[active_cols].to_numpy(dtype=float), final_w, final_mean, final_std)[0])
            )
        elif selected_name == "persistence":
            next_pred = float(latest_row["baseline_pred"].iloc[0])
        elif selected_name == "moving_avg_7d":
            next_pred = float(latest_row["baseline_7d_pred"].iloc[0])
        else:
            next_pred = float(
                np.maximum(0.0, 0.75 * float(latest_row["baseline_pred"].iloc[0]) + 0.25 * float(latest_row["baseline_7d_pred"].iloc[0]))
            )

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
                "model_name": selected_name,
                "train_rows": int(len(train)),
                "val_rows": int(val_rows),
                "test_rows": int(len(test)),
                "validation_mae": None if np.isnan(val_mae) else val_mae,
                "model_mae": round(model_mae, 2),
                "model_rmse": round(model_rmse, 2),
                "baseline_mae": round(baseline_mae, 2),
                "baseline_rmse": round(baseline_rmse, 2),
                "baseline_7d_mae": round(baseline_7d_mae, 2),
                "beats_baseline": bool(model_mae < min(baseline_mae, baseline_7d_mae)),
            }
        )

    return pd.DataFrame(outputs)


def detect_environmental_anomalies(features_df, z_threshold=2.5, window_days=21):
    """Detect robust shifted rolling MAD z-score anomalies across weather & AQ metrics."""
    if features_df is None or features_df.empty:
        return pd.DataFrame()

    scale_floors = {
        "pm25_mean": 5.0,
        "aqi_max": 10.0,
        "temp_max": 1.0,
        "dust_max": 10.0,
    }
    anomalies = []

    for city_name, group in features_df.groupby("city", sort=True):
        g = group.copy()
        g["date"] = pd.to_datetime(g["date"]).dt.normalize()
        g = g.sort_values("date").drop_duplicates(subset=["date"], keep="last")
        if "data_completeness_pct" in g.columns:
            comp = pd.to_numeric(g["data_completeness_pct"], errors="coerce")
            g = g[comp >= 75.0].copy()
        if g.empty:
            continue

        full_dates = pd.date_range(g["date"].min(), g["date"].max(), freq="D")
        g = g.set_index("date").reindex(full_dates).rename_axis("date").reset_index()

        for metric, min_scale in scale_floors.items():
            if metric not in g.columns:
                continue
            series = pd.to_numeric(g[metric], errors="coerce")
            shifted = series.shift(1)
            roll_median = shifted.rolling(window_days, min_periods=7).median()
            roll_mad = shifted.rolling(window_days, min_periods=7).apply(
                lambda arr: float(np.nanmedian(np.abs(arr - np.nanmedian(arr)))),
                raw=True,
            )
            robust_scale = np.maximum(1.4826 * roll_mad, min_scale)
            valid = series.notna() & roll_median.notna() & robust_scale.notna()
            z_scores = (series - roll_median) / robust_scale

            flagged = g[valid & (z_scores.abs() >= z_threshold)]
            for idx, row in flagged.iterrows():
                z_val = float(z_scores.loc[idx])
                anomalies.append(
                    {
                        "date": row["date"].date() if hasattr(row["date"], "date") else row["date"],
                        "city": city_name,
                        "metric_name": metric,
                        "observed_value": round(float(series.loc[idx]), 2),
                        "baseline_mean": round(float(roll_median.loc[idx]), 2),
                        "baseline_std": round(float(robust_scale.loc[idx]), 2),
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
    return (
        pd.DataFrame(anomalies)
        .sort_values(["date", "city", "metric_name"], ascending=[False, True, True])
        .reset_index(drop=True)
    )
