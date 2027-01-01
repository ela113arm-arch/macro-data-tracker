"""Fixed, auditable forecasting rules; no target-based feature search."""
import numpy as np
import pandas as pd

# Conservative publication buffers, not a replacement for archived data vintages.
# Monthly values are excluded from forecasting; these buffers also govern diagnostics.
WEEKLY = {'inventory', 'dos', 'balance', 'positioning', 'cftc', 'natgas_inventory', 'labor'}
MONTHLY = {'refinery', 'crude_production', 'cpi', 'ppi', 'sentiment', 'manufacturing',
           'housing', 'retail', 'transport', 'employment', 'jolts'}
FEATURES = [
    'composite_inventory_tightness', 'composite_positioning_crowding',
    'composite_macro_risk', 'composite_rates_pressure', 'composite_refining_margin',
    'etf_uso_volume_pressure', 'etf_ung_volume_pressure',
    'inventory_crude_US_chg_1', 'inventory_total_gasoline_US_chg_1',
    'inventory_distillate_US_chg_1', 'dos_crude_US_days',
    'spread_brent_wti_spread',
]


def available_dates(dates, prefix):
    delay = 90 if prefix in MONTHLY else 7 if prefix in WEEKLY else 1
    return pd.to_datetime(dates) + pd.Timedelta(days=delay)


def choose_model(actual, predictions, minimum=26):
    """Use only already-realized errors. Require 5% RMSE improvement over flat."""
    actual = np.asarray(actual, dtype=float)
    if len(actual) < minimum:
        return 'Zero Baseline'
    baseline = float(np.sqrt(np.mean(actual ** 2)))
    eligible = []
    for name, values in predictions.items():
        pred = np.asarray(values, dtype=float)
        if len(pred) != len(actual) or not np.isfinite(pred).all():
            continue
        error = float(np.sqrt(np.mean((actual - pred) ** 2)))
        if error < baseline * 0.95:
            eligible.append((error, name))
    return min(eligible)[1] if eligible else 'Zero Baseline'



def tuesday_brent_prices(prices):
    """Use exact Tuesday BZ=F generic futures closes; never forward-fill a holiday."""
    frame = prices[['date', 'brent', 'wti']].copy()
    frame['date'] = pd.to_datetime(frame['date'], errors='coerce')
    frame['brent'] = pd.to_numeric(frame['brent'], errors='coerce')
    frame['wti'] = pd.to_numeric(frame['wti'], errors='coerce')
    frame = frame.dropna(subset=['date','brent']).sort_values('date')
    frame = frame[(frame.date.dt.weekday == 1) & (frame.brent > 0)].drop_duplicates('date', keep='last')
    frame = frame.rename(columns={'brent':'brent_tuesday_close','wti':'wti_tuesday_close'}).reset_index(drop=True)
    consecutive = frame.date.diff().eq(pd.Timedelta(days=7))
    frame['y_brent_ww'] = frame.brent_tuesday_close.diff().where(consecutive)
    frame['wti_tuesday_ww'] = frame.wti_tuesday_close.diff().where(consecutive)
    next_date = frame.date.shift(-1)
    frame['target_date'] = next_date.where(next_date.sub(frame.date).eq(pd.Timedelta(days=7)))
    frame['target_brent_ww_fwd_1'] = frame.y_brent_ww.shift(-1).where(frame.target_date.notna())
    return frame


def weekly_wti_positions(cot):
    """One observation per Tuesday anchor, with a conservative seven-day buffer."""
    frame = cot[['date','WTI_CME_mm_net']].copy()
    frame['date'] = pd.to_datetime(frame.date, errors='coerce')
    frame['WTI_CME_mm_net'] = pd.to_numeric(frame.WTI_CME_mm_net, errors='coerce')
    frame = frame.dropna().sort_values('date').drop_duplicates('date', keep='last')
    # Tuesday bins retain only observed positions, never interpolate missing weeks.
    return frame.set_index('date').resample('W-TUE').last().dropna().reset_index()
