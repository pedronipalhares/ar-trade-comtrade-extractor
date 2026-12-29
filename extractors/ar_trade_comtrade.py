"""
Argentina monthly trade by commodity group, partner country and HS-6 product,
sourced from the UN Comtrade public preview API.

Source: https://comtradeapi.un.org/public/v1/preview/C/M/HS
Reporter: Argentina (M49 code 32). Frequency: monthly.
Units: net weight in kg (KG_LIQUIDO), values in USD.
Currency: USD. Import values are CIF (FOB reported alongside, 0 in early
years); export values are FOB.

Config-driven: COMMODITY_GROUPS defines the HS-6 codes, friendly product
names, and enabled trade flows per group. Fertilizer is import-only; the
remaining groups produce both import and export breakdowns and summaries.

The public preview endpoint is keyless, JSON, ~1 req/s, capped at 500 records
per call. Requests are throttled globally across every group and flow. The
fertilizer group is fetched in two calls per period because Argentina reports a
partner x partner2 cross-tabulation that would otherwise approach the cap.

Saves 14 datasets total: two fertilizer-import files plus import/export
breakdowns and summaries for BEEF, SOY and CORN.
"""

import logging
import os
import sys
import time
from datetime import date
from pathlib import Path

import pandas as pd
import requests
import urllib3

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from import_utils import ensure_datasets_dir, save_dataset

# Offline compatibility (tolerant import).
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from offline_io import track_run, record_series  # noqa: E402
OFFLINE_ENABLED = True

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


FERTILIZER_PRODUCTS = {
    '310100': 'Organic fertilizers',
    '310210': 'Urea',
    '310221': 'Ammonium sulphate',
    '310229': 'Other ammonium salts',
    '310230': 'Ammonium nitrate',
    '310240': 'CAN (AN mixtures)',
    '310250': 'Sodium nitrate',
    '310260': 'CAN double salts',
    '310280': 'UAN solutions',
    '310290': 'Other nitrogenous',
    '310311': 'Superphosphates >=35% P2O5',
    '310319': 'Other superphosphates',
    '310390': 'Other phosphatic',
    '310420': 'MOP (KCl)',
    '310430': 'SOP (potassium sulphate)',
    '310490': 'Other potassic',
    '310510': 'NPK retail packs',
    '310520': 'NPK',
    '310530': 'DAP',
    '310540': 'MAP',
    '310551': 'NP (nitrates+phosphates)',
    '310559': 'Other NP',
    '310560': 'PK',
    '310590': 'Other compound',
}

BEEF_PRODUCTS = {
    '020110': 'Beef carcasses, fresh/chilled',
    '020120': 'Beef cuts bone-in, fresh/chilled',
    '020130': 'Beef boneless, fresh/chilled',
    '020210': 'Beef carcasses, frozen',
    '020220': 'Beef cuts bone-in, frozen',
    '020230': 'Beef boneless, frozen',
}

SOY_PRODUCTS = {
    '120110': 'Soybeans, seed',
    '120190': 'Soybeans, other',
    '150710': 'Soybean oil, crude',
    '150790': 'Soybean oil, refined',
    '230400': 'Soybean meal/cake',
}

CORN_PRODUCTS = {
    '100510': 'Corn (maize), seed',
    '100590': 'Corn (maize), other',
}

# Each group: HS-6 code -> product name, plus the request batches used to stay
# clear of the 500-record cap. Fertilizer needs two calls per period; the rest
# comfortably fit in one.
COMMODITY_GROUPS = [
    {
        'key': 'FERTILIZER',
        'products': FERTILIZER_PRODUCTS,
        'batches': [
            [c for c in FERTILIZER_PRODUCTS if c.startswith(('3101', '3102'))],
            [c for c in FERTILIZER_PRODUCTS if c.startswith(('3103', '3104', '3105'))],
        ],
        'flows': ['M'],
    },
    {
        'key': 'BEEF',
        'products': BEEF_PRODUCTS,
        'batches': [list(BEEF_PRODUCTS)],
        'flows': ['M', 'X'],
    },
    {
        'key': 'SOY',
        'products': SOY_PRODUCTS,
        'batches': [list(SOY_PRODUCTS)],
        'flows': ['M', 'X'],
    },
    {
        'key': 'CORN',
        'products': CORN_PRODUCTS,
        'batches': [list(CORN_PRODUCTS)],
        'flows': ['M', 'X'],
    },
]

# Per-flow naming and value semantics. Imports carry both CIF (primary, the
# Argentine import convention) and FOB; exports carry FOB only.
FLOWS = {
    'M': {'label': 'IMPORTS', 'value_col': 'CIF_Value_USD', 'api_field': 'cifvalue', 'with_cif': True},
    'X': {'label': 'EXPORTS', 'value_col': 'FOB_Value_USD', 'api_field': 'fobvalue', 'with_cif': False},
}


class ArgentinaComtradeTradeExtractor:
    API_URL = 'https://comtradeapi.un.org/public/v1/preview/C/M/HS'
    PARTNER_REF_URL = 'https://comtradeapi.un.org/files/v1/app/reference/partnerAreas.json'
    REPORTER_CODE = 32  # Argentina (M49)
    START_PERIOD = os.getenv("COMTRADE_START", "201001").replace("-", "")
    REQUEST_SLEEP = 2.0  # seconds between calls; preview throttles to ~1 req/s
    # A full backfill is ~2000 calls and the preview endpoint sheds the odd
    # request even at nominal pacing. Retry generously: giving up early would
    # drop a month out of the middle of the series without failing the run.
    MAX_RETRIES = 8
    MAX_BACKOFF = 60

    def __init__(self):
        self.session = requests.Session()
        self.session.headers.update({
            'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 '
                          '(KHTML, like Gecko) Version/17.4 Safari/605.1.15',
            'Accept': 'application/json',
        })
        self._partner_lookup: dict[int, dict] | None = None
        self._last_call_at = 0.0
        # (dataset tag, period) pairs that exhausted every retry — surfaced at
        # the end so a partial backfill is never mistaken for a complete one.
        self.failed_calls: list[tuple[str, str]] = []

    def _throttle(self):
        """Hold the ~1 req/s preview limit across every group and flow."""
        elapsed = time.monotonic() - self._last_call_at
        if elapsed < self.REQUEST_SLEEP:
            time.sleep(self.REQUEST_SLEEP - elapsed)
        self._last_call_at = time.monotonic()

    def _load_partner_lookup(self) -> dict[int, dict]:
        if self._partner_lookup is not None:
            return self._partner_lookup
        logger.info('Loading Comtrade partner reference list...')
        r = self.session.get(self.PARTNER_REF_URL, timeout=30, verify=True)
        r.raise_for_status()
        results = r.json().get('results', [])
        self._partner_lookup = {
            int(row['id']): {
                'desc': row.get('PartnerDesc') or row.get('text'),
                'iso3': row.get('PartnerCodeIsoAlpha3'),
            }
            for row in results
            if row.get('id') is not None
        }
        logger.info(f'Loaded {len(self._partner_lookup)} partner codes')
        return self._partner_lookup

    @staticmethod
    def _month_range(start: str, end: str) -> list[str]:
        start_dt = pd.to_datetime(start + '01', format='%Y%m%d')
        end_dt = pd.to_datetime(end + '01', format='%Y%m%d')
        return [d.strftime('%Y%m') for d in pd.date_range(start_dt, end_dt, freq='MS')]

    @staticmethod
    def dataset_name(group_key: str, flow: str) -> str:
        return f'AR_{FLOWS[flow]["label"]}_{group_key}'

    def _fetch_batch(self, period: str, cmd_codes: str, flow: str, tag: str) -> list[dict]:
        params = {
            'reporterCode': self.REPORTER_CODE,
            'period': period,
            'cmdCode': cmd_codes,
            'flowCode': flow,
            'maxRecords': 500,
        }
        for attempt in range(1, self.MAX_RETRIES + 1):
            backoff = min(2 ** attempt, self.MAX_BACKOFF)
            try:
                self._throttle()
                r = self.session.get(self.API_URL, params=params, timeout=90, verify=True)
                if r.status_code == 429:
                    # The endpoint returns the cooldown it wants; prefer it over
                    # our own guess, but never sleep less than the backoff.
                    try:
                        wait = max(float(r.headers.get('Retry-After', 0)), backoff)
                    except (TypeError, ValueError):
                        wait = backoff
                    logger.warning(f'{tag} {period}: 429 (attempt {attempt}), sleeping {wait:.0f}s')
                    time.sleep(wait)
                    continue
                r.raise_for_status()
                data = r.json()
                rows = data.get('data') or []
                count = data.get('count', len(rows))
                if count >= 500:
                    logger.warning(f'{tag} {period}: hit 500-row cap — data may be truncated')
                return rows
            except requests.RequestException as exc:
                logger.warning(f'{tag} {period} attempt {attempt}: {exc}')
                time.sleep(backoff)
        logger.error(f'{tag} {period}: giving up after {self.MAX_RETRIES} attempts')
        self.failed_calls.append((tag, period))
        return []

    def _fetch_period(self, period: str, group: dict, flow: str, tag: str) -> tuple[list[dict], bool]:
        """Return (rows, ok). ok is False when a batch exhausted its retries, so
        a failed call is never mistaken for a genuinely empty month."""
        rows: list[dict] = []
        ok = True
        for batch in group['batches']:
            before = len(self.failed_calls)
            rows += self._fetch_batch(period, ','.join(batch), flow, tag)
            if len(self.failed_calls) > before:
                ok = False
        return rows, ok

    def _determine_periods(self, existing: pd.DataFrame | None) -> list[str]:
        today = date.today()
        # Comtrade publishes Argentina monthly with a ~4-month lag. Probe up to
        # the current month; empty responses are skipped.
        end = pd.Period(os.getenv("COMTRADE_END", f"{today.year}-{today.month:02d}"), freq="M")
        end_period = end.strftime("%Y%m")
        if end_period < self.START_PERIOD:
            raise ValueError("COMTRADE_END must be on or after COMTRADE_START")
        if existing is None or existing.empty:
            return self._month_range(self.START_PERIOD, end_period)
        # Incremental: re-fetch the most recent 3 months (to catch revisions)
        # plus any gap between the last saved month and current month.
        latest = existing['Period'].max()
        latest_dt = pd.to_datetime(str(latest) + '01', format='%Y%m%d')
        refetch_start = (latest_dt - pd.DateOffset(months=3)).strftime('%Y%m')
        return self._month_range(refetch_start, end_period)

    def _load_existing(self, filename: str) -> pd.DataFrame | None:
        path = ensure_datasets_dir() / filename
        if not path.exists():
            return None
        try:
            df = pd.read_csv(path)
            df['Period'] = df['Period'].astype(str).str.zfill(6)
            df['HS_Code'] = df['HS_Code'].astype(str).str.zfill(6)
            df['Date'] = pd.to_datetime(df['Date'])
            return df
        except Exception as exc:
            logger.warning(f'Could not read existing file {filename}: {exc}')
            return None

    def _rows_to_df(self, rows: list[dict], group: dict, flow: str) -> pd.DataFrame:
        partners = self._load_partner_lookup()
        products = group['products']
        cfg = FLOWS[flow]
        records = []
        for row in rows:
            partner_code = row.get('partnerCode')
            # Skip the aggregate "World" row (it would double-count on sum).
            if partner_code in (None, 0):
                continue
            # Argentina reports a partner x partner2 cross-tabulation. Keeping
            # only the partner2-unset rows picks the per-partner subtotals. On
            # the export side Comtrade emits each flow twice (partner2Code 0 and
            # 899 carrying identical values), so 899 must be excluded or every
            # export figure doubles.
            if row.get('partner2Code') not in (None, 0):
                continue
            hs_code = str(row.get('cmdCode') or '').zfill(6)
            if hs_code not in products:
                continue
            net_kg = row.get('netWgt') or 0
            primary = row.get(cfg['api_field']) or row.get('primaryValue') or 0
            if net_kg <= 0 and primary <= 0:
                continue
            period = str(row.get('period'))
            date_val = pd.to_datetime(period + '01', format='%Y%m%d')
            partner_meta = partners.get(int(partner_code), {})
            rec = {
                'Year': date_val.year,
                'Month': date_val.month,
                'Date': date_val,
                'Period': period,
                'HS_Code': hs_code,
                'Product': products[hs_code],
                'Partner': partner_meta.get('desc') or f'code_{partner_code}',
                'Partner_ISO3': partner_meta.get('iso3'),
                'Partner_Code': int(partner_code),
                'KG_LIQUIDO': float(net_kg),
            }
            if cfg['with_cif']:
                rec['CIF_Value_USD'] = float(primary)
                rec['FOB_Value_USD'] = float(row.get('fobvalue') or 0)
            else:
                rec['FOB_Value_USD'] = float(primary)
            records.append(rec)
        if not records:
            return pd.DataFrame()
        df = pd.DataFrame(records)
        df['Price_USD_per_ton'] = (
            df[cfg['value_col']] / (df['KG_LIQUIDO'] / 1000.0)
        ).where(df['KG_LIQUIDO'] > 0)
        return df

    def _build_summary(self, breakdown: pd.DataFrame, flow: str) -> pd.DataFrame:
        if breakdown.empty:
            return pd.DataFrame()
        value_col = FLOWS[flow]['value_col']
        grouped = (
            breakdown.groupby(['Date', 'Period', 'Product'], as_index=False)
            .agg(
                Volume_tons=('KG_LIQUIDO', lambda s: s.sum() / 1000.0),
                **{value_col: (value_col, 'sum')},
                N_Partners=('Partner_Code', 'nunique'),
            )
            .sort_values(['Date', 'Product'])
            .reset_index(drop=True)
        )
        grouped['Price_USD_per_ton'] = (
            grouped[value_col] / (grouped['Volume_tons'].where(grouped['Volume_tons'] > 0))
        )
        return grouped

    def extract_dataset(self, group: dict, flow: str) -> pd.DataFrame:
        """Extract one group x flow dataset. Incremental state is per dataset."""
        name = self.dataset_name(group['key'], flow)
        breakdown_file = f'{name}.csv'
        summary_file = f'{name}_SUMMARY.csv'

        existing = self._load_existing(breakdown_file)
        periods = self._determine_periods(existing)
        logger.info(f'[{name}] fetching {len(periods)} periods ({periods[0]} → {periods[-1]})')

        failures_before = len(self.failed_calls)
        all_rows: list[dict] = []
        empty_streak = 0
        for i, period in enumerate(periods, 1):
            rows, ok = self._fetch_period(period, group, flow, f'[{name}]')
            logger.info(f'[{name}] {period} ({i}/{len(periods)}): {len(rows)} rows')
            if rows:
                all_rows.extend(rows)
                empty_streak = 0
            elif not ok:
                # Exhausted retries — unknown, not empty. Don't let it count
                # toward the tail-stop or we would truncate on a network blip.
                empty_streak = 0
            else:
                empty_streak += 1
                # Three empty months at the tail means the rest hasn't been
                # published yet. Sparse datasets simply record nothing for a
                # month; the year guard keeps mid-history gaps from aborting.
                if empty_streak >= 3 and period >= f'{date.today().year}01':
                    logger.info(f'[{name}] {period}: 3 empty months in a row at tail — stopping')
                    break
        n_failed = len(self.failed_calls) - failures_before
        logger.info(f'[{name}] fetched {len(all_rows)} raw rows ({n_failed} failed calls)')
        if n_failed:
            logger.warning(
                f'[{name}] {n_failed} call(s) failed permanently — this dataset may be missing '
                f'months. Incremental re-runs only refetch the trailing window, so delete '
                f'{breakdown_file} and re-run to rebuild it fully.'
            )

        new_df = self._rows_to_df(all_rows, group, flow)

        if existing is not None and not existing.empty:
            refetched_periods = set(new_df['Period'].unique()) if not new_df.empty else set()
            kept = existing[~existing['Period'].isin(refetched_periods)]
            combined = pd.concat([kept, new_df], ignore_index=True)
        else:
            combined = new_df

        if combined.empty:
            logger.warning(f'[{name}] no data extracted — nothing saved')
            return combined

        combined = (
            combined.sort_values(['Date', 'HS_Code', 'Partner'])
            .drop_duplicates(subset=['Period', 'HS_Code', 'Partner_Code'], keep='last')
            .reset_index(drop=True)
        )

        save_dataset(combined, breakdown_file, index=False)
        logger.info(
            f'[{name}] saved {breakdown_file}: {len(combined)} rows, '
            f'{combined.Date.min().date()} → {combined.Date.max().date()}'
        )

        summary = self._build_summary(combined, flow)
        save_dataset(summary, summary_file, index=False)
        value_col = FLOWS[flow]['value_col']
        latest_month = summary[summary.Date == summary.Date.max()]
        logger.info(
            f'[{name}] saved {summary_file}: {len(summary)} rows, '
            f'latest {summary.Date.max().date()} = '
            f'{latest_month.Volume_tons.sum():,.0f} t / '
            f'USD {latest_month[value_col].sum():,.0f}'
        )
        return combined

    def extract_all(self) -> dict[tuple[str, str], pd.DataFrame]:
        results: dict[tuple[str, str], pd.DataFrame] = {}
        for group in COMMODITY_GROUPS:
            for flow in group['flows']:
                name = self.dataset_name(group['key'], flow)
                try:
                    results[(group['key'], flow)] = self.extract_dataset(group, flow)
                except Exception as exc:
                    # One failing flow must not take down the other configured flows.
                    logger.error(f'[{name}] failed: {exc}', exc_info=True)
                    results[(group['key'], flow)] = pd.DataFrame()
        if self.failed_calls:
            logger.warning(f'{len(self.failed_calls)} call(s) failed permanently across all datasets:')
            for tag, period in self.failed_calls:
                logger.warning(f'  {tag} {period}')
        else:
            logger.info('All API calls succeeded.')
        return results


def run():
    with track_run("ar_trade_comtrade") as stats:
        extractor = ArgentinaComtradeTradeExtractor()
        results = extractor.extract_all()

        for group in COMMODITY_GROUPS:
            for flow in group['flows']:
                breakdown = results.get((group['key'], flow))
                if breakdown is None or breakdown.empty:
                    continue
                name = extractor.dataset_name(group['key'], flow)
                value_col = FLOWS[flow]['value_col']

                bd = breakdown.copy()
                bd["date"] = pd.to_datetime(bd["Date"]).dt.date

                def _dims(row, metric: str) -> dict:
                    return {
                        "product": str(row["Product"]),
                        "hs_code": str(row["HS_Code"]),
                        "partner": str(row["Partner"]) if pd.notna(row.get("Partner")) else "",
                        "partner_iso3": (row["Partner_ISO3"] or "") if pd.notna(row.get("Partner_ISO3")) else "",
                        "metric": metric,
                    }

                value_dims = bd.apply(lambda r: _dims(r, value_col), axis=1)
                vol_dims = bd.apply(lambda r: _dims(r, "KG_LIQUIDO"), axis=1)
                value_df = bd.assign(value=bd[value_col], dims=value_dims)[["date", "value", "dims"]]
                vol_df = bd.assign(value=bd["KG_LIQUIDO"], dims=vol_dims)[["date", "value", "dims"]]
                long_bd = pd.concat([value_df, vol_df], ignore_index=True).dropna(subset=["value"])
                if not long_bd.empty:
                    result = record_series(long_bd, series_id=name, run_id=stats["run_id"])
                    stats["rows_written"] += result.rows_written
                    stats["rows_added"] += result.rows_added
                    stats["rows_revised"] += result.rows_revised

                summary = extractor._build_summary(breakdown, flow)
                if summary.empty:
                    continue
                sm = summary.copy()
                sm["date"] = pd.to_datetime(sm["Date"]).dt.date
                records = []
                for col in ["Volume_tons", value_col, "Price_USD_per_ton"]:
                    chunk = sm[["date", "Product", col]].copy()
                    chunk["value"] = pd.to_numeric(chunk[col], errors="coerce")
                    chunk["dims"] = [
                        {"product": str(p), "metric": col} for p in chunk["Product"]
                    ]
                    records.append(chunk[["date", "value", "dims"]])
                long_sm = pd.concat(records, ignore_index=True).dropna(subset=["value"])
                if not long_sm.empty:
                    result_sm = record_series(long_sm, series_id=f'{name}_SUMMARY', run_id=stats["run_id"])
                    stats["rows_written"] += result_sm.rows_written
                    stats["rows_added"] += result_sm.rows_added
                    stats["rows_revised"] += result_sm.rows_revised
        return results


def main():
    run()


if __name__ == '__main__':
    main()
