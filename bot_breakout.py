import asyncio
from datetime import datetime, timezone
import ccxt.async_support as ccxt
import pandas as pd
import motore_condiviso as mc

CANALE_ORE = 72
MOLT_VOLUME = 1.60
EMA_FILTRO = 50
SL_MIN_PCT = 0.010
SL_MAX_PCT = 0.025

# Asset migliori nei 4 anni (esclusa STRK che ha PF < 1.0)
ASSET_BREAKOUT = [
    'ZEC/USDC:USDC', 'TAO/USDC:USDC', 'SUI/USDC:USDC',
    'ENA/USDC:USDC', 'NEAR/USDC:USDC', 'ETH/USDC:USDC',
    'DOGE/USDC:USDC', 'BTC/USDC:USDC', 'SOL/USDC:USDC'
]

_exchange_binance = None
_ultima_ora_analizzata = None

def ottieni_client_binance():
    global _exchange_binance
    if _exchange_binance is None:
        _exchange_binance = ccxt.binance({
            'enableRateLimit': True,
            'timeout': 20000,
            'options': {
                'defaultType': 'future',
                'fetchMarkets': ['linear']
            }
        })
    return _exchange_binance

def calcola_indicatori_1h(df):
    df['EMA50'] = df['close'].ewm(span=EMA_FILTRO, adjust=False).mean()
    df['VOL_AVG'] = df['volume'].rolling(20).mean()
    df['DONCHIAN_HIGH'] = df['high'].shift(1).rolling(CANALE_ORE).max()
    df['DONCHIAN_LOW'] = df['low'].shift(1).rolling(CANALE_ORE).min()
    tr = pd.concat([
        df['high'] - df['low'],
        (df['high'] - df['close'].shift()).abs(),
        (df['low'] - df['close'].shift()).abs()
    ], axis=1).max(axis=1)
    df['ATR'] = tr.ewm(alpha=1/14, min_periods=14, adjust=False).mean()
    return df

async def analizza_simbolo_1h(exchange_deribit, exchange_binance, symbol_deribit):
    if not mc.mercato_sottostante_aperto(symbol_deribit):
        return
    base = symbol_deribit.split('/')[0]
    symbol_binance = f"{base}/USDT:USDT"
    try:
        ohlcv = await exchange_binance.fetch_ohlcv(symbol_binance, timeframe='1h', limit=100)
        if len(ohlcv) < 80:
            return
        df = calcola_indicatori_1h(pd.DataFrame(ohlcv, columns=['timestamp', 'open', 'high', 'low', 'close', 'volume']))
        curr = df.iloc[-2]  # Ultima candela 1H chiusa
        atr = curr['ATR']
        if pd.isna(atr) or pd.isna(curr['DONCHIAN_HIGH']) or pd.isna(curr['VOL_AVG']):
            return

        vol_ok = curr['volume'] >= (curr['VOL_AVG'] * MOLT_VOLUME)
        rapporto_vol = curr['volume'] / curr['VOL_AVG'] if curr['VOL_AVG'] > 0 else 0

        if curr['close'] > curr['DONCHIAN_HIGH'] and curr['close'] > curr['EMA50'] and vol_ok:
            _, best_ask, _ = await mc.controlla_book_e_spread(exchange_deribit, symbol_deribit)
            if not best_ask:
                return
            sl = min(max(curr['low'] - (atr * 0.5), best_ask * (1 - SL_MAX_PCT)), best_ask * (1 - SL_MIN_PCT))
            await mc.registra_operazione_condivisa(
                exchange_deribit, 'BREAKOUT', '1h', symbol_deribit, 'LONG',
                best_ask, sl, atr, f"Break 72h | Vol: {rapporto_vol:.1f}x", curr['timestamp']
            )

        elif curr['close'] < curr['DONCHIAN_LOW'] and curr['close'] < curr['EMA50'] and vol_ok:
            best_bid, _, _ = await mc.controlla_book_e_spread(exchange_deribit, symbol_deribit)
            if not best_bid:
                return
            sl = max(min(curr['high'] + (atr * 0.5), best_bid * (1 + SL_MAX_PCT)), best_bid * (1 + SL_MIN_PCT))
            await mc.registra_operazione_condivisa(
                exchange_deribit, 'BREAKOUT', '1h', symbol_deribit, 'SHORT',
                best_bid, sl, atr, f"Break 72h | Vol: {rapporto_vol:.1f}x", curr['timestamp']
            )
    except Exception as e:
        print(f"Errore Breakout {symbol_deribit}: {e}")

async def esegui_ciclo(exchange_deribit):
    global _ultima_ora_analizzata
    now_utc = datetime.now(timezone.utc)
    chiave_ora = (now_utc.year, now_utc.month, now_utc.day, now_utc.hour)

    # Analizza solo una volta all'ora (dopo che la candela 1H precedente è chiusa)
    if _ultima_ora_analizzata == chiave_ora:
        return

    exchange_binance = ottieni_client_binance()
    for sym in ASSET_BREAKOUT:
        if sym in exchange_deribit.markets:
            await analizza_simbolo_1h(exchange_deribit, exchange_binance, sym)
            await asyncio.sleep(0.5)

    _ultima_ora_analizzata = chiave_ora
