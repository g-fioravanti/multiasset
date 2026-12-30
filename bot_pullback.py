import asyncio
import pandas as pd
import motore_condiviso as mc

EMA_TREND_1H = 21
EMA_PULLBACK_15M = 21
RSI_PERIODO = 14
RSI_SOGLIA_LONG = 45
RSI_SOGLIA_SHORT = 55
MOLTIPLICATORE_ATR_SL = 0.6
SL_MINIMO_PCT = 0.006
SL_MASSIMO_PCT = 0.012

def calcola_indicatori(df):
    df['EMA_21'] = df['close'].ewm(span=EMA_PULLBACK_15M, adjust=False).mean()
    delta = df['close'].diff()
    gain = delta.where(delta > 0, 0.0).ewm(alpha=1/RSI_PERIODO, min_periods=RSI_PERIODO, adjust=False).mean()
    loss = (-delta.where(delta < 0, 0.0)).ewm(alpha=1/RSI_PERIODO, min_periods=RSI_PERIODO, adjust=False).mean()
    df['RSI'] = 100 - (100 / (1 + (gain / loss)))
    tr = pd.concat([df['high'] - df['low'], (df['high'] - df['close'].shift()).abs(), (df['low'] - df['close'].shift()).abs()], axis=1).max(axis=1)
    df['ATR_14'] = tr.ewm(alpha=1/14, min_periods=14, adjust=False).mean()
    dt_utc = pd.to_datetime(df['timestamp'], unit='ms', utc=True)
    df['date'], df['hour_utc'] = dt_utc.dt.date, dt_utc.dt.hour
    df['pv'] = ((df['high'] + df['low'] + df['close']) / 3) * df['volume']
    df['VWAP'] = df.groupby('date')['pv'].cumsum() / df.groupby('date')['volume'].cumsum()
    return df

async def verifica_trend_1h(exchange, symbol):
    try:
        ohlcv = await exchange.fetch_ohlcv(symbol, timeframe='1h', limit=60)
        if len(ohlcv) < EMA_TREND_1H + 5:
            return None
        df = pd.DataFrame(ohlcv, columns=['timestamp', 'open', 'high', 'low', 'close', 'volume'])
        df['EMA_21'] = df['close'].ewm(span=EMA_TREND_1H, adjust=False).mean()
        last_c, prev_c = df.iloc[-2], df.iloc[-3]
        pendenza = ((last_c['EMA_21'] - prev_c['EMA_21']) / prev_c['EMA_21']) * 100
        if last_c['close'] > last_c['EMA_21'] and pendenza > 0.10:
            return 'BULLISH'
        if last_c['close'] < last_c['EMA_21'] and pendenza < -0.10:
            return 'BEARISH'
    except Exception:
        pass
    return None

async def analizza_simbolo(exchange, symbol):
    if not mc.mercato_sottostante_aperto(symbol):
        return
    trend = await verifica_trend_1h(exchange, symbol)
    if not trend:
        return
    try:
        ohlcv = await exchange.fetch_ohlcv(symbol, timeframe='15m', limit=120)
        if len(ohlcv) < 55:
            return
        df = calcola_indicatori(pd.DataFrame(ohlcv, columns=['timestamp', 'open', 'high', 'low', 'close', 'volume']))
        serie_ret = df.iloc[:-1].set_index('timestamp')['close'].pct_change().tail(mc.FINESTRA_CORRELAZIONE)
        mc.cache_ritorni_15m[symbol] = serie_ret

        curr, prev = df.iloc[-2], df.iloc[-3]
        atr, ema21 = curr['ATR_14'], curr['EMA_21']
        vwap_ok = curr['hour_utc'] >= 2

        if trend == 'BULLISH':
            t_ema = prev['low'] <= prev['EMA_21'] or curr['low'] <= ema21
            t_vwap = vwap_ok and (prev['low'] <= prev['VWAP'] or curr['low'] <= curr['VWAP'])
            if (t_ema or t_vwap) and (curr['close'] > curr['open']) and (curr['close'] > prev['high']) and (curr['RSI'] > RSI_SOGLIA_LONG) and (curr['RSI'] > prev['RSI']):
                ok, _ = mc.verifica_limiti_portafoglio(symbol, 'LONG', serie_ret)
                if not ok:
                    return
                _, best_ask, _ = await mc.controlla_book_e_spread(exchange, symbol)
                if not best_ask:
                    return
                sl = min(max(min(curr['low'], prev['low']) - (atr * MOLTIPLICATORE_ATR_SL), best_ask * (1 - SL_MASSIMO_PCT)), best_ask * (1 - SL_MINIMO_PCT))
                liv = "EMA21+VWAP" if (t_ema and t_vwap) else ("VWAP" if t_vwap else "EMA21")
                await mc.registra_operazione_condivisa(exchange, 'PULLBACK', '15m', symbol, 'LONG', best_ask, sl, atr, f"{liv} | RSI:{curr['RSI']:.1f}", curr['timestamp'], serie_ret)

        elif trend == 'BEARISH':
            t_ema = prev['high'] >= prev['EMA_21'] or curr['high'] >= ema21
            t_vwap = vwap_ok and (prev['high'] >= prev['VWAP'] or curr['high'] >= curr['VWAP'])
            if (t_ema or t_vwap) and (curr['close'] < curr['open']) and (curr['close'] < prev['low']) and (curr['RSI'] < RSI_SOGLIA_SHORT) and (curr['RSI'] < prev['RSI']):
                ok, _ = mc.verifica_limiti_portafoglio(symbol, 'SHORT', serie_ret)
                if not ok:
                    return
                best_bid, _, _ = await mc.controlla_book_e_spread(exchange, symbol)
                if not best_bid:
                    return
                sl = max(min(max(curr['high'], prev['high']) + (atr * MOLTIPLICATORE_ATR_SL), best_bid * (1 + SL_MASSIMO_PCT)), best_bid * (1 + SL_MINIMO_PCT))
                liv = "EMA21+VWAP" if (t_ema and t_vwap) else ("VWAP" if t_vwap else "EMA21")
                await mc.registra_operazione_condivisa(exchange, 'PULLBACK', '15m', symbol, 'SHORT', best_bid, sl, atr, f"{liv} | RSI:{curr['RSI']:.1f}", curr['timestamp'], serie_ret)
    except Exception as e:
        print(f"Errore Pullback {symbol}: {e}")

async def esegui_ciclo(exchange):
    mercati = await mc.ottieni_mercati_piu_liquidi(exchange)
    for sym in mercati:
        await analizza_simbolo(exchange, sym)
        await asyncio.sleep(0.25)
