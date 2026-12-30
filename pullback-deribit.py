import os
import csv
import json
import html
import math
import asyncio
import aiohttp
from datetime import datetime, timezone
import ccxt.async_support as ccxt
import pandas as pd
from dotenv import load_dotenv

load_dotenv('API_deribit.env')

DERIBIT_ID = os.getenv('DERIBIT_CLIENT_ID')
DERIBIT_SECRET = os.getenv('DERIBIT_CLIENT_SECRET')
TELEGRAM_TOKEN = os.getenv('TELEGRAM_TOKEN')
TELEGRAM_CHAT_ID = os.getenv('TELEGRAM_CHAT_ID')
GOOGLE_SCRIPT_URL = os.getenv('GOOGLE_SCRIPT_URL')

# --- INTERRUTTORE MODALITÀ REALE ---
MODALITA_REALE = False                # False = Simulazione | True = Ordini veri
USA_TESTNET = False
VALUTA_REGOLAMENTO = 'USDC'
SIZE_NOZIONALE_USDC = 100.0

FILE_STORICO = 'storico_pullback.csv'
FILE_STATO = 'operazioni_pullback.json'
FILE_COMANDI = 'comandi_bot.json'

# --- FILTRI DI LIQUIDITÀ E ALLOCAZIONE PORTAFOGLIO ---
NUMERO_ASSET_TOP = 20
VOLUME_MINIMO_USD = 2_000_000
SPREAD_MASSIMO_PCT = 0.08

MAX_POSIZIONI_TOTALI = 8
LIMITI_CATEGORIA = {'CRYPTO': 4, 'INDICI_AZIONI': 2, 'COMMODITIES': 2}
MAX_STESSA_DIR_PER_CAT = {'CRYPTO': 3, 'INDICI_AZIONI': 2, 'COMMODITIES': 2}
CORRELAZIONE_MAX = 0.75
FINESTRA_CORRELAZIONE = 48

CATEGORIA_ASSET = {
    'QQQ': 'INDICI_AZIONI', 'SPY': 'INDICI_AZIONI', 'SPX': 'INDICI_AZIONI', 'NDX': 'INDICI_AZIONI',
    'NVDA': 'INDICI_AZIONI', 'AAPL': 'INDICI_AZIONI', 'TSLA': 'INDICI_AZIONI', 'MSFT': 'INDICI_AZIONI',
    'AMZN': 'INDICI_AZIONI', 'META': 'INDICI_AZIONI', 'GOOGL': 'INDICI_AZIONI',
    'SOXL': 'INDICI_AZIONI', 'SOXS': 'INDICI_AZIONI', 'SNXX': 'INDICI_AZIONI',
    'GOLD': 'COMMODITIES', 'SILVER': 'COMMODITIES',
    'BRENTOIL': 'COMMODITIES', 'WTI': 'COMMODITIES', 'NATGAS': 'COMMODITIES',
}
ASSET_INVERSI = {'SOXS'}
FESTIVI_TRADFI = {(12, 25), (12, 26), (1, 1), (7, 4)}

# --- PARAMETRI STRATEGIA PULLBACK (1H Trend + 15m Entry) ---
EMA_TREND_1H = 21
EMA_PULLBACK_15M = 21
RSI_PERIODO = 14
RSI_SOGLIA_LONG = 45
RSI_SOGLIA_SHORT = 55

MOLTIPLICATORE_ATR_SL = 0.6
SL_MINIMO_PCT = 0.006
SL_MASSIMO_PCT = 0.012
BUFFER_SL_BARRA_ATR = 0.20

# --- GESTIONE 50% TP (R:R 1:1.5) + 50% TRAILING PROGRESSIVO ---
QUOTA_TP1 = 0.50
RAPPORTO_RR_TP1 = 1.5
TP1_MINIMO_PCT = 0.009
TP1_MASSIMO_PCT = 0.030
BUFFER_BREAKEVEN_PCT = 0.0020
FEE_TAKER_LATO_PCT = 0.035

TRAIL_ATR_BASE = 1.20
TRAIL_ATR_MEDIO = 0.90
TRAIL_ATR_STRETTO = 0.65

segnali_inviati = set()
operazioni_attive = []
cache_ritorni_15m = {}
statistiche = {'vinte': 0, 'perse': 0, 'pnl_totale_pct': 0.0}

def ottieni_categoria_e_direzione_effettiva(symbol, direzione):
    base = symbol.split('/')[0].upper()
    categoria = CATEGORIA_ASSET.get(base, 'CRYPTO')
    dir_effettiva = direzione
    if base in ASSET_INVERSI:
        dir_effettiva = 'SHORT' if direzione == 'LONG' else 'LONG'
    return categoria, dir_effettiva

def mercato_sottostante_aperto(symbol):
    cat, _ = ottieni_categoria_e_direzione_effettiva(symbol, 'LONG')
    if cat == 'CRYPTO':
        return True
    now_utc = datetime.now(timezone.utc)
    weekday = now_utc.weekday()
    mese_giorno = (now_utc.month, now_utc.day)
    ora_dec = now_utc.hour + (now_utc.minute / 60.0)
    if weekday >= 5 or mese_giorno in FESTIVI_TRADFI:
        return False
    if mese_giorno in {(12, 24), (12, 31)} and ora_dec >= 18.0:
        return False
    if cat == 'INDICI_AZIONI':
        return 14.5 <= ora_dec <= 20.92
    if cat == 'COMMODITIES':
        return 1.0 <= ora_dec <= 20.92
    return True
def verifica_limiti_portafoglio(symbol, direzione, serie_ritorni_candidato=None):
    if len(operazioni_attive) >= MAX_POSIZIONI_TOTALI:
        return False, f"Limite globale posizioni raggiunto ({MAX_POSIZIONI_TOTALI})"
    cat_cand, dir_eff_cand = ottieni_categoria_e_direzione_effettiva(symbol, direzione)
    limite_cat = LIMITI_CATEGORIA.get(cat_cand, 4)
    limite_dir = MAX_STESSA_DIR_PER_CAT.get(cat_cand, 2)
    tot_categoria, stessa_dir_categoria = 0, 0
    for op in operazioni_attive:
        c_op, d_eff_op = ottieni_categoria_e_direzione_effettiva(op['symbol'], op['direzione'])
        if c_op == cat_cand:
            tot_categoria += 1
            if d_eff_op == dir_eff_cand:
                stessa_dir_categoria += 1
    if tot_categoria >= limite_cat:
        return False, f"Slot categoria {cat_cand} pieni ({tot_categoria}/{limite_cat})"
    if stessa_dir_categoria >= limite_dir:
        return False, f"Max {limite_dir} posizioni {dir_eff_cand} in {cat_cand}"
    if serie_ritorni_candidato is not None and len(serie_ritorni_candidato) >= 20:
        for op in operazioni_attive:
            serie_op = cache_ritorni_15m.get(op['symbol'])
            if serie_op is None or len(serie_op) < 20:
                continue
            df_align = pd.concat([serie_ritorni_candidato, serie_op], axis=1).dropna()
            if len(df_align) >= 20:
                corr = df_align.iloc[:, 0].corr(df_align.iloc[:, 1])
                segno_cand = 1 if direzione == 'LONG' else -1
                segno_op = 1 if op['direzione'] == 'LONG' else -1
                if (corr * segno_cand * segno_op) > CORRELAZIONE_MAX:
                    return False, f"Correlazione alta con {op['symbol']}"
    return True, "OK"

async def invia_google_sheets(tipo, dati):
    if not GOOGLE_SCRIPT_URL:
        return
    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(GOOGLE_SCRIPT_URL, json={"tipo": tipo, "dati": dati}, timeout=8) as resp:
                pass
    except Exception:
        pass

async def sincronizza_stato_web(prezzi_correnti=None):
    ops_web = []
    pnl_flottante = 0.0
    for op in operazioni_attive:
        px_attuale = op['ingresso']
        if prezzi_correnti and op['symbol'] in prezzi_correnti:
            px_attuale = prezzi_correnti[op['symbol']]
        var_g = ((px_attuale - op['ingresso']) / op['ingresso']) * 100 if op['direzione'] == 'LONG' else ((op['ingresso'] - px_attuale) / op['ingresso']) * 100
        quota_res = op.get('quota_residua', 1.0)
        pnl_op = var_g * quota_res
        pnl_flottante += pnl_op
        ops_web.append({
            'symbol': op['symbol'], 'direzione': op['direzione'], 'categoria': op.get('categoria', 'CRYPTO'),
            'ingresso': op['ingresso'], 'attuale': px_attuale, 'tp1': op.get('tp1_prezzo'),
            'stop_loss': op['stop_loss'], 'pnl_pct': round(pnl_op, 2), 'tp1_raggiunto': op.get('tp1_raggiunto', False)
        })
    dati_stato = {
        'operazioni': ops_web,
        'statistiche': {
            'vinte': statistiche['vinte'],
            'perse': statistiche['perse'],
            'pnl_realizzato': round(statistiche['pnl_totale_pct'], 2),
            'pnl_flottante': round(pnl_flottante, 2),
            'aggiornato_il': datetime.now().strftime('%H:%M:%S')
        }
    }
    await invia_google_sheets("STATO", dati_stato)

def salva_stato_json():
    with open(FILE_STATO, 'w', encoding='utf-8') as f:
        json.dump(operazioni_attive, f, indent=4)

def carica_stato_json():
    global operazioni_attive
    if os.path.exists(FILE_STATO):
        try:
            with open(FILE_STATO, 'r', encoding='utf-8') as f:
                operazioni_attive = json.load(f)
                print(f"[Pullback] Ripristinate {len(operazioni_attive)} operazioni attive.")
        except Exception as e:
            print(f"[Pullback] Errore lettura JSON: {e}")
            operazioni_attive = []

def inizializza_csv():
    if not os.path.exists(FILE_STORICO):
        with open(FILE_STORICO, mode='w', newline='', encoding='utf-8') as f:
            writer = csv.writer(f, delimiter=';')
            writer.writerow([
                'Data_Apertura', 'Data_Chiusura', 'Simbolo', 'Timeframe',
                'Direzione', 'Ingresso_Book', 'TP1_Volatilita', 'Stop_Finale_Trailing',
                'Prezzo_Uscita_Book', 'Quota_Chiusa', 'Esito', 'Variazione_Pct'
            ])

def salva_esito_csv(op, prezzo_uscita, quota_pct, esito, variazione_pct):
    tp1_val = f"{op['tp1_prezzo']:.5f}" if op.get('tp1_prezzo') else "0.00000"
    with open(FILE_STORICO, mode='a', newline='', encoding='utf-8') as f:
        writer = csv.writer(f, delimiter=';')
        writer.writerow([
            op['data_apertura'], datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
            op['symbol'], op['tf'], op['direzione'], f"{op['ingresso']:.5f}",
            tp1_val, f"{op['stop_loss']:.5f}", f"{prezzo_uscita:.5f}",
            f"{int(quota_pct*100)}%", esito, f"{variazione_pct:+.2f}%"
        ])
    asyncio.create_task(invia_google_sheets("CHIUSURA", {
        'ora': datetime.now().strftime('%d/%m %H:%M'), 'simbolo': op['symbol'],
        'direzione': op['direzione'], 'ingresso': round(op['ingresso'], 5),
        'uscita': round(prezzo_uscita, 5), 'esito': esito,
        'pnl_pct': round(variazione_pct, 2), 'equity': round(statistiche['pnl_totale_pct'], 2)
    }))
def calcola_quantita_deribit(exchange, symbol, prezzo_stimato, target_usdc):
    market = exchange.markets.get(symbol)
    if not market:
        return 0.0, 0.0
    min_amt = float((market.get('limits', {}).get('amount', {}).get('min')) or 0.0)
    step = float((market.get('precision', {}).get('amount')) or min_amt or 0.0001)
    qty_grezza = target_usdc / prezzo_stimato
    if step > 0:
        qty = math.floor(qty_grezza / step) * step
        qty = float(exchange.amount_to_precision(symbol, qty))
    else:
        qty = qty_grezza
    if qty < min_amt:
        if (min_amt * prezzo_stimato) <= (target_usdc * 1.25):
            qty = min_amt
        else:
            return 0.0, min_amt
    return qty, min_amt

async def piazza_o_aggiorna_sl_exchange(exchange, op):
    if not MODALITA_REALE or op.get('qty_residua', 0) <= 0:
        return
    symbol = op['symbol']
    side_chiusura = 'sell' if op['direzione'] == 'LONG' else 'buy'
    try:
        if op.get('sl_order_id'):
            try:
                await exchange.cancel_order(op['sl_order_id'], symbol)
            except Exception:
                pass
        sl_preciso = float(exchange.price_to_precision(symbol, op['stop_loss']))
        qty_precisa = float(exchange.amount_to_precision(symbol, op['qty_residua']))
        ordine_sl = await exchange.create_order(
            symbol, 'stop_market', side_chiusura, qty_precisa, None,
            {'triggerPrice': sl_preciso, 'trigger': 'mark_price', 'reduceOnly': True}
        )
        op['sl_order_id'] = ordine_sl.get('id')
    except Exception as e:
        print(f"   ⚠️ Errore aggiornamento SL exchange su {symbol}: {e}")

async def chiudi_quota_reale(exchange, op, qty_da_chiudere):
    if not MODALITA_REALE or qty_da_chiudere <= 0:
        return None
    symbol = op['symbol']
    side_chiusura = 'sell' if op['direzione'] == 'LONG' else 'buy'
    try:
        qty_precisa = float(exchange.amount_to_precision(symbol, qty_da_chiudere))
        ordine = await exchange.create_market_order(symbol, side_chiusura, qty_precisa, {'reduceOnly': True})
        return float(ordine.get('average') or ordine.get('price') or 0)
    except Exception as e:
        print(f"   ❌ Errore chiusura reale su {symbol}: {e}")
        return None

def formatta_posizioni_aperte(lista_ops):
    conteggi = {'CRYPTO': 0, 'INDICI_AZIONI': 0, 'COMMODITIES': 0}
    for p in lista_ops:
        cat, _ = ottieni_categoria_e_direzione_effettiva(p['symbol'], p['direzione'])
        conteggi[cat] = conteggi.get(cat, 0) + 1
    header = (
        f"\n\n📂 <b>Posizioni Aperte ({len(lista_ops)}/{MAX_POSIZIONI_TOTALI})</b> "
        f"[Crypto: {conteggi['CRYPTO']}/4 | Indici/Az: {conteggi['INDICI_AZIONI']}/2 | Comm: {conteggi['COMMODITIES']}/2]:"
    )
    if not lista_ops:
        return f"{header}\nNessuna"
    righe = [
        f"• {html.escape(str(p['symbol']))} ({p['direzione']}) | In: {p['ingresso']:.5f} | SL: {p['stop_loss']:.5f}"
        for p in lista_ops
    ]
    return header + "\n" + "\n".join(righe)

async def invia_telegram(messaggio):
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        return
    base_url = "https://api." + "telegram.org/bot"
    url = f"{base_url}{TELEGRAM_TOKEN}/sendMessage"
    payload = {"chat_id": TELEGRAM_CHAT_ID, "text": messaggio, "parse_mode": "HTML"}
    for tentativo in range(3):
        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(url, json=payload, timeout=10) as resp:
                    if resp.status == 200:
                        return
                    if resp.status == 429:
                        data = await resp.json()
                        await asyncio.sleep(data.get('parameters', {}).get('retry_after', 2))
                        continue
                    return
        except Exception:
            await asyncio.sleep(1.5)

def calcola_indicatori_pullback(df):
    df['EMA_21'] = df['close'].ewm(span=EMA_PULLBACK_15M, adjust=False).mean()
    delta = df['close'].diff()
    gain = delta.where(delta > 0, 0.0).ewm(alpha=1/RSI_PERIODO, min_periods=RSI_PERIODO, adjust=False).mean()
    loss = (-delta.where(delta < 0, 0.0)).ewm(alpha=1/RSI_PERIODO, min_periods=RSI_PERIODO, adjust=False).mean()
    df['RSI'] = 100 - (100 / (1 + (gain / loss)))
    high_low = df['high'] - df['low']
    high_close = (df['high'] - df['close'].shift()).abs()
    low_close = (df['low'] - df['close'].shift()).abs()
    tr = pd.concat([high_low, high_close, low_close], axis=1).max(axis=1)
    df['ATR_14'] = tr.ewm(alpha=1/14, min_periods=14, adjust=False).mean()
    dt_utc = pd.to_datetime(df['timestamp'], unit='ms', utc=True)
    df['date'] = dt_utc.dt.date
    df['hour_utc'] = dt_utc.dt.hour
    typical_price = (df['high'] + df['low'] + df['close']) / 3
    df['pv'] = typical_price * df['volume']
    df['VWAP'] = df.groupby('date')['pv'].cumsum() / df.groupby('date')['volume'].cumsum()
    return df

async def ottieni_mercati_piu_liquidi(exchange, limite=20, vol_min=2_000_000):
    if not exchange.markets:
        await exchange.load_markets()
    mappa_id_simbolo = {
        m['id']: sym for sym, m in exchange.markets.items()
        if m.get('swap') and m.get('linear') and m.get('settle') == VALUTA_REGOLAMENTO and m.get('active')
    }
    risposta = await exchange.public_get_get_book_summary_by_currency({'currency': VALUTA_REGOLAMENTO, 'kind': 'future'})
    riepiloghi = sorted(risposta.get('result', []), key=lambda x: float(x.get('volume_usd') or 0), reverse=True)
    top_simboli = []
    for item in riepiloghi:
        inst_name = item.get('instrument_name')
        vol_usd = float(item.get('volume_usd') or 0)
        if inst_name and vol_usd >= vol_min and inst_name in mappa_id_simbolo:
            top_simboli.append(mappa_id_simbolo[inst_name])
        if len(top_simboli) >= limite:
            break
    return top_simboli

async def verifica_trend_1h(exchange, symbol):
    try:
        ohlcv = await exchange.fetch_ohlcv(symbol, timeframe='1h', limit=60)
        if len(ohlcv) < EMA_TREND_1H + 5:
            return None
        df = pd.DataFrame(ohlcv, columns=['timestamp', 'open', 'high', 'low', 'close', 'volume'])
        df['EMA_21'] = df['close'].ewm(span=EMA_TREND_1H, adjust=False).mean()
        last_c, prev_c = df.iloc[-2], df.iloc[-3]
        pendenza_pct = ((last_c['EMA_21'] - prev_c['EMA_21']) / prev_c['EMA_21']) * 100
        if last_c['close'] > last_c['EMA_21'] and pendenza_pct > 0.10:
            return 'BULLISH'
        elif last_c['close'] < last_c['EMA_21'] and pendenza_pct < -0.10:
            return 'BEARISH'
    except Exception as e:
        if "10028" in str(e):
            await asyncio.sleep(2)
    return None

async def riduci_sl_su_rottura_barra_15m(exchange):
    if not operazioni_attive:
        return
    stato_modificato = False
    for op in operazioni_attive:
        if op.get('tp1_raggiunto'):
            continue
        try:
            ohlcv = await exchange.fetch_ohlcv(op['symbol'], timeframe='15m', limit=5)
            if len(ohlcv) < 4:
                continue
            df = pd.DataFrame(ohlcv, columns=['timestamp', 'open', 'high', 'low', 'close', 'volume'])
            ultima_chiusa = df.iloc[-2]
            precedente = df.iloc[-3]

            if op.get('ultima_barra_sl') == ultima_chiusa['timestamp']:
                continue

            buffer = op['atr_ingresso'] * BUFFER_SL_BARRA_ATR
            nuovo_sl = None

            if op['direzione'] == 'LONG':
                if ultima_chiusa['high'] > precedente['high']:
                    candidato_sl = ultima_chiusa['low'] - buffer
                    if candidato_sl > op['stop_loss']:
                        nuovo_sl = candidato_sl

            elif op['direzione'] == 'SHORT':
                if ultima_chiusa['low'] < precedente['low']:
                    candidato_sl = ultima_chiusa['high'] + buffer
                    if candidato_sl < op['stop_loss']:
                        nuovo_sl = candidato_sl

            op['ultima_barra_sl'] = ultima_chiusa['timestamp']
            stato_modificato = True

            if nuovo_sl is not None:
                vecchio_sl = op['stop_loss']
                op['stop_loss'] = nuovo_sl
                await piazza_o_aggiorna_sl_exchange(exchange, op)
                print(f"   🛡️ [SL Ridotto 15m] {op['symbol']} ({op['direzione']}): {vecchio_sl:.5f} ➡️ {nuovo_sl:.5f}")
                await invia_telegram(
                    f"🛡️ <b>[SL Ridotto 15m] {op['symbol']}</b> ({op['direzione']})\n"
                    f"Rottura barra 15m ➡️ Nuovo SL: {nuovo_sl:.5f} (era {vecchio_sl:.5f})"
                )
        except Exception as e:
            print(f"Errore riduzione SL barra 15m su {op.get('symbol')}: {e}")

    if stato_modificato:
        salva_stato_json()

def calcola_distanza_trailing_progressiva(op):
    atr = op['atr_ingresso']
    dist_tp1 = abs(op['tp1_prezzo'] - op['ingresso']) if op.get('tp1_prezzo') else (atr * RAPPORTO_RR_TP1)
    guadagno_picco = abs(op['picco_prezzo'] - op['ingresso'])
    if guadagno_picco >= (dist_tp1 * 2.2):
        molt = TRAIL_ATR_STRETTO
    elif guadagno_picco >= (dist_tp1 * 1.5):
        molt = TRAIL_ATR_MEDIO
    else:
        molt = TRAIL_ATR_BASE
    return atr * molt

async def gestisci_trailing_stop(exchange):
    if not operazioni_attive:
        return
    try:
        if not exchange.markets:
            await exchange.load_markets()
        risposta = await exchange.public_get_get_book_summary_by_currency({'currency': VALUTA_REGOLAMENTO, 'kind': 'future'})
        prezzi_live = {
            item['instrument_name']: (float(item['bid_price']), float(item['ask_price']))
            for item in risposta.get('result', [])
            if item.get('instrument_name') and item.get('bid_price') is not None and item.get('ask_price') is not None
        }
    except Exception as e:
        print(f"Errore lettura prezzi: {e}")
        return

    da_rimuovere = []
    stato_modificato = False

    for op in operazioni_attive:
        try:
            inst_id = exchange.markets.get(op['symbol'], {}).get('id')
            if not inst_id or inst_id not in prezzi_live:
                continue
            best_bid, best_ask = prezzi_live[inst_id]
            if best_bid <= 0 or best_ask <= 0:
                continue

            esito_finale, prezzo_uscita, var_pct_grezza = None, None, 0.0
            sl_aggiornato = False

            if op['direzione'] == 'LONG':
                if best_bid > op['picco_prezzo']:
                    op['picco_prezzo'] = best_bid

                if not op.get('tp1_raggiunto') and op.get('tp1_prezzo') and best_bid >= op['tp1_prezzo']:
                    qty_tot = op.get('qty_residua', 0)
                    min_amt = op.get('min_amt', 0)
                    qty_tp1 = float(exchange.amount_to_precision(op['symbol'], qty_tot * QUOTA_TP1)) if qty_tot > 0 else 0

                    op['tp1_raggiunto'] = True
                    op['stop_loss'] = max(op['stop_loss'], op['ingresso'] * (1 + BUFFER_BREAKEVEN_PCT))
                    sl_aggiornato = True
                    stato_modificato = True

                    if not MODALITA_REALE or (qty_tp1 >= min_amt and (qty_tot - qty_tp1) >= min_amt):
                        px_tp1 = await chiudi_quota_reale(exchange, op, qty_tp1) or best_bid
                        op['qty_residua'] = round(qty_tot - qty_tp1, 8)
                        op['quota_residua'] = 1.0 - QUOTA_TP1
                        var_tp1 = ((px_tp1 - op['ingresso']) / op['ingresso']) * 100
                        pnl_pond = (var_tp1 * QUOTA_TP1) - ((FEE_TAKER_LATO_PCT * 2) * QUOTA_TP1)
                        statistiche['pnl_totale_pct'] += pnl_pond
                        salva_esito_csv(op, px_tp1, QUOTA_TP1, "TP1 VOLATILITA", pnl_pond)
                        await invia_telegram(f"💰✅ <b>[TP1 50%] {op['symbol']}</b> Out: {px_tp1:.5f} ({pnl_pond:+.2f}% netto) ➡️ BE + Trail")

                if op.get('tp1_raggiunto'):
                    nuovo_sl = best_bid - calcola_distanza_trailing_progressiva(op)
                    if nuovo_sl > op['stop_loss']:
                        op['stop_loss'] = nuovo_sl
                        sl_aggiornato = True
                        stato_modificato = True

                if sl_aggiornato:
                    await piazza_o_aggiorna_sl_exchange(exchange, op)

                if best_bid <= op['stop_loss']:
                    px_reale = await chiudi_quota_reale(exchange, op, op.get('qty_residua', 0))
                    prezzo_uscita = px_reale if (px_reale and px_reale > 0) else best_bid
                    var_pct_grezza = ((prezzo_uscita - op['ingresso']) / op['ingresso']) * 100
                    esito_finale = 'VINTA (Trailing 50%)' if op.get('tp1_raggiunto') else ('VINTA (Trailing BE)' if var_pct_grezza > 0 else 'PERSA (SL Pullback)')
            elif op['direzione'] == 'SHORT':
                if best_ask < op['picco_prezzo']:
                    op['picco_prezzo'] = best_ask

                if not op.get('tp1_raggiunto') and op.get('tp1_prezzo') and best_ask <= op['tp1_prezzo']:
                    qty_tot = op.get('qty_residua', 0)
                    min_amt = op.get('min_amt', 0)
                    qty_tp1 = float(exchange.amount_to_precision(op['symbol'], qty_tot * QUOTA_TP1)) if qty_tot > 0 else 0

                    op['tp1_raggiunto'] = True
                    op['stop_loss'] = min(op['stop_loss'], op['ingresso'] * (1 - BUFFER_BREAKEVEN_PCT))
                    sl_aggiornato = True
                    stato_modificato = True

                    if not MODALITA_REALE or (qty_tp1 >= min_amt and (qty_tot - qty_tp1) >= min_amt):
                        px_tp1 = await chiudi_quota_reale(exchange, op, qty_tp1) or best_ask
                        op['qty_residua'] = round(qty_tot - qty_tp1, 8)
                        op['quota_residua'] = 1.0 - QUOTA_TP1
                        var_tp1 = ((op['ingresso'] - px_tp1) / op['ingresso']) * 100
                        pnl_pond = (var_tp1 * QUOTA_TP1) - ((FEE_TAKER_LATO_PCT * 2) * QUOTA_TP1)
                        statistiche['pnl_totale_pct'] += pnl_pond
                        salva_esito_csv(op, px_tp1, QUOTA_TP1, "TP1 VOLATILITA", pnl_pond)
                        await invia_telegram(f"💰✅ <b>[TP1 50%] {op['symbol']}</b> Out: {px_tp1:.5f} ({pnl_pond:+.2f}% netto) ➡️ BE + Trail")

                if op.get('tp1_raggiunto'):
                    nuovo_sl = best_ask + calcola_distanza_trailing_progressiva(op)
                    if nuovo_sl < op['stop_loss']:
                        op['stop_loss'] = nuovo_sl
                        sl_aggiornato = True
                        stato_modificato = True

                if sl_aggiornato:
                    await piazza_o_aggiorna_sl_exchange(exchange, op)

                if best_ask >= op['stop_loss']:
                    px_reale = await chiudi_quota_reale(exchange, op, op.get('qty_residua', 0))
                    prezzo_uscita = px_reale if (px_reale and px_reale > 0) else best_ask
                    var_pct_grezza = ((op['ingresso'] - prezzo_uscita) / op['ingresso']) * 100
                    esito_finale = 'VINTA (Trailing 50%)' if op.get('tp1_raggiunto') else ('VINTA (Trailing BE)' if var_pct_grezza > 0 else 'PERSA (SL Pullback)')

            if esito_finale:
                if MODALITA_REALE and op.get('sl_order_id'):
                    try:
                        await exchange.cancel_order(op['sl_order_id'], op['symbol'])
                    except Exception:
                        pass
                da_rimuovere.append(op)
                stato_modificato = True
                quota_chiusa = op.get('quota_residua', 1.0)
                pnl_residuo = (var_pct_grezza * quota_chiusa) - ((FEE_TAKER_LATO_PCT * 2) * quota_chiusa)
                is_vinta = op.get('tp1_raggiunto') or (pnl_residuo > 0)
                statistiche['vinte' if is_vinta else 'perse'] += 1
                statistiche['pnl_totale_pct'] += pnl_residuo
                salva_esito_csv(op, prezzo_uscita, quota_chiusa, esito_finale, pnl_residuo)
                rimanenti = [p for p in operazioni_attive if p not in da_rimuovere]
                icona = "🎯✅" if is_vinta else "❌"
                tp_ref = f" | TP1: {op['tp1_prezzo']:.5f}" if op.get('tp1_prezzo') else ""
                await invia_telegram(
                    f"{icona} <b>CHIUSURA: {esito_finale}</b> | {op['symbol']} ({op['direzione']})\n"
                    f"In: {op['ingresso']:.5f}{tp_ref} ➡️ Out: {prezzo_uscita:.5f} ({pnl_residuo:+.2f}% netto)"
                    f"{formatta_posizioni_aperte(rimanenti)}"
                )
        except Exception as e:
            print(f"Errore trailing {op.get('symbol')}: {e}")

    for op in da_rimuovere:
        operazioni_attive.remove(op)
    if stato_modificato:
        salva_stato_json()
async def esegui_comandi_dashboard(exchange):
    if not os.path.exists(FILE_COMANDI):
        return False
    try:
        with open(FILE_COMANDI, 'r', encoding='utf-8') as f:
            dati = json.load(f)
    except Exception:
        return False

    coda = dati.get('coda', [])
    if coda:
        risposta = await exchange.public_get_get_book_summary_by_currency({'currency': VALUTA_REGOLAMENTO, 'kind': 'future'})
        prezzi = {i['instrument_name']: (float(i.get('bid_price') or 0), float(i.get('ask_price') or 0)) for i in risposta.get('result', [])}
        stato_mod = False
        for cmd in coda:
            sym, azione = cmd.get('symbol'), cmd.get('azione')
            op = next((o for o in operazioni_attive if o['symbol'] == sym), None)
            if not op:
                continue
            if azione == 'BREAKEVEN':
                be_px = op['ingresso'] * (1 + BUFFER_BREAKEVEN_PCT) if op['direzione'] == 'LONG' else op['ingresso'] * (1 - BUFFER_BREAKEVEN_PCT)
                op['stop_loss'] = max(op['stop_loss'], be_px) if op['direzione'] == 'LONG' else min(op['stop_loss'], be_px)
                await piazza_o_aggiorna_sl_exchange(exchange, op)
                stato_mod = True
                await invia_telegram(f"🛡️ <b>[WEB] Breakeven</b> su {sym} ➡️ SL: {op['stop_loss']:.5f}")
            elif azione == 'CHIUDI':
                if MODALITA_REALE and op.get('sl_order_id'):
                    try:
                        await exchange.cancel_order(op['sl_order_id'], sym)
                    except Exception:
                        pass
                px_reale = await chiudi_quota_reale(exchange, op, op.get('qty_residua', 0))
                inst_id = exchange.markets.get(sym, {}).get('id')
                bid, ask = prezzi.get(inst_id, (0, 0))
                prezzo_out = px_reale if (px_reale and px_reale > 0) else (bid if op['direzione'] == 'LONG' else ask)
                if prezzo_out > 0:
                    var_g = ((prezzo_out - op['ingresso']) / op['ingresso']) * 100 if op['direzione'] == 'LONG' else ((op['ingresso'] - prezzo_out) / op['ingresso']) * 100
                    quota_c = op.get('quota_residua', 1.0)
                    pnl_res = (var_g * quota_c) - ((FEE_TAKER_LATO_PCT * 2) * quota_c)
                    statistiche['vinte' if pnl_res > 0 else 'perse'] += 1
                    statistiche['pnl_totale_pct'] += pnl_res
                    salva_esito_csv(op, prezzo_out, quota_c, 'CHIUSURA MANUALE WEB', pnl_res)
                    operazioni_attive.remove(op)
                    stato_mod = True
                    await invia_telegram(f"🖱️ <b>[WEB] Chiusura manuale</b> {sym} a {prezzo_out:.5f} ({pnl_res:+.2f}% netto)")
        dati['coda'] = []
        with open(FILE_COMANDI, 'w', encoding='utf-8') as f:
            json.dump(dati, f, indent=4)
        if stato_mod:
            salva_stato_json()
    return dati.get('pausa', False)
async def registra_operazione(exchange, symbol, direzione, prezzo_book, stop_loss, atr, ema21, liv, rsi, spread_pct, ts, serie_ritorni):
    consentito, motivo = verifica_limiti_portafoglio(symbol, direzione, serie_ritorni)
    if not consentito:
        print(f"   🛡️ {symbol} ({direzione}) bloccato: {motivo}")
        return

    chiave = (symbol, '15m', ts, direzione)
    if chiave in segnali_inviati:
        return

    qty, min_amt = calcola_quantita_deribit(exchange, symbol, prezzo_book, SIZE_NOZIONALE_USDC)
    if MODALITA_REALE and qty <= 0:
        print(f"   ⚠️ {symbol} saltato: size {SIZE_NOZIONALE_USDC}$ inferiore al lotto minimo Deribit ({min_amt})")
        return

    segnali_inviati.add(chiave)
    ingresso_effettivo = prezzo_book

    if MODALITA_REALE:
        try:
            side = 'buy' if direzione == 'LONG' else 'sell'
            ordine = await exchange.create_market_order(symbol, side, qty)
            if ordine.get('average') and float(ordine['average']) > 0:
                ingresso_effettivo = float(ordine['average'])
            qty = float(ordine.get('filled') or qty)
        except Exception as e:
            print(f"   ❌ Ordine reale rifiutato su {symbol}: {e}")
            await invia_telegram(f"❌ <b>Errore Ordine Reale {symbol}:</b> {html.escape(str(e))}")
            return

    rischio_prezzo = abs(ingresso_effettivo - stop_loss)
    target_rr = rischio_prezzo * RAPPORTO_RR_TP1

    if direzione == 'LONG':
        tp_grezzo = ingresso_effettivo + target_rr
        tp1_prezzo = min(max(tp_grezzo, ingresso_effettivo * (1 + TP1_MINIMO_PCT)), ingresso_effettivo * (1 + TP1_MASSIMO_PCT))
    else:
        tp_grezzo = ingresso_effettivo - target_rr
        tp1_prezzo = max(min(tp_grezzo, ingresso_effettivo * (1 - TP1_MINIMO_PCT)), ingresso_effettivo * (1 - TP1_MASSIMO_PCT))

    categoria, _ = ottieni_categoria_e_direzione_effettiva(symbol, direzione)
    nuova_op = {
        'data_apertura': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        'symbol': symbol, 'tf': '15m', 'direzione': direzione,
        'categoria': categoria, 'ingresso': ingresso_effettivo, 'stop_loss': stop_loss,
        'tp1_prezzo': tp1_prezzo, 'tp1_raggiunto': False, 'quota_residua': 1.0,
        'qty_residua': qty, 'min_amt': min_amt, 'sl_order_id': None,
        'picco_prezzo': ingresso_effettivo, 'atr_ingresso': atr
    }
    await piazza_o_aggiorna_sl_exchange(exchange, nuova_op)
    operazioni_attive.append(nuova_op)
    salva_stato_json()

    rischio_pct = (rischio_prezzo / ingresso_effettivo) * 100
    tp1_pct = abs((tp1_prezzo - ingresso_effettivo) / ingresso_effettivo) * 100
    icona = "🎯🟢" if direzione == 'LONG' else "🎯🔴"
    tag_modo = "REALE" if MODALITA_REALE else "SIM"
    await invia_telegram(
        f"{icona} <b>[{tag_modo} {direzione}] {html.escape(str(symbol))}</b> [{categoria}]\n"
        f"📦 <b>Size:</b> {qty} (~{qty*ingresso_effettivo:.1f} USDC) | {liv} | RSI: {rsi:.1f}\n"
        f"⚡ <b>Ingresso:</b> {ingresso_effettivo:.5f} | 🛑 <b>SL:</b> {stop_loss:.5f} (-{rischio_pct:.2f}%)\n"
        f"💰 <b>TP1 (50% - R:R 1:1.5):</b> {tp1_prezzo:.5f} (+{tp1_pct:.2f}%) ➡️ Trail {TRAIL_ATR_BASE}x→{TRAIL_ATR_STRETTO}x"
        f"{formatta_posizioni_aperte(operazioni_attive)}"
    )

async def controlla_book_e_spread(exchange, symbol):
    ob = await exchange.fetch_order_book(symbol, limit=5)
    best_bid = ob['bids'][0][0] if ob['bids'] else None
    best_ask = ob['asks'][0][0] if ob['asks'] else None
    if not best_bid or not best_ask or best_bid <= 0:
        return None, None, None
    spread_pct = ((best_ask - best_bid) / best_bid) * 100
    if spread_pct > SPREAD_MASSIMO_PCT:
        return None, None, None
    return best_bid, best_ask, spread_pct
async def analizza_pullback_15m(exchange, symbol, trend_1h):
    try:
        ohlcv = await exchange.fetch_ohlcv(symbol, timeframe='15m', limit=120)
        if len(ohlcv) < 55:
            return
        df = calcola_indicatori_pullback(pd.DataFrame(ohlcv, columns=['timestamp', 'open', 'high', 'low', 'close', 'volume']))
        serie_ret = df.iloc[:-1].set_index('timestamp')['close'].pct_change().tail(FINESTRA_CORRELAZIONE)
        cache_ritorni_15m[symbol] = serie_ret

        if any(op['symbol'] == symbol for op in operazioni_attive):
            return

        curr, prev = df.iloc[-2], df.iloc[-3]
        atr, ema21 = curr['ATR_14'], curr['EMA_21']
        vwap_valido = curr['hour_utc'] >= 2

        if trend_1h == 'BULLISH':
            tocco_ema = prev['low'] <= prev['EMA_21'] or curr['low'] <= ema21
            tocco_vwap = vwap_valido and (prev['low'] <= prev['VWAP'] or curr['low'] <= curr['VWAP'])
            if (tocco_ema or tocco_vwap) and (curr['close'] > curr['open']) and (curr['close'] > prev['high']) and (curr['RSI'] > RSI_SOGLIA_LONG) and (curr['RSI'] > prev['RSI']):
                consentito, _ = verifica_limiti_portafoglio(symbol, 'LONG', serie_ret)
                if not consentito:
                    return
                best_bid, best_ask, spread_pct = await controlla_book_e_spread(exchange, symbol)
                if not best_ask:
                    return
                min_swing = min(curr['low'], prev['low'])
                sl_grezzo = min_swing - (atr * MOLTIPLICATORE_ATR_SL)
                sl_min = best_ask * (1 - SL_MASSIMO_PCT)
                sl_max = best_ask * (1 - SL_MINIMO_PCT)
                stop_loss = min(max(sl_grezzo, sl_min), sl_max)
                liv = "EMA21+VWAP" if (tocco_ema and tocco_vwap) else ("VWAP" if tocco_vwap else "EMA21")
                await registra_operazione(exchange, symbol, 'LONG', best_ask, stop_loss, atr, ema21, liv, curr['RSI'], spread_pct, curr['timestamp'], serie_ret)

        elif trend_1h == 'BEARISH':
            tocco_ema = prev['high'] >= prev['EMA_21'] or curr['high'] >= ema21
            tocco_vwap = vwap_valido and (prev['high'] >= prev['VWAP'] or curr['high'] >= curr['VWAP'])
            if (tocco_ema or tocco_vwap) and (curr['close'] < curr['open']) and (curr['close'] < prev['low']) and (curr['RSI'] < RSI_SOGLIA_SHORT) and (curr['RSI'] < prev['RSI']):
                consentito, _ = verifica_limiti_portafoglio(symbol, 'SHORT', serie_ret)
                if not consentito:
                    return
                best_bid, best_ask, spread_pct = await controlla_book_e_spread(exchange, symbol)
                if not best_bid:
                    return
                max_swing = max(curr['high'], prev['high'])
                sl_grezzo = max_swing + (atr * MOLTIPLICATORE_ATR_SL)
                sl_max = best_bid * (1 + SL_MASSIMO_PCT)
                sl_min = best_bid * (1 + SL_MINIMO_PCT)
                stop_loss = max(min(sl_grezzo, sl_max), sl_min)
                liv = "EMA21+VWAP" if (tocco_ema and tocco_vwap) else ("VWAP" if tocco_vwap else "EMA21")
                await registra_operazione(exchange, symbol, 'SHORT', best_bid, stop_loss, atr, ema21, liv, curr['RSI'], spread_pct, curr['timestamp'], serie_ret)
    except Exception as e:
        print(f"Errore analisi 15m {symbol}: {e}")

    async def main():
    inizializza_csv()
    carica_stato_json()
    exchange = ccxt.deribit({
        'apiKey': DERIBIT_ID,
        'secret': DERIBIT_SECRET,
        'enableRateLimit': True,
        'options': {'defaultType': 'swap'}
    })
    if USA_TESTNET:
        exchange.set_sandbox_mode(True)

    print(f"🚀 Avvio Deribit Pullback Bot [Modalità: {'REALE' if MODALITA_REALE else 'SIMULAZIONE'} | R:R 1:{RAPPORTO_RR_TP1}]")
    ultimo_scan_candele = 0
    ultimo_sync_web = 0
    try:
        from aiohttp import web
        async def ping(request):
            return web.Response(text="Bot attivo!")
        app_web = web.Application()
        app_web.router.add_get('/', ping)
        runner = web.AppRunner(app_web)
        await runner.setup()
        await web.TCPSite(runner, '0.0.0.0', int(os.environ.get("PORT", 10000))).start()

        await exchange.load_markets()
        while True:
            in_pausa = await esegui_comandi_dashboard(exchange)
            await gestisci_trailing_stop(exchange)
            await riduci_sl_su_rottura_barra_15m(exchange)

            now_ts = datetime.now(timezone.utc).timestamp()
            if not in_pausa and (now_ts - ultimo_scan_candele >= 60):
                ultimo_scan_candele = now_ts
                mercati = await ottieni_mercati_piu_liquidi(exchange, NUMERO_ASSET_TOP, VOLUME_MINIMO_USD)
                for sym in mercati:
                    if not mercato_sottostante_aperto(sym):
                        continue
                    trend = await verifica_trend_1h(exchange, sym)
                    if trend:
                        await analizza_pullback_15m(exchange, sym, trend)
                    await asyncio.sleep(0.25)

            if GOOGLE_SCRIPT_URL and (now_ts - ultimo_sync_web >= 15):
                ultimo_sync_web = now_ts
                mappa_px = {}
                try:
                    risp_px = await exchange.public_get_get_book_summary_by_currency({'currency': VALUTA_REGOLAMENTO, 'kind': 'future'})
                    for item in risp_px.get('result', []):
                        inst = item.get('instrument_name')
                        px = item.get('mark_price') or item.get('bid_price')
                        if inst and px:
                            for sym, m in exchange.markets.items():
                                if m.get('id') == inst:
                                    mappa_px[sym] = float(px)
                                    break
                except Exception as e_px:
                    print(f"Errore lettura prezzi web: {e_px}")

                await sincronizza_stato_web(mappa_px)

                try:
                    async with aiohttp.ClientSession() as s_cmd:
                        async with s_cmd.get(f"{GOOGLE_SCRIPT_URL}?azione=LEGGI_COMANDI", timeout=6) as r_cmd:
                            if r_cmd.status == 200:
                                comandi_web = await r_cmd.json(content_type=None)
                                if comandi_web:
                                    dati_f = {'pausa': in_pausa, 'coda': comandi_web}
                                    with open(FILE_COMANDI, 'w', encoding='utf-8') as fc:
                                        json.dump(dati_f, fc)
                except Exception:
                    pass

            await asyncio.sleep(3)
    except KeyboardInterrupt:
        print("Arresto manuale del bot.")
    finally:
        await exchange.close()

if __name__ == "__main__":
    asyncio.run(main())
