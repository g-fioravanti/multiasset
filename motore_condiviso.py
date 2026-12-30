import os
import csv
import json
import html
import math
import asyncio
import aiohttp
from datetime import datetime, timezone
import pandas as pd
from dotenv import load_dotenv

load_dotenv('API_deribit.env')

DERIBIT_ID = os.getenv('DERIBIT_CLIENT_ID')
DERIBIT_SECRET = os.getenv('DERIBIT_CLIENT_SECRET')
TELEGRAM_TOKEN = os.getenv('TELEGRAM_TOKEN')
TELEGRAM_CHAT_ID = os.getenv('TELEGRAM_CHAT_ID')
GOOGLE_SCRIPT_URL = os.getenv('GOOGLE_SCRIPT_URL')

# --- IMPOSTAZIONI GLOBALI PORTAFOGLIO ---
MODALITA_REALE = False                # False = Simulazione | True = Ordini veri
USA_TESTNET = False
VALUTA_REGOLAMENTO = 'USDC'
SIZE_NOZIONALE_USDC = 100.0

FILE_STORICO = 'storico_multistrategy.csv'
FILE_STATO = 'operazioni_multistrategy.json'
FILE_COMANDI = 'comandi_bot.json'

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

# --- GESTIONE TP1 + TRAILING PROGRESSIVO CONDIVISO ---
QUOTA_TP1 = 0.50
RAPPORTO_RR_TP1 = 1.5
TP1_MINIMO_PCT = 0.009
TP1_MASSIMO_PCT = 0.030
BUFFER_BREAKEVEN_PCT = 0.0020
FEE_TAKER_LATO_PCT = 0.035

TRAIL_ATR_BASE = 1.20
TRAIL_ATR_MEDIO = 0.90
TRAIL_ATR_STRETTO = 0.65

# --- MEMORIA CONDIVISA TRA TUTTI I BOT ---
segnali_inviati = set()
operazioni_attive = []
cache_ritorni_15m = {}
statistiche = {'vinte': 0, 'perse': 0, 'pnl_totale_pct': 0.0}

def ottieni_categoria_e_direzione_effettiva(symbol, direzione):
    base = symbol.split('/')[0].upper()
    categoria = CATEGORIA_ASSET.get(base, 'CRYPTO')
    dir_effettiva = 'SHORT' if (base in ASSET_INVERSI and direzione == 'LONG') else ('LONG' if base in ASSET_INVERSI else direzione)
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
        nome_strat = op.get('strategia', 'PULLBACK')
        ops_web.append({
            'symbol': f"[{nome_strat}] {op['symbol']}", 'direzione': op['direzione'],
            'categoria': op.get('categoria', 'CRYPTO'), 'ingresso': op['ingresso'],
            'attuale': px_attuale, 'tp1': op.get('tp1_prezzo'),
            'stop_loss': op['stop_loss'], 'pnl_pct': round(pnl_op, 2), 'tp1_raggiunto': op.get('tp1_raggiunto', False)
        })
    dati_stato = {
        'operazioni': ops_web,
        'statistiche': {
            'vinte': statistiche['vinte'], 'perse': statistiche['perse'],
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
                print(f"[Motore] Ripristinate {len(operazioni_attive)} operazioni attive.")
        except Exception:
            operazioni_attive = []

def inizializza_csv():
    if not os.path.exists(FILE_STORICO):
        with open(FILE_STORICO, mode='w', newline='', encoding='utf-8') as f:
            writer = csv.writer(f, delimiter=';')
            writer.writerow([
                'Data_Apertura', 'Data_Chiusura', 'Strategia', 'Simbolo', 'Timeframe',
                'Direzione', 'Ingresso_Book', 'TP1_Volatilita', 'Stop_Finale_Trailing',
                'Prezzo_Uscita_Book', 'Quota_Chiusa', 'Esito', 'Variazione_Pct'
            ])

def salva_esito_csv(op, prezzo_uscita, quota_pct, esito, variazione_pct):
    tp1_val = f"{op['tp1_prezzo']:.5f}" if op.get('tp1_prezzo') else "0.00000"
    strat = op.get('strategia', 'PULLBACK')
    with open(FILE_STORICO, mode='a', newline='', encoding='utf-8') as f:
        writer = csv.writer(f, delimiter=';')
        writer.writerow([
            op['data_apertura'], datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
            strat, op['symbol'], op['tf'], op['direzione'], f"{op['ingresso']:.5f}",
            tp1_val, f"{op['stop_loss']:.5f}", f"{prezzo_uscita:.5f}",
            f"{int(quota_pct*100)}%", esito, f"{variazione_pct:+.2f}%"
        ])
    asyncio.create_task(invia_google_sheets("CHIUSURA", {
        'ora': datetime.now().strftime('%d/%m %H:%M'), 'simbolo': f"[{strat}] {op['symbol']}",
        'direzione': op['direzione'], 'ingresso': round(op['ingresso'], 5),
        'uscita': round(prezzo_uscita, 5), 'esito': esito,
        'pnl_pct': round(variazione_pct, 2), 'equity': round(statistiche['pnl_totale_pct'], 2)
    }))
async def invia_telegram(messaggio):
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        return
    base_url = "https://api." + "telegram.org/bot"
    url = f"{base_url}{TELEGRAM_TOKEN}/sendMessage"
    payload = {"chat_id": TELEGRAM_CHAT_ID, "text": messaggio, "parse_mode": "HTML"}
    for _ in range(3):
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
        f"• [{p.get('strategia','PULLBACK')}] {html.escape(str(p['symbol']))} ({p['direzione']}) | In: {p['ingresso']:.5f} | SL: {p['stop_loss']:.5f}"
        for p in lista_ops
    ]
    return header + "\n" + "\n".join(righe)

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
        print(f"   ⚠️ Errore SL exchange su {symbol}: {e}")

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

async def ottieni_mercati_piu_liquidi(exchange, limite=NUMERO_ASSET_TOP, vol_min=VOLUME_MINIMO_USD):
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

async def registra_operazione_condivisa(exchange, strategia, tf, symbol, direzione, prezzo_book, stop_loss, atr, info_extra, ts, serie_ritorni=None):
    chiave = (strategia, symbol, tf, ts, direzione)
    if chiave in segnali_inviati:
        return

    # Controlla se c'è già una posizione aperta sullo stesso simbolo
    op_esistente = next((o for o in operazioni_attive if o['symbol'] == symbol), None)
    if op_esistente:
        if op_esistente['direzione'] == direzione:
            # Stessa direzione: evita lo stop loss aggiornando lo SL al nuovo livello di segnale
            segnali_inviati.add(chiave)
            vecchio_sl = op_esistente['stop_loss']
            op_esistente['stop_loss'] = stop_loss
            op_esistente['atr_ingresso'] = atr
            await piazza_o_aggiorna_sl_exchange(exchange, op_esistente)
            salva_stato_json()
            await invia_telegram(
                f"🔄 <b>[SL Rinforzato {strategia} {direzione}] {html.escape(str(symbol))}</b>\n"
                f"Nuovo segnale nella stessa direzione ➡️ SL spostato da {vecchio_sl:.5f} a <b>{stop_loss:.5f}</b> (Stop evitato)"
            )
        else:
            # Direzione opposta: ignora il nuovo segnale e lascia lavorare la posizione aperta
            print(f"   ⏭️ [{strategia}] {symbol} ({direzione}) ignorato: già aperta posizione {op_esistente['direzione']}")
        return

    consentito, motivo = verifica_limiti_portafoglio(symbol, direzione, serie_ritorni)
    if not consentito:
        print(f"   🛡️ [{strategia}] {symbol} ({direzione}) bloccato: {motivo}")
        return

    qty, min_amt = calcola_quantita_deribit(exchange, symbol, prezzo_book, SIZE_NOZIONALE_USDC)
    if MODALITA_REALE and qty <= 0:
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
            await invia_telegram(f"❌ <b>Errore Ordine [{strategia}] {symbol}:</b> {html.escape(str(e))}")
            return
    rischio_prezzo = abs(ingresso_effettivo - stop_loss)
    target_rr = rischio_prezzo * RAPPORTO_RR_TP1
    if direzione == 'LONG':
        tp1_prezzo = min(max(ingresso_effettivo + target_rr, ingresso_effettivo * (1 + TP1_MINIMO_PCT)), ingresso_effettivo * (1 + TP1_MASSIMO_PCT))
    else:
        tp1_prezzo = max(min(ingresso_effettivo - target_rr, ingresso_effettivo * (1 - TP1_MINIMO_PCT)), ingresso_effettivo * (1 - TP1_MASSIMO_PCT))
    categoria, _ = ottieni_categoria_e_direzione_effettiva(symbol, direzione)
    nuova_op = {
        'data_apertura': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        'strategia': strategia, 'symbol': symbol, 'tf': tf, 'direzione': direzione,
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
        f"{icona} <b>[{tag_modo} {strategia} {direzione}] {html.escape(str(symbol))}</b> [{categoria}]\n"
        f"📦 <b>Size:</b> {qty} (~{qty*ingresso_effettivo:.1f} USDC) | {info_extra}\n"
        f"⚡ <b>Ingresso:</b> {ingresso_effettivo:.5f} | 🛑 <b>SL:</b> {stop_loss:.5f} (-{rischio_pct:.2f}%)\n"
        f"💰 <b>TP1 (50% - R:R 1:1.5):</b> {tp1_prezzo:.5f} (+{tp1_pct:.2f}%)"
        f"{formatta_posizioni_aperte(operazioni_attive)}"
    )
