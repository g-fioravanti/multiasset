import os
import json
import pandas as pd
import motore_condiviso as mc

def calcola_distanza_trailing_progressiva(op):
    atr = op['atr_ingresso']
    dist_tp1 = abs(op['tp1_prezzo'] - op['ingresso']) if op.get('tp1_prezzo') else (atr * mc.RAPPORTO_RR_TP1)
    guadagno_picco = abs(op['picco_prezzo'] - op['ingresso'])
    if guadagno_picco >= (dist_tp1 * 2.2):
        molt = mc.TRAIL_ATR_STRETTO
    elif guadagno_picco >= (dist_tp1 * 1.5):
        molt = mc.TRAIL_ATR_MEDIO
    else:
        molt = mc.TRAIL_ATR_BASE
    return atr * molt

async def riduci_sl_su_rottura_barra_15m(exchange):
    if not mc.operazioni_attive:
        return
    stato_modificato = False
    for op in mc.operazioni_attive:
        if op.get('tp1_raggiunto'):
            continue
        try:
            ohlcv = await exchange.fetch_ohlcv(op['symbol'], timeframe='15m', limit=5)
            if len(ohlcv) < 4:
                continue
            df = pd.DataFrame(ohlcv, columns=['timestamp', 'open', 'high', 'low', 'close', 'volume'])
            ultima_chiusa, precedente = df.iloc[-2], df.iloc[-3]
            if op.get('ultima_barra_sl') == ultima_chiusa['timestamp']:
                continue
            buffer = op['atr_ingresso'] * mc.BUFFER_SL_BARRA_ATR
            nuovo_sl = None
            if op['direzione'] == 'LONG' and ultima_chiusa['high'] > precedente['high']:
                cand = ultima_chiusa['low'] - buffer
                if cand > op['stop_loss']:
                    nuovo_sl = cand
            elif op['direzione'] == 'SHORT' and ultima_chiusa['low'] < precedente['low']:
                cand = ultima_chiusa['high'] + buffer
                if cand < op['stop_loss']:
                    nuovo_sl = cand
            op['ultima_barra_sl'] = ultima_chiusa['timestamp']
            stato_modificato = True
            if nuovo_sl is not None:
                vecchio_sl = op['stop_loss']
                op['stop_loss'] = nuovo_sl
                await mc.piazza_o_aggiorna_sl_exchange(exchange, op)
                await mc.invia_telegram(f"🛡️ <b>[SL 15m] {op['symbol']}</b> ➡️ Nuovo SL: {nuovo_sl:.5f} (era {vecchio_sl:.5f})")
        except Exception:
            pass
    if stato_modificato:
        mc.salva_stato_json()
async def gestisci_trailing_stop(exchange):
    if not mc.operazioni_attive:
        return
    try:
        if not exchange.markets:
            await exchange.load_markets()
        risposta = await exchange.public_get_get_book_summary_by_currency({'currency': mc.VALUTA_REGOLAMENTO, 'kind': 'future'})
        prezzi_live = {
            item['instrument_name']: (float(item['bid_price']), float(item['ask_price']))
            for item in risposta.get('result', [])
            if item.get('instrument_name') and item.get('bid_price') and item.get('ask_price')
        }
    except Exception:
        return

    da_rimuovere = []
    stato_modificato = False

    for op in mc.operazioni_attive:
        try:
            inst_id = exchange.markets.get(op['symbol'], {}).get('id')
            if not inst_id or inst_id not in prezzi_live:
                continue
            best_bid, best_ask = prezzi_live[inst_id]
            esito_finale, prezzo_uscita, var_pct_grezza, sl_aggiornato = None, None, 0.0, False
            strat = op.get('strategia', 'PULLBACK')

            if op['direzione'] == 'LONG':
                if best_bid > op['picco_prezzo']:
                    op['picco_prezzo'] = best_bid
                if not op.get('tp1_raggiunto') and op.get('tp1_prezzo') and best_bid >= op['tp1_prezzo']:
                    qty_tot, min_amt = op.get('qty_residua', 0), op.get('min_amt', 0)
                    qty_tp1 = float(exchange.amount_to_precision(op['symbol'], qty_tot * mc.QUOTA_TP1)) if qty_tot > 0 else 0
                    op['tp1_raggiunto'] = True
                    op['stop_loss'] = max(op['stop_loss'], op['ingresso'] * (1 + mc.BUFFER_BREAKEVEN_PCT))
                    sl_aggiornato = stato_modificato = True
                    if not mc.MODALITA_REALE or (qty_tp1 >= min_amt and (qty_tot - qty_tp1) >= min_amt):
                        px_tp1 = await mc.chiudi_quota_reale(exchange, op, qty_tp1) or best_bid
                        op['qty_residua'] = round(qty_tot - qty_tp1, 8)
                        op['quota_residua'] = 1.0 - mc.QUOTA_TP1
                        pnl_pond = (((px_tp1 - op['ingresso']) / op['ingresso']) * 100 * mc.QUOTA_TP1) - ((mc.FEE_TAKER_LATO_PCT * 2) * mc.QUOTA_TP1)
                        mc.statistiche['pnl_totale_pct'] += pnl_pond
                        mc.salva_esito_csv(op, px_tp1, mc.QUOTA_TP1, "TP1 VOLATILITA", pnl_pond)
                        await mc.invia_telegram(f"💰✅ <b>[TP1 50% {strat}] {op['symbol']}</b> Out: {px_tp1:.5f} ({pnl_pond:+.2f}%)")
                if op.get('tp1_raggiunto'):
                    nuovo_sl = best_bid - calcola_distanza_trailing_progressiva(op)
                    if nuovo_sl > op['stop_loss']:
                        op['stop_loss'] = nuovo_sl
                        sl_aggiornato = stato_modificato = True
                if sl_aggiornato:
                    await mc.piazza_o_aggiorna_sl_exchange(exchange, op)
                if best_bid <= op['stop_loss']:
                    px_reale = await mc.chiudi_quota_reale(exchange, op, op.get('qty_residua', 0))
                    prezzo_uscita = px_reale if (px_reale and px_reale > 0) else best_bid
                    var_pct_grezza = ((prezzo_uscita - op['ingresso']) / op['ingresso']) * 100
                    esito_finale = 'VINTA (Trailing 50%)' if op.get('tp1_raggiunto') else ('VINTA (Trailing BE)' if var_pct_grezza > 0 else 'PERSA (SL)')
            elif op['direzione'] == 'SHORT':
                if best_ask < op['picco_prezzo']:
                    op['picco_prezzo'] = best_ask
                if not op.get('tp1_raggiunto') and op.get('tp1_prezzo') and best_ask <= op['tp1_prezzo']:
                    qty_tot, min_amt = op.get('qty_residua', 0), op.get('min_amt', 0)
                    qty_tp1 = float(exchange.amount_to_precision(op['symbol'], qty_tot * mc.QUOTA_TP1)) if qty_tot > 0 else 0
                    op['tp1_raggiunto'] = True
                    op['stop_loss'] = min(op['stop_loss'], op['ingresso'] * (1 - mc.BUFFER_BREAKEVEN_PCT))
                    sl_aggiornato = stato_modificato = True
                    if not mc.MODALITA_REALE or (qty_tp1 >= min_amt and (qty_tot - qty_tp1) >= min_amt):
                        px_tp1 = await mc.chiudi_quota_reale(exchange, op, qty_tp1) or best_ask
                        op['qty_residua'] = round(qty_tot - qty_tp1, 8)
                        op['quota_residua'] = 1.0 - mc.QUOTA_TP1
                        pnl_pond = (((op['ingresso'] - px_tp1) / op['ingresso']) * 100 * mc.QUOTA_TP1) - ((mc.FEE_TAKER_LATO_PCT * 2) * mc.QUOTA_TP1)
                        mc.statistiche['pnl_totale_pct'] += pnl_pond
                        mc.salva_esito_csv(op, px_tp1, mc.QUOTA_TP1, "TP1 VOLATILITA", pnl_pond)
                        await mc.invia_telegram(f"💰✅ <b>[TP1 50% {strat}] {op['symbol']}</b> Out: {px_tp1:.5f} ({pnl_pond:+.2f}%)")
                if op.get('tp1_raggiunto'):
                    nuovo_sl = best_ask + calcola_distanza_trailing_progressiva(op)
                    if nuovo_sl < op['stop_loss']:
                        op['stop_loss'] = nuovo_sl
                        sl_aggiornato = stato_modificato = True
                if sl_aggiornato:
                    await mc.piazza_o_aggiorna_sl_exchange(exchange, op)
                if best_ask >= op['stop_loss']:
                    px_reale = await mc.chiudi_quota_reale(exchange, op, op.get('qty_residua', 0))
                    prezzo_uscita = px_reale if (px_reale and px_reale > 0) else best_ask
                    var_pct_grezza = ((op['ingresso'] - prezzo_uscita) / op['ingresso']) * 100
                    esito_finale = 'VINTA (Trailing 50%)' if op.get('tp1_raggiunto') else ('VINTA (Trailing BE)' if var_pct_grezza > 0 else 'PERSA (SL)')

            if esito_finale:
                if mc.MODALITA_REALE and op.get('sl_order_id'):
                    try:
                        await exchange.cancel_order(op['sl_order_id'], op['symbol'])
                    except Exception:
                        pass
                da_rimuovere.append(op)
                stato_modificato = True
                quota_chiusa = op.get('quota_residua', 1.0)
                pnl_residuo = (var_pct_grezza * quota_chiusa) - ((mc.FEE_TAKER_LATO_PCT * 2) * quota_chiusa)
                is_vinta = op.get('tp1_raggiunto') or (pnl_residuo > 0)
                mc.statistiche['vinte' if is_vinta else 'perse'] += 1
                mc.statistiche['pnl_totale_pct'] += pnl_residuo
                mc.salva_esito_csv(op, prezzo_uscita, quota_chiusa, esito_finale, pnl_residuo)
                rimanenti = [p for p in mc.operazioni_attive if p not in da_rimuovere]
                icona = "🎯✅" if is_vinta else "❌"
                await mc.invia_telegram(
                    f"{icona} <b>CHIUSURA [{strat}]: {esito_finale}</b> | {op['symbol']} ({op['direzione']})\n"
                    f"In: {op['ingresso']:.5f} ➡️ Out: {prezzo_uscita:.5f} ({pnl_residuo:+.2f}%)"
                    f"{mc.formatta_posizioni_aperte(rimanenti)}"
                )
        except Exception:
            pass

    for op in da_rimuovere:
        mc.operazioni_attive.remove(op)
    if stato_modificato:
        mc.salva_stato_json()

async def esegui_comandi_dashboard(exchange):
    if not os.path.exists(mc.FILE_COMANDI):
        return False
    try:
        with open(mc.FILE_COMANDI, 'r', encoding='utf-8') as f:
            dati = json.load(f)
    except Exception:
        return False
    coda = dati.get('coda', [])
    if coda:
        risposta = await exchange.public_get_get_book_summary_by_currency({'currency': mc.VALUTA_REGOLAMENTO, 'kind': 'future'})
        prezzi = {i['instrument_name']: (float(i.get('bid_price') or 0), float(i.get('ask_price') or 0)) for i in risposta.get('result', [])}
        stato_mod = False
        for cmd in coda:
            sym_raw, azione = cmd.get('symbol', ''), cmd.get('azione')
            sym = sym_raw.split('] ')[-1] if '] ' in sym_raw else sym_raw
            op = next((o for o in mc.operazioni_attive if o['symbol'] == sym), None)
            if not op:
                continue
            if azione == 'BREAKEVEN':
                be_px = op['ingresso'] * (1 + mc.BUFFER_BREAKEVEN_PCT) if op['direzione'] == 'LONG' else op['ingresso'] * (1 - mc.BUFFER_BREAKEVEN_PCT)
                op['stop_loss'] = max(op['stop_loss'], be_px) if op['direzione'] == 'LONG' else min(op['stop_loss'], be_px)
                await mc.piazza_o_aggiorna_sl_exchange(exchange, op)
                stato_mod = True
                await mc.invia_telegram(f"🛡️ <b>[WEB] Breakeven</b> su {sym} ➡️ SL: {op['stop_loss']:.5f}")
            elif azione == 'CHIUDI':
                px_reale = await mc.chiudi_quota_reale(exchange, op, op.get('qty_residua', 0))
                inst_id = exchange.markets.get(sym, {}).get('id')
                bid, ask = prezzi.get(inst_id, (0, 0))
                prezzo_out = px_reale if (px_reale and px_reale > 0) else (bid if op['direzione'] == 'LONG' else ask)
                if prezzo_out > 0:
                    var_g = ((prezzo_out - op['ingresso']) / op['ingresso']) * 100 if op['direzione'] == 'LONG' else ((op['ingresso'] - prezzo_out) / op['ingresso']) * 100
                    quota_c = op.get('quota_residua', 1.0)
                    pnl_res = (var_g * quota_c) - ((mc.FEE_TAKER_LATO_PCT * 2) * quota_c)
                    mc.statistiche['vinte' if pnl_res > 0 else 'perse'] += 1
                    mc.statistiche['pnl_totale_pct'] += pnl_res
                    mc.salva_esito_csv(op, prezzo_out, quota_c, 'CHIUSURA MANUALE WEB', pnl_res)
                    mc.operazioni_attive.remove(op)
                    stato_mod = True
                    await mc.invia_telegram(f"🖱️ <b>[WEB] Chiusura</b> {sym} a {prezzo_out:.5f} ({pnl_res:+.2f}%)")
        dati['coda'] = []
        with open(mc.FILE_COMANDI, 'w', encoding='utf-8') as f:
            json.dump(dati, f, indent=4)
        if stato_mod:
            mc.salva_stato_json()
    return dati.get('pausa', False)
