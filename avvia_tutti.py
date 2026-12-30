import os
import json
import asyncio
import aiohttp
from aiohttp import web
from datetime import datetime, timezone
import ccxt.async_support as ccxt
import motore_condiviso as mc
import gestione_uscite as gu
import bot_pullback
import bot_breakout

# --- AGGIUNGI QUI I PROSSIMI BOT (es. import bot_breakout) ---

async def main():
    mc.inizializza_csv()
    mc.carica_stato_json()
    exchange = ccxt.deribit({
        'apiKey': mc.DERIBIT_ID, 'secret': mc.DERIBIT_SECRET,
        'enableRateLimit': True, 'options': {'defaultType': 'swap'}
    })
    if mc.USA_TESTNET:
        exchange.set_sandbox_mode(True)

    app_web = web.Application()
    app_web.router.add_get('/', lambda r: web.Response(text="Multi-Bot Desk attivo 24/7!"))
    runner = web.AppRunner(app_web)
    await runner.setup()
    await web.TCPSite(runner, '0.0.0.0', int(os.environ.get("PORT", 10000))).start()

    print("🚀 Avvio Multi-Strategy Desk...")
    ultimo_scan, ultimo_sync = 0, 0
    try:
        await exchange.load_markets()
        while True:
            in_pausa = await gu.esegui_comandi_dashboard(exchange)

            now_ts = datetime.now(timezone.utc).timestamp()
            # 1. Prima cerca nuovi segnali (così può rinforzare lo SL prima che scatti)
            if not in_pausa and (now_ts - ultimo_scan >= 60):
                ultimo_scan = now_ts
                await asyncio.gather(
                    bot_pullback.esegui_ciclo(exchange),
                    # Aggiungi qui i prossimi bot: es. bot_breakout.esegui_ciclo(exchange),
                )

            # 2. Poi gestisce trailing stop e chiusure
            await gu.gestisci_trailing_stop(exchange)
            await gu.riduci_sl_su_rottura_barra_15m(exchange)

            if mc.GOOGLE_SCRIPT_URL and (now_ts - ultimo_sync >= 15):
                ultimo_sync = now_ts
                mappa_px = {}
                try:
                    risp = await exchange.public_get_get_book_summary_by_currency({'currency': mc.VALUTA_REGOLAMENTO, 'kind': 'future'})
                    for item in risp.get('result', []):
                        inst = item.get('instrument_name')
                        px = item.get('mark_price') or item.get('bid_price')
                        if inst and px:
                            for sym, m in exchange.markets.items():
                                if m.get('id') == inst:
                                    mappa_px[sym] = float(px)
                                    break
                except Exception:
                    pass
                await mc.sincronizza_stato_web(mappa_px)
                try:
                    async with aiohttp.ClientSession() as s:
                        async with s.get(f"{mc.GOOGLE_SCRIPT_URL}?azione=LEGGI_COMANDI", timeout=6) as r:
                            if r.status == 200:
                                cmd = await r.json(content_type=None)
                                if cmd:
                                    with open(mc.FILE_COMANDI, 'w', encoding='utf-8') as f:
                                        json.dump({'pausa': in_pausa, 'coda': cmd}, f)
                except Exception:
                    pass

            await asyncio.sleep(3)
    finally:
        await exchange.close()

if __name__ == "__main__":
    asyncio.run(main())
