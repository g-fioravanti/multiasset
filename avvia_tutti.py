import os
import json
import asyncio
import traceback
import aiohttp
from aiohttp import web
from datetime import datetime, timezone
import ccxt.async_support as ccxt
import motore_condiviso as mc
import gestione_uscite as gu
import bot_pullback
import bot_breakout

async def avvia_web_server():
    app_web = web.Application()
    app_web.router.add_get('/', lambda r: web.Response(text="Multi-Bot Desk attivo 24/7!"))
    app_web.router.add_get('/health', lambda r: web.Response(text="OK"))
    runner = web.AppRunner(app_web)
    await runner.setup()
    port = int(os.environ.get("PORT", 10000))
    site = web.TCPSite(runner, '0.0.0.0', port)
    await site.start()
    print(f"🌐 Server web attivo sulla porta {port}", flush=True)
    return runner

async def main():
    # Avvia SUBITO il server web così Render vede il servizio sano immediatamente
    runner = await avvia_web_server()

    mc.inizializza_csv()
    mc.carica_stato_json()

    exchange = ccxt.deribit({
        'apiKey': mc.DERIBIT_ID,
        'secret': mc.DERIBIT_SECRET,
        'enableRateLimit': True,
        'timeout': 20000,
        'options': {
            'defaultType': 'swap',
            'fetchMarkets': {'types': ['future']}  # Evita di scaricare migliaia di opzioni!
        }
    })
    if mc.USA_TESTNET:
        exchange.set_sandbox_mode(True)

    print("🚀 Avvio Multi-Strategy Desk (Pullback + Breakout 1H)...", flush=True)
    ultimo_scan, ultimo_sync = 0, 0
    mappa_id_simbolo = {}

    try:
        while True:
            try:
                # Carica i mercati solo se non ancora caricati (e riprova in sicurezza se fallisce)
                if not exchange.markets:
                    await exchange.load_markets()
                    mappa_id_simbolo = {
                        m['id']: sym for sym, m in exchange.markets.items()
                        if m.get('swap') and m.get('linear') and m.get('settle') == mc.VALUTA_REGOLAMENTO
                    }
                    print(f"✅ Mercati Deribit caricati ({len(mappa_id_simbolo)} perpetual USDC)", flush=True)

                in_pausa = await gu.esegui_comandi_dashboard(exchange)
                now_ts = datetime.now(timezone.utc).timestamp()

                # 1. Esegue i bot in sequenza (evita conflitti di rate limit sullo stesso client)
                if not in_pausa and (now_ts - ultimo_scan >= 60):
                    ultimo_scan = now_ts
                    await bot_pullback.esegui_ciclo(exchange)
                    await bot_breakout.esegui_ciclo(exchange)

                # 2. Gestisce trailing stop e chiusure
                await gu.gestisci_trailing_stop(exchange)
                await gu.riduci_sl_su_rottura_barra_15m(exchange)

                # 3. Sincronizzazione Google Sheets
                if mc.GOOGLE_SCRIPT_URL and (now_ts - ultimo_sync >= 15):
                    ultimo_sync = now_ts
                    mappa_px = {}
                    try:
                        risp = await exchange.public_get_get_book_summary_by_currency({
                            'currency': mc.VALUTA_REGOLAMENTO, 'kind': 'future'
                        })
                        for item in risp.get('result', []):
                            inst = item.get('instrument_name')
                            px = item.get('mark_price') or item.get('bid_price')
                            if inst in mappa_id_simbolo and px:
                                mappa_px[mappa_id_simbolo[inst]] = float(px)
                    except Exception as e:
                        print(f"⚠️ Errore prezzi sync: {e}", flush=True)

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

            except Exception as e:
                print(f"❌ Errore nel ciclo principale (il bot continua): {e}", flush=True)
                traceback.print_exc()
                await asyncio.sleep(5)

            await asyncio.sleep(3)
    finally:
        await exchange.close()
        await runner.cleanup()

if __name__ == "__main__":
    asyncio.run(main())
