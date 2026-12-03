#!/usr/bin/env python3
"""Radar de memecoins 24/7 -> alertas Telegram.
Stream pump.fun (PumpPortal) sin enfriamiento: detecta despegues al instante.
Config: /etc/apexs/radar.env con TELEGRAM_BOT_TOKEN. El chat_id se captura
solo cuando el usuario manda /start al bot (se guarda en chat_id.txt).
"""
import asyncio, json, os, sys, time, urllib.request, urllib.parse
from pathlib import Path

try:
    import websockets
except ImportError:
    print("Falta websockets: pip install websockets", file=sys.stderr); sys.exit(1)

BASE = Path(__file__).resolve().parent
ENV_FILE = Path(os.environ.get("RADAR_ENV_FILE", "/etc/apexs/radar.env"))
CHAT_FILE = BASE / "chat_id.txt"

def load_env():
    if ENV_FILE.exists():
        for line in ENV_FILE.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip())

load_env()
TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
if not TOKEN:
    print(f"Falta TELEGRAM_BOT_TOKEN en {ENV_FILE}", file=sys.stderr); sys.exit(1)

API = f"https://api.telegram.org/bot{TOKEN}"
sol_usd = 0.0
chat_id = CHAT_FILE.read_text().strip() if CHAT_FILE.exists() else ""
tokens = {}
alerted = {}
PRUNE_S = 20 * 60

def http_json(url, data=None, timeout=15):
    req = urllib.request.Request(url, data=data, headers={"User-Agent": "radar/1.0"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())

def tg_send(text):
    if not chat_id:
        return
    try:
        data = urllib.parse.urlencode({
            "chat_id": chat_id, "text": text,
            "parse_mode": "HTML", "disable_web_page_preview": "true",
        }).encode()
        http_json(f"{API}/sendMessage", data=data)
    except Exception as e:
        print("tg_send error:", e, flush=True)

async def capture_chat_id():
    """Espera el /start del usuario y guarda su chat_id."""
    global chat_id
    offset = 0
    while not chat_id:
        try:
            j = await asyncio.to_thread(http_json, f"{API}/getUpdates?offset={offset}&timeout=10")
            for u in j.get("result", []):
                offset = u["update_id"] + 1
                msg = u.get("message") or {}
                cid = (msg.get("chat") or {}).get("id")
                if cid and (msg.get("text") or "").startswith("/start"):
                    chat_id = str(cid)
                    CHAT_FILE.write_text(chat_id)
                    print("chat_id capturado:", chat_id, flush=True)
                    tg_send("✅ <b>RADAR CONECTADO</b>\nEscuchando pump.fun en vivo. Te aviso en cuanto una moneda despegue. 🚀")
                    return
        except Exception as e:
            print("getUpdates error:", e, flush=True)
            await asyncio.sleep(5)

async def sol_loop():
    global sol_usd
    while True:
        try:
            j = await asyncio.to_thread(http_json, "https://api.dexscreener.com/latest/dex/tokens/So11111111111111111111111111111111111111112")
            pairs = sorted(j.get("pairs") or [], key=lambda p: (p.get("liquidity") or {}).get("usd") or 0, reverse=True)
            if pairs:
                sol_usd = float(pairs[0]["priceUsd"])
        except Exception:
            pass
        await asyncio.sleep(30)

def vel(t, window_s, now):
    base = None
    for ts, mc in t["hist"]:
        if now - ts <= window_s:
            base = mc; break
    if not base:
        return 0.0
    return (t["mcap"] - base) / base * 100

def fmt_usd(v):
    if v >= 1e6: return f"${v/1e6:.2f}M"
    if v >= 1e3: return f"${v/1e3:.1f}K"
    return f"${v:.0f}"

def check_alert(t, now):
    v60, v30 = vel(t, 60, now), vel(t, 30, now)
    buys30 = sum(1 for x in t["buy_times"] if now - x <= 30)
    mc_usd = t["mcap"] * sol_usd
    level, why = 0, ""
    if v60 >= 100: level, why = 2, f"DESPEGA +{round(v60)}% en 60s"
    elif v30 >= 40: level, why = 1, f"SE MUEVE +{round(v30)}% en 30s"
    elif buys30 >= 8: level, why = 1, f"{buys30} compras en 30s"
    elif mc_usd >= 25000: level, why = 1, f"Cruzó {fmt_usd(mc_usd)}"
    if not level:
        return
    prev = alerted.get(t["mint"])
    if prev and level <= prev[0] and now - prev[1] <= 120:
        return
    alerted[t["mint"]] = (level, now)
    age = int(now - t["created"])
    emoji = "🚀" if level == 2 else "🚨"
    pump_url = f"https://pump.fun/coin/{t['mint']}"
    phantom_url = "https://phantom.app/ul/browse/" + urllib.parse.quote(pump_url, safe="")
    tg_send(
        f"{emoji} <b>{why}</b>\n"
        f"<b>{t['name']}</b> (${t['symbol']})\n"
        f"MCAP: <b>{fmt_usd(mc_usd)}</b> · {t['mcap']:.1f} SOL · edad {age}s\n"
        f"Compras {t['buys']} · Ventas {t['sells']} · Traders {len(t['traders'])} · Vol {t['vol']:.1f} SOL\n"
        f"Contrato (toca para copiar):\n<code>{t['mint']}</code>\n"
        f"🟢 <a href='{pump_url}'>Comprar en pump.fun</a>\n"
        f"👻 <a href='{phantom_url}'>Abrir en Phantom</a>\n"
        f"📊 <a href='https://dexscreener.com/solana/{t['mint']}'>Dexscreener</a>"
    )
    print("ALERTA", t["symbol"], why, flush=True)

async def stream():
    while True:
        try:
            async with websockets.connect("wss://pumpportal.fun/api/data", ping_interval=20) as ws:
                await ws.send(json.dumps({"method": "subscribeNewToken"}))
                if tokens:
                    await ws.send(json.dumps({"method": "subscribeTokenTrade", "keys": list(tokens)}))
                print("stream conectado", flush=True)
                async for raw in ws:
                    try: m = json.loads(raw)
                    except Exception: continue
                    now = time.time()
                    if m.get("txType") == "create" and m.get("mint") and m["mint"] not in tokens:
                        tokens[m["mint"]] = {
                            "mint": m["mint"], "name": m.get("name") or "?", "symbol": m.get("symbol") or "?",
                            "created": now, "mcap": m.get("marketCapSol") or 0,
                            "buys": 1 if m.get("initialBuy") else 0, "sells": 0,
                            "vol": m.get("solAmount") or 0,
                            "traders": {m["traderPublicKey"]} if m.get("traderPublicKey") else set(),
                            "hist": [(now, m.get("marketCapSol") or 0)],
                            "buy_times": [now] if m.get("initialBuy") else [],
                        }
                        await ws.send(json.dumps({"method": "subscribeTokenTrade", "keys": [m["mint"]]}))
                    elif m.get("txType") in ("buy", "sell"):
                        t = tokens.get(m.get("mint"))
                        if not t: continue
                        if isinstance(m.get("marketCapSol"), (int, float)): t["mcap"] = m["marketCapSol"]
                        t["vol"] += m.get("solAmount") or 0
                        if m.get("traderPublicKey"): t["traders"].add(m["traderPublicKey"])
                        if m["txType"] == "buy":
                            t["buys"] += 1; t["buy_times"].append(now)
                        else:
                            t["sells"] += 1
                        t["hist"].append((now, t["mcap"]))
                        t["hist"] = [(ts, mc) for ts, mc in t["hist"] if now - ts <= 120]
                        t["buy_times"] = [x for x in t["buy_times"] if now - x <= 60]
                        check_alert(t, now)
                    # poda
                    dead = [k for k, t in tokens.items() if now - t["created"] > PRUNE_S and k not in alerted]
                    if dead:
                        await ws.send(json.dumps({"method": "unsubscribeTokenTrade", "keys": dead}))
                        for k in dead: tokens.pop(k, None)
        except Exception as e:
            print("stream error, reintento en 3s:", e, flush=True)
            await asyncio.sleep(3)

async def main():
    print("Radar arrancando…", flush=True)
    await asyncio.gather(capture_chat_id(), sol_loop(), stream())

if __name__ == "__main__":
    asyncio.run(main())
