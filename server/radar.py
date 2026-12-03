#!/usr/bin/env python3
"""Radar de memecoins 24/7 -> Telegram.
1) Alertas de despegue (stream pump.fun, sin enfriamiento).
2) Escaner de salida: vigila tus posiciones y recomienda cuando retirarte.
Comandos: /start, /vigilar <contrato> [mcap_entrada_usd], /posiciones,
          /dejar <contrato>, /ayuda
Config: /etc/apexs/radar.env con TELEGRAM_BOT_TOKEN. El chat_id se captura
solo con /start (chat_id.txt). Posiciones en positions.json.
"""
import asyncio, html, json, os, sys, time, urllib.request, urllib.parse
from pathlib import Path

try:
    import websockets
except ImportError:
    print("Falta websockets: pip install websockets", file=sys.stderr); sys.exit(1)

BASE = Path(__file__).resolve().parent
ENV_FILE = Path(os.environ.get("RADAR_ENV_FILE", "/etc/apexs/radar.env"))
CHAT_FILE = BASE / "chat_id.txt"
POS_FILE = BASE / "positions.json"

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
tokens = {}      # mint -> estado en vivo
alerted = {}     # mint -> (nivel, ts) alertas de despegue
positions = {}   # mint -> posicion vigilada
PRUNE_S = 20 * 60
stats = {"alerts": 0, "trades": 0, "created": 0, "reconnects": 0,
         "last_msg": 0.0, "stream_up": False, "started": time.time()}
esc = html.escape

if POS_FILE.exists():
    try: positions = json.loads(POS_FILE.read_text())
    except Exception: positions = {}

def save_positions():
    POS_FILE.write_text(json.dumps(positions, ensure_ascii=False, indent=1))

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

def fmt_usd(v):
    if v >= 1e6: return f"${v/1e6:.2f}M"
    if v >= 1e3: return f"${v/1e3:.1f}K"
    return f"${v:.0f}"

def pump_links(mint):
    pump_url = f"https://pump.fun/coin/{mint}"
    phantom_url = "https://phantom.app/ul/browse/" + urllib.parse.quote(pump_url, safe="")
    return (f"Contrato (toca para copiar):\n<code>{mint}</code>\n"
            f"🟢 <a href='{pump_url}'>Comprar en pump.fun</a>\n"
            f"👻 <a href='{phantom_url}'>Abrir en Phantom</a>\n"
            f"📊 <a href='https://dexscreener.com/solana/{mint}'>Dexscreener</a>")

# ---------- precio SOL + fallback Dexscreener ----------
async def sol_loop():
    global sol_usd
    while True:
        try:
            j = await asyncio.to_thread(http_json, "https://api.dexscreener.com/latest/dex/tokens/So11111111111111111111111111111111111111112")
            pairs = sorted(j.get("pairs") or [], key=lambda p: (p.get("liquidity") or {}).get("usd") or 0, reverse=True)
            if pairs: sol_usd = float(pairs[0]["priceUsd"])
        except Exception: pass
        await asyncio.sleep(30)

def dex_mcap_usd(mint):
    """Market cap USD desde Dexscreener (para posiciones ya graduadas)."""
    try:
        j = http_json(f"https://api.dexscreener.com/latest/dex/tokens/{mint}")
        pairs = sorted(j.get("pairs") or [], key=lambda p: (p.get("liquidity") or {}).get("usd") or 0, reverse=True)
        if pairs:
            p = pairs[0]
            return float(p.get("marketCap") or p.get("fdv") or 0), (p.get("baseToken") or {}).get("name") or "?", (p.get("baseToken") or {}).get("symbol") or "?"
    except Exception: pass
    return 0.0, "?", "?"

async def dex_fallback_loop():
    """Posiciones sin trades en pump.fun (graduadas): precio por Dexscreener."""
    while True:
        await asyncio.sleep(20)
        now = time.time()
        for mint, pos in list(positions.items()):
            t = tokens.get(mint)
            if t and now - t.get("last_trade", 0) < 90:
                continue
            mc, name, sym = await asyncio.to_thread(dex_mcap_usd, mint)
            if mc > 0:
                if pos.get("name") in (None, "?"): pos["name"], pos["symbol"] = name, sym
                update_position(mint, mc, now)

# ---------- alertas de despegue ----------
def vel(t, window_s, now):
    base = None
    for ts, mc in t["hist"]:
        if now - ts <= window_s:
            base = mc; break
    return (t["mcap"] - base) / base * 100 if base else 0.0

def check_alert(t, now):
    v60, v30 = vel(t, 60, now), vel(t, 30, now)
    buys30 = sum(1 for x in t["buy_times"] if now - x <= 30)
    mc_usd = t["mcap"] * sol_usd
    level, why = 0, ""
    if v60 >= 100: level, why = 2, f"DESPEGA +{round(v60)}% en 60s"
    elif v30 >= 40: level, why = 1, f"SE MUEVE +{round(v30)}% en 30s"
    elif buys30 >= 8: level, why = 1, f"{buys30} compras en 30s"
    elif mc_usd >= 25000: level, why = 1, f"Cruzó {fmt_usd(mc_usd)}"
    if not level: return
    prev = alerted.get(t["mint"])
    if prev and level <= prev[0] and now - prev[1] <= 120: return
    alerted[t["mint"]] = (level, now)
    stats["alerts"] += 1
    age = int(now - t["created"])
    tg_send(
        f"{'🚀' if level == 2 else '🚨'} <b>{why}</b>\n"
        f"<b>{esc(t['name'])}</b> (${esc(t['symbol'])})\n"
        f"MCAP: <b>{fmt_usd(mc_usd)}</b> · {t['mcap']:.1f} SOL · edad {age}s\n"
        f"Compras {t['buys']} · Ventas {t['sells']} · Traders {len(t['traders'])} · Vol {t['vol']:.1f} SOL\n"
        + pump_links(t["mint"])
    )
    print("ALERTA", t["symbol"], why, flush=True)

# ---------- escaner de salida ----------
def exit_signal(pos, now):
    """Devuelve (nivel, titulo, detalle). nivel: 3=SAL, 2=CUIDADO, 1=ASEGURA, 0=MANTEN."""
    cur, entry, peak = pos["cur_usd"], pos["entry_usd"], pos["peak_usd"]
    if entry <= 0 or cur <= 0: return 0, "⚪ MANTÉN", "sin datos aún"
    pnl = (cur - entry) / entry * 100
    dd_peak = (cur - peak) / peak * 100 if peak > 0 else 0
    t = tokens.get(pos["mint"])
    sell_dom = False
    if t:
        bv = sum(s for ts, side, s in t["trades60"] if side == "buy")
        sv = sum(s for ts, side, s in t["trades60"] if side == "sell")
        ns = sum(1 for ts, side, s in t["trades60"] if side == "sell")
        sell_dom = ns >= 3 and sv > bv * 2
    if pos.get("creator_sold"):
        return 3, "🔴 SAL AHORA", "el creador de la moneda vendió"
    if dd_peak <= -40:
        return 3, "🔴 SAL AHORA", f"cayó {abs(round(dd_peak))}% desde el pico ({fmt_usd(peak)})"
    if pnl <= -30:
        return 3, "🔴 SAL AHORA", f"stop loss: {round(pnl)}% desde tu entrada"
    if sell_dom:
        return 3, "🔴 SAL AHORA", "presión vendedora fuerte (ventas > 2x compras en 60s)"
    if dd_peak <= -25:
        return 2, "🟡 CUIDADO", f"perdiendo fuerza: {abs(round(dd_peak))}% desde el pico"
    if pnl >= 300:
        return 1, "🟢 ASEGURA GANANCIAS", f"+{round(pnl)}% — considera vender la mayor parte"
    if pnl >= 100:
        return 1, "🟢 ASEGURA", f"+{round(pnl)}% — saca tu inversión inicial y deja correr el resto"
    if now - pos.get("last_trade", now) > 90:
        return 2, "🟡 SIN MOVIMIENTO", "sin trades hace +90s, el interés se apagó"
    return 0, "⚪ MANTÉN", f"{pnl:+.0f}% desde tu entrada"

def update_position(mint, cur_usd, now):
    pos = positions.get(mint)
    if not pos or cur_usd <= 0: return
    pos["cur_usd"] = cur_usd
    pos["last_trade"] = now
    if cur_usd > pos.get("peak_usd", 0): pos["peak_usd"] = cur_usd
    level, title, detail = exit_signal(pos, now)
    prev = pos.get("sig_level", 0)
    # avisa al subir de nivel o al cambiar de senal relevante
    if level > prev or (level >= 2 and pos.get("sig_title") != title):
        pos["sig_level"], pos["sig_title"] = level, title
        pnl = (cur_usd - pos["entry_usd"]) / pos["entry_usd"] * 100 if pos["entry_usd"] else 0
        tg_send(
            f"{title}\n<b>{esc(str(pos.get('name','?')))}</b> (${esc(str(pos.get('symbol','?')))})\n"
            f"{detail}\n"
            f"Tu entrada: {fmt_usd(pos['entry_usd'])} → ahora: <b>{fmt_usd(cur_usd)}</b> ({pnl:+.0f}%) · pico {fmt_usd(pos['peak_usd'])}\n"
            + pump_links(mint)
        )
        print("SALIDA", pos.get("symbol"), title, flush=True)
    elif level < prev:
        pos["sig_level"], pos["sig_title"] = level, title
    save_positions()

# ---------- comandos Telegram ----------
HELP = ("<b>RADAR — comandos</b>\n"
        "/vigilar &lt;contrato&gt; [mcap_entrada] — vigila una posición y te dice cuándo salir\n"
        "/posiciones — tus posiciones con señal actual\n"
        "/dejar &lt;contrato&gt; — deja de vigilar\n"
        "/estado — salud del radar (stream, alertas, trades)\n"
        "/ayuda — esto")

async def handle_command(text):
    parts = text.strip().split()
    cmd = parts[0].lower().split("@")[0] if parts else ""
    if cmd == "/start":
        tg_send("✅ <b>RADAR CONECTADO</b>\nEscuchando pump.fun en vivo. Te aviso en cuanto una moneda despegue. 🚀\n\n" + HELP)
    elif cmd == "/ayuda":
        tg_send(HELP)
    elif cmd == "/estado":
        up = int(time.time() - stats["started"])
        last = int(time.time() - stats["last_msg"]) if stats["last_msg"] else -1
        tg_send(
            "<b>ESTADO DEL RADAR</b>\n"
            f"Stream pump.fun: {'🟢 conectado' if stats['stream_up'] else '🔴 caído'}\n"
            f"Último dato del stream: hace {last}s\n"
            f"Monedas nuevas vistas: {stats['created']} · Trades: {stats['trades']}\n"
            f"Monedas en seguimiento ahora: {len(tokens)}\n"
            f"Alertas enviadas: {stats['alerts']} · Reconexiones: {stats['reconnects']}\n"
            f"SOL: ${sol_usd:.2f} · Encendido hace {up // 3600}h {(up % 3600) // 60}m\n"
            f"Posiciones vigiladas: {len(positions)}")
    elif cmd == "/vigilar" and len(parts) >= 2:
        mint = parts[1].strip()
        mc_dex, name, sym = await asyncio.to_thread(dex_mcap_usd, mint)
        t = tokens.get(mint)
        cur = (t["mcap"] * sol_usd) if t and sol_usd else mc_dex
        if t: name, sym = t["name"], t["symbol"]
        entry = 0.0
        if len(parts) >= 3:
            try: entry = float(parts[2].replace("$", "").replace(",", ""))
            except Exception: entry = 0.0
        if entry <= 0: entry = cur
        if cur <= 0:
            tg_send("⚠️ No encontré esa moneda (¿contrato correcto?). Prueba de nuevo en unos segundos."); return
        positions[mint] = {"mint": mint, "name": name, "symbol": sym, "entry_usd": entry,
                           "cur_usd": cur, "peak_usd": max(cur, entry), "last_trade": time.time(),
                           "sig_level": 0, "sig_title": "", "creator_sold": False}
        save_positions()
        if ws_ref[0]:
            await ws_ref[0].send(json.dumps({"method": "subscribeTokenTrade", "keys": [mint]}))
        tg_send(f"🎯 Vigilando <b>{esc(str(name))}</b> (${esc(str(sym))})\nEntrada: {fmt_usd(entry)} · ahora {fmt_usd(cur)}\nTe aviso cuándo asegurar, tener cuidado o salir.")
    elif cmd == "/posiciones":
        if not positions:
            tg_send("No tienes posiciones vigiladas. Usa /vigilar &lt;contrato&gt;"); return
        lines = ["<b>Tus posiciones:</b>"]
        now = time.time()
        for mint, pos in positions.items():
            level, title, detail = exit_signal(pos, now)
            pnl = (pos["cur_usd"] - pos["entry_usd"]) / pos["entry_usd"] * 100 if pos["entry_usd"] else 0
            lines.append(f"\n{title} — <b>{esc(str(pos.get('name','?')))}</b> (${esc(str(pos.get('symbol','?')))})\n{pnl:+.0f}% · {fmt_usd(pos['entry_usd'])} → {fmt_usd(pos['cur_usd'])} · {detail}")
        tg_send("\n".join(lines))
    elif cmd == "/dejar" and len(parts) >= 2:
        mint = parts[1].strip()
        if positions.pop(mint, None):
            save_positions(); tg_send("Dejé de vigilar esa posición. 👋")
        else:
            tg_send("Esa posición no estaba vigilada.")

ws_ref = [None]

async def tg_loop():
    global chat_id
    offset = 0
    while True:
        try:
            j = await asyncio.to_thread(http_json, f"{API}/getUpdates?offset={offset}&timeout=15")
            for u in j.get("result", []):
                offset = u["update_id"] + 1
                msg = u.get("message") or {}
                cid = (msg.get("chat") or {}).get("id")
                text = msg.get("text") or ""
                if not cid: continue
                if not chat_id:
                    chat_id = str(cid); CHAT_FILE.write_text(chat_id)
                    print("chat_id capturado:", chat_id, flush=True)
                if str(cid) == chat_id and text.startswith("/"):
                    await handle_command(text)
        except Exception as e:
            print("getUpdates error:", e, flush=True)
            await asyncio.sleep(5)

# ---------- stream pump.fun ----------
async def stream():
    while True:
        try:
            async with websockets.connect("wss://pumpportal.fun/api/data", ping_interval=20) as ws:
                ws_ref[0] = ws
                await ws.send(json.dumps({"method": "subscribeNewToken"}))
                keys = list(tokens) + [m for m in positions if m not in tokens]
                if keys: await ws.send(json.dumps({"method": "subscribeTokenTrade", "keys": keys}))
                stats["stream_up"] = True
                print("stream conectado", flush=True)
                async for raw in ws:
                    try: m = json.loads(raw)
                    except Exception: continue
                    now = time.time()
                    stats["last_msg"] = now
                    if m.get("txType") == "create" and m.get("mint") and m["mint"] not in tokens:
                        stats["created"] += 1
                        tokens[m["mint"]] = {
                            "mint": m["mint"], "name": m.get("name") or "?", "symbol": m.get("symbol") or "?",
                            "created": now, "mcap": m.get("marketCapSol") or 0,
                            "buys": 1 if m.get("initialBuy") else 0, "sells": 0,
                            "vol": m.get("solAmount") or 0,
                            "creator": m.get("traderPublicKey") or "",
                            "traders": {m["traderPublicKey"]} if m.get("traderPublicKey") else set(),
                            "hist": [(now, m.get("marketCapSol") or 0)],
                            "buy_times": [now] if m.get("initialBuy") else [],
                            "trades60": [], "last_trade": now,
                        }
                        await ws.send(json.dumps({"method": "subscribeTokenTrade", "keys": [m["mint"]]}))
                    elif m.get("txType") in ("buy", "sell"):
                        stats["trades"] += 1
                        mint = m.get("mint")
                        t = tokens.get(mint)
                        if t:
                            if isinstance(m.get("marketCapSol"), (int, float)): t["mcap"] = m["marketCapSol"]
                            t["vol"] += m.get("solAmount") or 0
                            t["last_trade"] = now
                            if m.get("traderPublicKey"): t["traders"].add(m["traderPublicKey"])
                            if m["txType"] == "buy":
                                t["buys"] += 1; t["buy_times"].append(now)
                            else:
                                t["sells"] += 1
                                if m.get("traderPublicKey") and m["traderPublicKey"] == t.get("creator") and mint in positions:
                                    positions[mint]["creator_sold"] = True
                            t["trades60"].append((now, m["txType"], m.get("solAmount") or 0))
                            t["trades60"] = [x for x in t["trades60"] if now - x[0] <= 60]
                            t["hist"].append((now, t["mcap"]))
                            t["hist"] = [(ts, mc) for ts, mc in t["hist"] if now - ts <= 120]
                            t["buy_times"] = [x for x in t["buy_times"] if now - x <= 60]
                            check_alert(t, now)
                        if mint in positions and sol_usd:
                            update_position(mint, (t["mcap"] * sol_usd) if t else positions[mint]["cur_usd"], now)
                    dead = [k for k, t in tokens.items() if now - t["created"] > PRUNE_S and k not in alerted and k not in positions]
                    if dead:
                        await ws.send(json.dumps({"method": "unsubscribeTokenTrade", "keys": dead}))
                        for k in dead: tokens.pop(k, None)
        except Exception as e:
            print("stream error, reintento en 3s:", e, flush=True)
            stats["stream_up"] = False
            stats["reconnects"] += 1
            ws_ref[0] = None
            await asyncio.sleep(3)

async def watchdog():
    """Si el stream queda mudo +180s (socket zombie), fuerza reconexion."""
    while True:
        await asyncio.sleep(30)
        if stats["stream_up"] and stats["last_msg"] and time.time() - stats["last_msg"] > 180:
            print("watchdog: stream mudo +180s, forzando reconexion", flush=True)
            stats["stream_up"] = False
            if ws_ref[0]:
                try: await ws_ref[0].close()
                except Exception: pass

async def heartbeat():
    while True:
        await asyncio.sleep(300)
        last = int(time.time() - stats["last_msg"]) if stats["last_msg"] else -1
        print(f"heartbeat: stream={'up' if stats['stream_up'] else 'down'} ultimo_dato={last}s "
              f"creadas={stats['created']} trades={stats['trades']} alertas={stats['alerts']} "
              f"tokens={len(tokens)} reconexiones={stats['reconnects']} sol=${sol_usd:.2f}", flush=True)

async def main():
    print("Radar arrancando…", flush=True)
    await asyncio.gather(tg_loop(), sol_loop(), dex_fallback_loop(), stream(), watchdog(), heartbeat())

if __name__ == "__main__":
    asyncio.run(main())
