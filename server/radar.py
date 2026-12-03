#!/usr/bin/env python3
"""Radar de memecoins 24/7 -> Telegram.
1) Alertas de despegue: descubrimiento instantaneo via PumpPortal
   (subscribeNewToken, gratis) + precios/actividad via Dexscreener
   (polling en lotes cada 15s). NOTA: desde 2026-05-01 PumpPortal cobra
   el stream de trades (API key + 0.01 SOL/10k), por eso los trades se
   leen de Dexscreener (gratis, ~15-30s de retraso).
2) Escaner de salida: vigila tus posiciones y recomienda cuando retirarte.
Comandos: /start, /vigilar <contrato> [mcap_entrada_usd], /posiciones,
          /dejar <contrato>, /estado, /ayuda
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
POLL_S = 15
stats = {"alerts": 0, "polls": 0, "created": 0, "dex_hits": 0, "reconnects": 0,
         "last_msg": 0.0, "last_poll": 0.0, "stream_up": False, "started": time.time()}
esc = html.escape

if POS_FILE.exists():
    try: positions = json.loads(POS_FILE.read_text())
    except Exception: positions = {}

# ---------- bot de trading (papel / real via PumpPortal Lightning) ----------
TRADE_FILE = BASE / "trader.json"
PP_KEY = os.environ.get("PUMPPORTAL_API_KEY", "")
PP_WALLET = os.environ.get("PUMPPORTAL_WALLET", "")
TRADE_SOL = float(os.environ.get("TRADE_SOL", "0.02"))
MAX_POS = int(os.environ.get("TRADE_MAX_POS", "3"))
DAILY_LOSS = float(os.environ.get("TRADE_DAILY_LOSS_SOL", "0.1"))
MIN_STARS = 4
SEED_KEYWORDS = ["hanta", "gta", "macca", "gato", "quantum", "pepe", "trump", "elon",
                 "messi", "moodeng", "pnut", "fartcoin", "goat", "giga", "troll",
                 "chillguy", "neet", "vine", "jobcoin", "hajimi", "baobao", "chihuahua", "agent"]
trader = {"mode": "paper", "paper_sol": 1.0, "positions": {}, "trades": [], "day": "", "day_pnl": 0.0, "keywords": list(SEED_KEYWORDS)}

def norm_kw(x):
    return "".join(c for c in str(x).lower() if c.isalnum())

def kw_match(t):
    """Devuelve (keyword, fuente): fuente 'lista' (tuya) o 'tendencia' (bot)."""
    name_n, sym_n = norm_kw(t.get("name", "")), norm_kw(t.get("symbol", ""))
    for k in trader.get("keywords") or []:
        if k and (k in name_n or k in sym_n):
            return k, "lista"
    now = time.time()
    for k in core_keys(t.get("name", ""), t.get("symbol", "")):
        if hot_active(k, now):
            return k, "tendencia"
    return "", ""
if TRADE_FILE.exists():
    try: trader.update(json.loads(TRADE_FILE.read_text()))
    except Exception: pass
if not trader.get("keywords"):
    trader["keywords"] = list(SEED_KEYWORDS)

# Investigacion automatica de tendencias: picos de copias + Dexscreener
hot = {}  # keyword -> {"times": [ts], "last": ts, "src": "copias"|"dex"}
HOT_WINDOW_S = 30 * 60
HOT_MIN_COPIES = 8
HOT_EXPIRE_S = 2 * 3600

def core_keys(name, symbol):
    keys = set()
    sym = norm_kw(symbol)
    if len(sym) >= 3 and not sym.isdigit(): keys.add(sym)
    words = [w for w in "".join(c if c.isalnum() else " " for c in str(name).lower()).split() if len(w) >= 3 and not w.isdigit()]
    if words: keys.add(words[0])
    return keys

def hot_touch(key, now, src):
    h = hot.setdefault(key, {"times": [], "last": now, "src": src})
    h["times"] = [x for x in h["times"] if now - x <= HOT_WINDOW_S]
    h["times"].append(now)
    h["last"] = now
    if src == "dex": h["src"] = "dex"

def hot_active(key, now):
    h = hot.get(key)
    if not h: return False
    if now - h["last"] > HOT_EXPIRE_S: return False
    if h["src"] == "dex": return True
    return len([x for x in h["times"] if now - x <= HOT_WINDOW_S]) >= HOT_MIN_COPIES

async def dex_trending_loop():
    while True:
        await asyncio.sleep(600)
        try:
            addrs = []
            for url in ("https://api.dexscreener.com/token-profiles/latest/v1",
                        "https://api.dexscreener.com/token-boosts/latest/v1"):
                try:
                    j = await asyncio.to_thread(http_json, url)
                    for x in j or []:
                        if x.get("chainId") == "solana" and x.get("tokenAddress"):
                            addrs.append(x["tokenAddress"])
                except Exception: pass
            addrs = list(dict.fromkeys(addrs))[:30]
            if not addrs: continue
            data = await asyncio.to_thread(dex_batch, addrs)
            now = time.time()
            for d in data.values():
                for k in core_keys(d["name"], d["symbol"]):
                    hot_touch(k, now, "dex")
            print(f"tendencias dex: {len(data)} tokens revisados, hot={len(hot)}", flush=True)
        except Exception as e:
            print("dex trending error:", e, flush=True)

def save_trader():
    TRADE_FILE.write_text(json.dumps(trader, ensure_ascii=False, indent=1))

def trader_day_reset(now):
    d = time.strftime("%Y-%m-%d", time.gmtime(now))
    if trader["day"] != d:
        trader["day"] = d; trader["day_pnl"] = 0.0; save_trader()

def pp_trade(action, mint, amount, in_sol):
    body = json.dumps({"action": action, "mint": mint, "amount": amount,
                       "denominatedInSol": "true" if in_sol else "false",
                       "slippage": 15, "priorityFee": 0.0005,
                       "pool": "pump" if action == "buy" else "auto"}).encode()
    req = urllib.request.Request(f"https://pumpportal.fun/api/trade?api-key={PP_KEY}",
                                 data=body, headers={"Content-Type": "application/json", "User-Agent": "radar/1.0"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.loads(r.read().decode())

def sol_balance():
    if not PP_WALLET: return None
    try:
        body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "getBalance", "params": [PP_WALLET]}).encode()
        req = urllib.request.Request("https://api.mainnet-beta.solana.com", data=body,
                                     headers={"Content-Type": "application/json", "User-Agent": "radar/1.0"})
        with urllib.request.urlopen(req, timeout=10) as r:
            j = json.loads(r.read().decode())
        return ((j.get("result") or {}).get("value") or 0) / 1e9
    except Exception:
        return None

def log_trade(side, pos, sol, mc, sig="", pnl=None):
    trader["trades"].append({"ts": int(time.time()), "mint": pos["mint"], "symbol": pos.get("symbol", "?"),
        "side": side, "sol": round(sol, 6), "mc": round(mc, 2), "mode": pos.get("mode", trader["mode"]),
        "sig": sig, "pnl_sol": (round(pnl, 6) if pnl is not None else None)})
    trader["trades"] = trader["trades"][-200:]
    save_trader()

def trader_maybe_buy(t, stars, now, kw=""):
    if trader["mode"] == "off": return
    trader_day_reset(now)
    mint = t["mint"]
    if mint in trader["positions"]: return
    if len(trader["positions"]) >= MAX_POS: return
    # Modo noticia: si coincide con un meme famoso de tu lista, entra antes
    min_stars = 3 if kw else MIN_STARS
    min_vol = 500 if kw else 1000
    if stars < min_stars: return
    if now - t["created"] > 180: return
    if not (3000 <= t["mcap_usd"] <= 150000): return
    if t["vol5"] < min_vol: return
    if trader["day_pnl"] <= -DAILY_LOSS: return
    mc = t["mcap_usd"]
    mode = trader["mode"]
    if mode == "paper":
        if trader["paper_sol"] < TRADE_SOL: return
        trader["paper_sol"] -= TRADE_SOL
        sig = "paper"
    else:
        if not PP_KEY: return
        try:
            res = pp_trade("buy", mint, TRADE_SOL, True)
            sig = res.get("signature") or res.get("txid") or ""
            if not sig: raise RuntimeError(str(res)[:200])
        except Exception as e:
            print("buy error", mint, e, flush=True)
            tg_send(f"⚠️ Bot: compra sin confirmación en {esc(t['symbol'])}: {esc(str(e)[:150])}\nSi fue timeout, la compra pudo haber entrado: revisa tu wallet en pump.fun.")
            return
    pos = {"mint": mint, "name": t["name"], "symbol": t["symbol"], "mode": mode,
           "entry_mc": mc, "entry_sol": TRADE_SOL, "peak_mc": mc, "last_mc": mc,
           "opened": now, "last_change": now, "tp1": False, "retries": 0}
    trader["positions"][mint] = pos
    log_trade("buy", pos, TRADE_SOL, mc, sig)
    tag = "📝 PAPER" if mode == "paper" else "🤖 REAL"
    link = f"\nhttps://solscan.io/tx/{sig}" if sig and sig != "paper" else ""
    tg_send(f"{tag} <b>COMPRA</b> {esc(t['name'])} (${esc(t['symbol'])})\n{TRADE_SOL} SOL @ MCAP {fmt_usd(mc)} · {stars}⭐" + (f" · 📰 keyword «{esc(kw)}»" if kw else "") + f"{link}")
    save_trader()

def trader_sell(mint, pct, mc, now, reason):
    pos = trader["positions"].get(mint)
    if not pos or mc <= 0: return
    frac = pct / 100.0
    entry_part = pos["entry_sol"] * frac
    value = entry_part * (mc / pos["entry_mc"]) if pos["entry_mc"] else 0
    if pos.get("mode") == "paper":
        proceeds = value * 0.99
        trader["paper_sol"] += proceeds
        pnl = proceeds - entry_part
        sig = "paper"
    else:
        try:
            res = pp_trade("sell", mint, f"{pct}%", False)
            sig = res.get("signature") or res.get("txid") or ""
            if not sig: raise RuntimeError(str(res)[:200])
            pnl = value * 0.99 - entry_part
        except Exception as e:
            pos["retries"] = pos.get("retries", 0) + 1
            print("sell error", mint, e, flush=True)
            if pos["retries"] >= 3:
                tg_send(f"⚠️ Bot: no pude vender {esc(pos['symbol'])} tras 3 intentos: {esc(str(e)[:150])}\nVéndela manual en pump.fun.")
                pos["retries"] = 0
            save_trader()
            return
    trader["day_pnl"] += pnl
    log_trade("sell", pos, value, mc, sig, pnl)
    tag = "📝 PAPER" if pos.get("mode") == "paper" else "🤖 REAL"
    link = f"\nhttps://solscan.io/tx/{sig}" if sig and sig != "paper" else ""
    tg_send(f"{tag} <b>VENTA {pct}%</b> {esc(pos['name'])} (${esc(pos['symbol'])})\n{reason} · MCAP {fmt_usd(mc)} · P&L {pnl:+.4f} SOL{link}")
    if pct >= 100:
        trader["positions"].pop(mint, None)
    else:
        pos["entry_sol"] -= entry_part
        pos["tp1"] = True
    save_trader()

def trader_check_exits(mint, mc, now):
    pos = trader["positions"].get(mint)
    if not pos or mc <= 0: return
    if pos.get("last_mc", 0) > 0 and mc > pos["last_mc"] * 20:
        print("glitch retenido en posicion", pos["symbol"], flush=True)
        return
    if mc > pos["peak_mc"]: pos["peak_mc"] = mc
    prev_mc = pos.get("last_mc", mc)
    if prev_mc <= 0 or abs(mc - prev_mc) / prev_mc > 0.005: pos["last_change"] = now
    pos["last_mc"] = mc
    pnl_pct = (mc - pos["entry_mc"]) / pos["entry_mc"] * 100 if pos["entry_mc"] else 0
    dd_peak = (mc - pos["peak_mc"]) / pos["peak_mc"] * 100 if pos["peak_mc"] else 0
    if pnl_pct >= 300:
        trader_sell(mint, 100, mc, now, f"take profit +{round(pnl_pct)}%")
    elif pnl_pct >= 100 and not pos.get("tp1"):
        trader_sell(mint, 50, mc, now, f"take profit parcial +{round(pnl_pct)}%")
    elif dd_peak <= -40:
        trader_sell(mint, 100, mc, now, f"trailing stop {round(dd_peak)}% desde pico")
    elif pnl_pct <= -30:
        trader_sell(mint, 100, mc, now, f"stop loss {round(pnl_pct)}%")
    elif now - pos.get("last_change", now) > 180:
        trader_sell(mint, 100, mc, now, "sin movimiento +3min")
    elif now - pos["opened"] > 1800:
        trader_sell(mint, 100, mc, now, "tiempo máximo 30min")
    else:
        save_trader()

async def fast_poll_loop():
    while True:
        await asyncio.sleep(5)
        if not trader["positions"]: continue
        now = time.time()
        data = await asyncio.to_thread(dex_batch, list(trader["positions"].keys()))
        for mint, d in data.items():
            if d["mc"] > 0:
                trader_check_exits(mint, d["mc"], now)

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

# ---------- precio SOL ----------
async def sol_loop():
    global sol_usd
    while True:
        try:
            j = await asyncio.to_thread(http_json, "https://api.dexscreener.com/latest/dex/tokens/So11111111111111111111111111111111111111112")
            pairs = sorted(j.get("pairs") or [], key=lambda p: (p.get("liquidity") or {}).get("usd") or 0, reverse=True)
            if pairs: sol_usd = float(pairs[0]["priceUsd"])
        except Exception: pass
        await asyncio.sleep(30)

# ---------- Dexscreener: precios y actividad en lotes ----------
def dex_batch(mints):
    """Devuelve {mint: {mc, price, buys5, sells5, vol5, name, symbol}}."""
    out = {}
    for i in range(0, len(mints), 30):
        chunk = mints[i:i+30]
        try:
            j = http_json("https://api.dexscreener.com/latest/dex/tokens/" + ",".join(chunk))
        except Exception as e:
            print("dex batch error:", e, flush=True)
            continue
        best = {}
        for p in j.get("pairs") or []:
            addr = (p.get("baseToken") or {}).get("address")
            if addr not in chunk: continue
            liq = (p.get("liquidity") or {}).get("usd") or 0
            # Para mints de pump.fun manda el par de la bonding curve
            # (dexId pumpfun): otros pares pueden ser pools falsos con
            # precios manipulados (mcaps absurdos).
            score = liq + (1e12 if addr.endswith("pump") and p.get("dexId") == "pumpfun" else 0)
            if addr not in best or score > best[addr][0]:
                best[addr] = (score, p)
        for addr, (_, p) in best.items():
            tx = (p.get("txns") or {}).get("m5") or {}
            vol = (p.get("volume") or {}).get("m5") or 0
            out[addr] = {
                "mc": float(p.get("marketCap") or p.get("fdv") or 0),
                "price": float(p.get("priceUsd") or 0),
                "buys5": int(tx.get("buys") or 0),
                "sells5": int(tx.get("sells") or 0),
                "vol5": float(vol or 0),
                "name": (p.get("baseToken") or {}).get("name") or "?",
                "symbol": (p.get("baseToken") or {}).get("symbol") or "?",
            }
    return out

def dex_mcap_usd(mint):
    d = dex_batch([mint]).get(mint)
    if d: return d["mc"], d["name"], d["symbol"]
    return 0.0, "?", "?"

# ---------- alertas de despegue ----------
def vel(t, window_s, now):
    base = None
    for ts, mc in t["hist"]:
        if now - ts <= window_s:
            base = mc; break
    return (t["mcap_usd"] - base) / base * 100 if base else 0.0

def score(t, v60):
    """Valoracion 0-5 estrellas segun actividad real (no es consejo de compra)."""
    pts, notes = 0, []
    b, s_, vol, mc = t["buys5"], t["sells5"], t["vol5"], t["mcap_usd"]
    if b >= 50: pts += 3
    elif b >= 25: pts += 2
    elif b >= 10: pts += 1
    if vol >= 5000: pts += 3
    elif vol >= 1000: pts += 2
    elif vol >= 300: pts += 1
    tot = b + s_
    ratio = b / tot if tot else 0
    if ratio >= 0.65: pts += 2; notes.append("presión compradora")
    elif ratio >= 0.55: pts += 1
    elif tot >= 5 and ratio < 0.4: pts -= 1; notes.append("más ventas que compras")
    if 20 <= v60 <= 300: pts += 1
    elif v60 > 1000: pts -= 2; notes.append("salto sospechoso")
    if 5000 <= mc <= 150000: pts += 1; notes.append("zona de despegue")
    if b >= 25 and vol >= 1000: notes.append("actividad real")
    stars = max(0, min(5, int(pts / 2 + 0.5)))
    return stars, " · ".join(notes[:2])

def check_alert(t, now):
    if t["mcap_usd"] <= 0: return
    # Filtro anti-fake: mcap gigante con volumen ridiculo = par falso
    if t["mcap_usd"] > 500000 and t["mcap_usd"] > 500 * max(t["vol5"], 1):
        print("sospechoso (mcap sin volumen)", t["symbol"], fmt_usd(t["mcap_usd"]), "vol5", fmt_usd(t["vol5"]), flush=True)
        return
    # Sin actividad real no hay alerta (ruido de 1-2 trades)
    if t["vol5"] < 300 or (t["buys5"] + t["sells5"]) < 5: return
    v120, v60 = vel(t, 120, now), vel(t, 60, now)
    level, why = 0, ""
    if v120 >= 100: level, why = 2, f"DESPEGA +{round(v120)}% en ~2min"
    elif v60 >= 40: level, why = 1, f"SE MUEVE +{round(v60)}% en ~1min"
    elif t["buys5"] >= 25 and v60 > 10: level, why = 1, f"{t['buys5']} compras en 5min y subiendo"
    elif t["mcap_usd"] >= 25000: level, why = 1, f"Cruzó {fmt_usd(t['mcap_usd'])}"
    if not level: return
    stars, note = score(t, v60)
    kw, kw_src = kw_match(t)
    kw_tag = (f" · 📰 NOTICIA «{esc(kw)}»" if kw_src == "lista" else f" · 🔥 TENDENCIA «{esc(kw)}»") if kw else ""
    star_txt = "⭐" * stars + "☆" * (5 - stars) + f" ({stars}/5)" + (f" · {note}" if note else "") + kw_tag
    prev = alerted.get(t["mint"])
    if prev and level <= prev[0] and now - prev[1] <= 120: return
    alerted[t["mint"]] = (level, now)
    stats["alerts"] += 1
    age = int(now - t["created"])
    tg_send(
        f"{'🚀' if level == 2 else '🚨'} <b>{why}</b>\n"
        f"<b>{esc(t['name'])}</b> (${esc(t['symbol'])})\n"
        f"{star_txt}\n"
        f"MCAP: <b>{fmt_usd(t['mcap_usd'])}</b> · edad {age}s\n"
        f"Compras 5m {t['buys5']} · Ventas 5m {t['sells5']} · Vol 5m {fmt_usd(t['vol5'])}\n"
        + pump_links(t["mint"])
    )
    print("ALERTA", t["symbol"], why, flush=True)
    trader_maybe_buy(t, stars, now, kw)

# ---------- escaner de salida ----------
def exit_signal(pos, now):
    """Devuelve (nivel, titulo, detalle). nivel: 3=SAL, 2=CUIDADO, 1=ASEGURA, 0=MANTEN."""
    cur, entry, peak = pos["cur_usd"], pos["entry_usd"], pos["peak_usd"]
    if entry <= 0 or cur <= 0: return 0, "⚪ MANTÉN", "sin datos aún"
    pnl = (cur - entry) / entry * 100
    dd_peak = (cur - peak) / peak * 100 if peak > 0 else 0
    t = tokens.get(pos["mint"])
    sell_dom = bool(t) and t.get("sells5", 0) >= 5 and t.get("sells5", 0) > t.get("buys5", 0) * 2
    if dd_peak <= -40:
        return 3, "🔴 SAL AHORA", f"cayó {abs(round(dd_peak))}% desde el pico ({fmt_usd(peak)})"
    if pnl <= -30:
        return 3, "🔴 SAL AHORA", f"stop loss: {round(pnl)}% desde tu entrada"
    if sell_dom:
        return 3, "🔴 SAL AHORA", "presión vendedora fuerte (ventas > 2x compras en 5min)"
    if dd_peak <= -25:
        return 2, "🟡 CUIDADO", f"perdiendo fuerza: {abs(round(dd_peak))}% desde el pico"
    if pnl >= 300:
        return 1, "🟢 ASEGURA GANANCIAS", f"+{round(pnl)}% — considera vender la mayor parte"
    if pnl >= 100:
        return 1, "🟢 ASEGURA", f"+{round(pnl)}% — saca tu inversión inicial y deja correr el resto"
    if now - pos.get("last_change", now) > 180:
        return 2, "🟡 SIN MOVIMIENTO", "precio quieto hace +3min, el interés se apagó"
    return 0, "⚪ MANTÉN", f"{pnl:+.0f}% desde tu entrada"

def update_position(mint, cur_usd, now):
    pos = positions.get(mint)
    if not pos or cur_usd <= 0: return
    prev_cur = pos.get("cur_usd", 0)
    pos["cur_usd"] = cur_usd
    pos["last_trade"] = now
    if prev_cur <= 0 or abs(cur_usd - prev_cur) / prev_cur > 0.005:
        pos["last_change"] = now
    if cur_usd > pos.get("peak_usd", 0): pos["peak_usd"] = cur_usd
    level, title, detail = exit_signal(pos, now)
    prev = pos.get("sig_level", 0)
    if level > prev or (level >= 2 and pos.get("sig_title") != title):
        pos["sig_level"], pos["sig_title"] = level, title
        pnl = (cur_usd - pos["entry_usd"]) / pos["entry_usd"] * 100 if pos["entry_usd"] else 0
        tg_send(
            f"{title}\n<b>{esc(str(pos.get('name','?')))}</b> (${esc(str(pos.get('symbol','?')))})\n" +
            f"{detail}\n"
            f"Tu entrada: {fmt_usd(pos['entry_usd'])} → ahora: <b>{fmt_usd(cur_usd)}</b> ({pnl:+.0f}%) · pico {fmt_usd(pos['peak_usd'])}\n"
            + pump_links(mint)
        )
        print("SALIDA", pos.get("symbol"), title, flush=True)
    elif level < prev:
        pos["sig_level"], pos["sig_title"] = level, title
    save_positions()

# ---------- motor de polling Dexscreener ----------
async def poll_loop():
    while True:
        await asyncio.sleep(POLL_S)
        now = time.time()
        mints = [m for m, t in tokens.items() if now - t["created"] <= PRUNE_S]
        for m in positions:
            if m not in tokens:
                tokens[m] = {"mint": m, "name": positions[m].get("name", "?"),
                             "symbol": positions[m].get("symbol", "?"), "created": now,
                             "mcap_usd": positions[m].get("cur_usd", 0), "buys5": 0,
                             "sells5": 0, "vol5": 0.0, "hist": [], "last_change": now}
            if m not in mints: mints.append(m)
        if not mints: continue
        data = await asyncio.to_thread(dex_batch, mints)
        stats["polls"] += 1
        stats["last_poll"] = now
        stats["dex_hits"] = len(data)
        for mint, d in data.items():
            t = tokens.get(mint)
            if not t or d["mc"] <= 0: continue
            if t["name"] in ("?", ""): t["name"] = d["name"]
            if t["symbol"] in ("?", ""): t["symbol"] = d["symbol"]
            prev_mc = t["mcap_usd"]
            # Guardia anti-glitch: un salto >50x en un poll suele ser un
            # par falso; se acepta solo si el siguiente poll lo confirma.
            if prev_mc > 0 and d["mc"] > prev_mc * 50:
                pend = t.get("pending_mc", 0)
                if not pend or not (0.5 * pend <= d["mc"] <= 2 * pend):
                    t["pending_mc"] = d["mc"]
                    print("glitch retenido", t["symbol"], fmt_usd(prev_mc), "->", fmt_usd(d["mc"]), flush=True)
                    continue
            t["pending_mc"] = 0
            t["mcap_usd"] = d["mc"]; t["buys5"] = d["buys5"]
            t["sells5"] = d["sells5"]; t["vol5"] = d["vol5"]
            if prev_mc <= 0 or abs(d["mc"] - prev_mc) / prev_mc > 0.005:
                t["last_change"] = now
            t["hist"].append((now, d["mc"]))
            t["hist"] = [(ts, mc) for ts, mc in t["hist"] if now - ts <= 180]
            check_alert(t, now)
            if mint in positions:
                update_position(mint, d["mc"], now)
        # prune viejas sin alerta ni posicion
        dead = [k for k, t in tokens.items() if now - t["created"] > PRUNE_S and k not in alerted and k not in positions]
        for k in dead: tokens.pop(k, None)

# ---------- comandos Telegram ----------
HELP = ("<b>RADAR — comandos</b>\n"
        "/vigilar &lt;contrato&gt; [mcap_entrada] — vigila una posición y te dice cuándo salir\n"
        "/posiciones — tus posiciones con señal actual\n"
        "/dejar &lt;contrato&gt; — deja de vigilar\n"
        "/estado — salud del radar (stream, polls, alertas)\n"
        "/bot — bot de trading (papel/real/off/panico)\n"
        "/keywords — memes famosos para el modo noticia\n"
        "/tendencias — lo que el bot investiga solo\n"
        "/trades — historial del bot\n"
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
        lastp = int(time.time() - stats["last_poll"]) if stats["last_poll"] else -1
        tg_send(
            "<b>ESTADO DEL RADAR</b>\n"
            f"Stream pump.fun (nuevas): {'🟢 conectado' if stats['stream_up'] else '🔴 caído'} · último dato hace {last}s\n"
            f"Precios Dexscreener: último poll hace {lastp}s · {stats['dex_hits']} monedas con datos\n"
            f"Monedas nuevas vistas: {stats['created']} · Polls: {stats['polls']}\n"
            f"Monedas en seguimiento ahora: {len(tokens)}\n"
            f"Alertas enviadas: {stats['alerts']} · Reconexiones: {stats['reconnects']}\n"
            f"SOL: ${sol_usd:.2f} · Encendido hace {up // 3600}h {(up % 3600) // 60}m\n"
            f"Posiciones vigiladas: {len(positions)} · Bot: {trader['mode']} ({len(trader['positions'])} abiertas, P&L hoy {trader['day_pnl']:+.4f} SOL)")
    elif cmd == "/vigilar" and len(parts) >= 2:
        mint = parts[1].strip()
        mc_dex, name, sym = await asyncio.to_thread(dex_mcap_usd, mint)
        t = tokens.get(mint)
        cur = (t["mcap_usd"] if t and t["mcap_usd"] > 0 else mc_dex)
        if t and t["name"] != "?": name, sym = t["name"], t["symbol"]
        entry = 0.0
        if len(parts) >= 3:
            try: entry = float(parts[2].replace("$", "").replace(",", ""))
            except Exception: entry = 0.0
        if entry <= 0: entry = cur
        if cur <= 0:
            tg_send("⚠️ No encontré esa moneda (¿contrato correcto?). Prueba de nuevo en unos segundos."); return
        now = time.time()
        positions[mint] = {"mint": mint, "name": name, "symbol": sym, "entry_usd": entry,
                           "cur_usd": cur, "peak_usd": max(cur, entry), "last_trade": now,
                           "last_change": now, "sig_level": 0, "sig_title": ""}
        save_positions()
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
    elif cmd == "/bot":
        arg = parts[1].lower() if len(parts) >= 2 else ""
        if arg in ("papel", "paper"):
            trader["mode"] = "paper"; save_trader()
            tg_send("📝 Bot en modo PAPEL: compra/vende virtual, sin dinero real.")
        elif arg == "real":
            if not PP_KEY:
                tg_send("⚠️ Falta la API key de PumpPortal en el servidor (PUMPPORTAL_API_KEY en /etc/apexs/radar.env). Sin eso el bot no puede operar real.")
            else:
                trader["mode"] = "real"; save_trader()
                bal = await asyncio.to_thread(sol_balance)
                btxt = f" Balance wallet: {bal:.4f} SOL." if bal is not None else ""
                tg_send(f"🤖 Bot en modo REAL: {TRADE_SOL} SOL por compra, máx {MAX_POS} posiciones, stop diario -{DAILY_LOSS} SOL.{btxt}\n/bot off apaga entradas · /bot panico vende todo.")
        elif arg == "off":
            trader["mode"] = "off"; save_trader()
            tg_send("⏸️ Bot apagado: no compra más. Las posiciones abiertas siguen con salidas automáticas.")
        elif arg in ("panico", "pánico"):
            now = time.time()
            for mint in list(trader["positions"].keys()):
                t = tokens.get(mint)
                mc = t["mcap_usd"] if t and t["mcap_usd"] > 0 else trader["positions"][mint]["entry_mc"]
                trader_sell(mint, 100, mc, now, "venta de pánico manual")
            tg_send("🚨 Pánico ejecutado: vendí todo lo abierto.")
        else:
            bal = await asyncio.to_thread(sol_balance) if trader["mode"] == "real" else None
            lines = [f"<b>BOT — {trader['mode'].upper()}</b>",
                     f"Por compra: {TRADE_SOL} SOL · máx posiciones {MAX_POS} · entrada mín {MIN_STARS}⭐",
                     f"P&L hoy: {trader['day_pnl']:+.4f} SOL (límite -{DAILY_LOSS})",
                     f"Balance papel: {trader['paper_sol']:.4f} SOL" + (f" · wallet real: {bal:.4f} SOL" if bal is not None else ""),
                     f"Posiciones abiertas: {len(trader['positions'])}"]
            for mint, pos in trader["positions"].items():
                t = tokens.get(mint)
                cur = t["mcap_usd"] if t and t["mcap_usd"] > 0 else pos["entry_mc"]
                pnl = (cur - pos["entry_mc"]) / pos["entry_mc"] * 100 if pos["entry_mc"] else 0
                lines.append(f"• {esc(pos['symbol'])} {pnl:+.0f}% · entrada {fmt_usd(pos['entry_mc'])} → {fmt_usd(cur)} [{pos.get('mode','?')}]")
            lines.append("\n/bot papel · /bot real · /bot off · /bot panico · /trades")
            tg_send("\n".join(lines))
    elif cmd == "/keywords":
        sub = parts[1].lower() if len(parts) >= 2 else "lista"
        kws = trader.setdefault("keywords", [])
        if sub == "add" and len(parts) >= 3:
            k = norm_kw(" ".join(parts[2:]))
            if k and k not in kws:
                kws.append(k); save_trader()
                tg_send(f"📰 Keyword agregada: «{esc(k)}». El bot entra antes en monedas con ese meme.")
            else:
                tg_send("Esa keyword ya está en la lista.")
        elif sub in ("quitar", "remove", "del") and len(parts) >= 3:
            k = norm_kw(" ".join(parts[2:]))
            if k in kws:
                kws.remove(k); save_trader()
                tg_send(f"Quité «{esc(k)}» de la lista.")
            else:
                tg_send("Esa keyword no estaba en la lista.")
        else:
            tg_send("<b>Keywords (memes famosos):</b>\n" + (", ".join(esc(k) for k in kws) if kws else "(ninguna todavía)") +
                    "\n\n/keywords add &lt;palabra&gt; · /keywords quitar &lt;palabra&gt;")
    elif cmd == "/tendencias":
        now = time.time()
        rows = []
        for k, h in hot.items():
            if not hot_active(k, now): continue
            cnt = len([x for x in h["times"] if now - x <= HOT_WINDOW_S])
            rows.append((cnt, k, h["src"], int((now - h["last"]) / 60)))
        rows.sort(reverse=True)
        if not rows:
            tg_send("🔥 Sin tendencias calientes ahora. El bot vigila picos de copias y Dexscreener cada 10 min.")
        else:
            lines = ["<b>🔥 Tendencias que el bot está investigando:</b>"]
            for cnt, k, src, mins in rows[:12]:
                lines.append(f"• «{esc(k)}» — {cnt} copias/30min · {'Dexscreener' if src == 'dex' else 'pico de copias'} · hace {mins}min")
            lines.append("\nTus keywords fijas: /keywords")
            tg_send("\n".join(lines))
    elif cmd == "/trades":
        if not trader["trades"]:
            tg_send("Sin trades todavía.")
        else:
            lines = ["<b>Últimos trades:</b>"]
            for tr in trader["trades"][-10:][::-1]:
                pnl = f" · P&L {tr['pnl_sol']:+.4f} SOL" if tr.get("pnl_sol") is not None else ""
                lines.append(f"{'🟢' if tr['side'] == 'buy' else '🔴'} {tr['side'].upper()} {esc(tr['symbol'])} {tr['sol']} SOL @ {fmt_usd(tr['mc'])} [{tr['mode']}]{pnl}")
            tg_send("\n".join(lines))
    elif cmd == "/vender" and len(parts) >= 2:
        mint = parts[1].strip()
        if mint in trader["positions"]:
            t = tokens.get(mint)
            mc = t["mcap_usd"] if t and t["mcap_usd"] > 0 else trader["positions"][mint]["entry_mc"]
            trader_sell(mint, 100, mc, time.time(), "venta manual")
        else:
            tg_send("Esa moneda no está en las posiciones del bot.")
    elif cmd == "/dejar" and len(parts) >= 2:
        mint = parts[1].strip()
        if positions.pop(mint, None):
            save_positions(); tg_send("Dejé de vigilar esa posición. 👋")
        else:
            tg_send("Esa posición no estaba vigilada.")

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

# ---------- stream pump.fun (solo creaciones, gratis) ----------
async def stream():
    while True:
        try:
            async with websockets.connect("wss://pumpportal.fun/api/data", ping_interval=20) as ws:
                await ws.send(json.dumps({"method": "subscribeNewToken"}))
                stats["stream_up"] = True
                print("stream conectado (solo nuevas)", flush=True)
                async for raw in ws:
                    try: m = json.loads(raw)
                    except Exception: continue
                    now = time.time()
                    stats["last_msg"] = now
                    if m.get("txType") == "create" and m.get("mint") and m["mint"] not in tokens:
                        stats["created"] += 1
                        for k in core_keys(m.get("name") or "", m.get("symbol") or ""):
                            hot_touch(k, now, "copias")
                        mc_sol = m.get("marketCapSol") or 0
                        tokens[m["mint"]] = {
                            "mint": m["mint"], "name": m.get("name") or "?",
                            "symbol": m.get("symbol") or "?",
                            "created": now,
                            "mcap_usd": mc_sol * sol_usd if sol_usd else 0,
                            "buys5": 0, "sells5": 0, "vol5": 0.0,
                            "hist": [(now, mc_sol * sol_usd)] if sol_usd and mc_sol else [],
                            "last_change": now,
                        }
        except Exception as e:
            print("stream error, reintento en 3s:", e, flush=True)
            stats["stream_up"] = False
            stats["reconnects"] += 1
            await asyncio.sleep(3)

async def watchdog():
    """Si el stream queda mudo +180s (socket zombie), fuerza reconexion."""
    while True:
        await asyncio.sleep(30)
        if stats["stream_up"] and stats["last_msg"] and time.time() - stats["last_msg"] > 180:
            print("watchdog: stream mudo +180s, forzando reconexion", flush=True)
            stats["stream_up"] = False
            # el cierre lo provoca el ping timeout de websockets; aqui solo
            # marcamos el estado para /estado y el heartbeat

async def heartbeat():
    while True:
        await asyncio.sleep(300)
        last = int(time.time() - stats["last_msg"]) if stats["last_msg"] else -1
        lastp = int(time.time() - stats["last_poll"]) if stats["last_poll"] else -1
        print(f"heartbeat: stream={'up' if stats['stream_up'] else 'down'} ultimo_dato={last}s "
              f"poll={lastp}s creadas={stats['created']} polls={stats['polls']} dex={stats['dex_hits']} "
              f"alertas={stats['alerts']} tokens={len(tokens)} reconexiones={stats['reconnects']} sol=${sol_usd:.2f}", flush=True)

async def main():
    print("Radar arrancando…", flush=True)
    await asyncio.gather(tg_loop(), sol_loop(), poll_loop(), fast_poll_loop(), dex_trending_loop(), stream(), watchdog(), heartbeat())

if __name__ == "__main__":
    asyncio.run(main())
