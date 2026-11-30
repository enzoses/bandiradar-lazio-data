#!/usr/bin/env python3
"""
BandiRadar Lazio — Unified Zero-Cost ETL Pipeline (Python stdlib only).

Aggregates live active opportunities for residents, workers, students, families,
associations, farmers, and businesses in Lazio from verified official sources:
  1. inPA (Portale del Reclutamento)      — Concorsi pubblici nel Lazio (regioneId=7)
  2. Lazio Europa (lazioeuropa.it)        — Bandi Regionali, FESR, FSE+, PSR, PNRR, PAR GOL
  3. Regione Lazio (regione.lazio.it)     — Documentazione JSON:API (Bandi/Avvisi + Art. 16)
  4. BURL Sintesi Concorsi                — Sintesi URP bisettimanale dei concorsi sul BURL
  5. Lazio Innova (lazioinnova.it)        — Delta bandi imprese/startup non presenti su Lazio Europa
  6. DiSCo Lazio (laziodisco.it)          — Borse di studio e bandi aperti studenti universitari

Features:
  - Zero external Python dependencies (runs cleanly on GitHub Actions in ~10-20s)
  - Deduplication across Lazio Europa & Lazio Innova (by slug + normalized title)
  - Profile tag mapping for personalized user feed (8 profiles)
  - "Traduttore Burocratese -> Italiano" 4-point structured cards (chi, cosa, quando, come)
  - Optional incremental Gemini Flash enhancement if GEMINI_API_KEY env var is set
  - Per-source carry-over fallback if a portal has transient downtime

Usage:
  python3 build_feed.py [--out data/feed.json] [--copy-flutter ../flutter/assets/data/feed.json]
"""
import argparse
import hashlib
import html
import json
import os
import re
import shutil
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_OUT = SCRIPT_DIR / "data" / "feed.json"
CACHE_FILE = SCRIPT_DIR / "data" / "summaries_cache.json"

UA = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36"
)
CTX = ssl.create_default_context()
NOW_UTC = datetime.now(timezone.utc)
TODAY_ISO = NOW_UTC.strftime("%Y-%m-%d")
RECENT_CLOSED_CUTOFF_ISO = (NOW_UTC - timedelta(days=30)).strftime("%Y-%m-%d")

ITALIAN_MONTHS = {
    "gennaio": 1, "febbraio": 2, "marzo": 3, "aprile": 4,
    "maggio": 5, "giugno": 6, "luglio": 7, "agosto": 8,
    "settembre": 9, "ottobre": 10, "novembre": 11, "dicembre": 12,
}
MONTH_NAMES_IT = [
    "", "gennaio", "febbraio", "marzo", "aprile", "maggio", "giugno",
    "luglio", "agosto", "settembre", "ottobre", "novembre", "dicembre",
]

PRESERVE_ACRONYMS = {
    "PA", "ASL", "INPS", "INAIL", "OSS", "NCC", "PMI", "UE", "PNRR", "FESR",
    "FSE", "FSE+", "ARPA", "ATAC", "AMA", "CNR", "ENEA", "ISTAT", "CUP", "PEC",
    "SPID", "CIE", "BURL", "BUR", "PSR", "CSR", "GOL", "PAR", "STEP", "BEI",
    "WBO", "CPI", "AGEA", "ARSIAL", "CCIAA", "APS", "ETS", "ASD", "ODV", "ATI",
    "ATS", "ATER", "MEPA", "S.P.A.", "S.R.L.", "I", "II", "III", "IV", "V",
    "VI", "VII", "VIII", "IX", "X", "ICT", "AI", "IA", "STEM", "R&S", "C.C.N.L.",
    "CCNL", "D.LGS.", "L.R.", "D.G.R.", "DGR", "AUBAC", "AOU", "IRCCS", "MIUR",
    "MIM", "MUR", "MEF", "MASE", "MIMIT", "DISCO", "LAZIO", "ROMA",
}

LAZIO_PROVINCES = ["Roma", "Latina", "Frosinone", "Rieti", "Viterbo"]

INPA_PROC_MAP = {
    "TITOLI_ESAMI": "Per titoli ed esami",
    "ESAMI": "Per esami",
    "TITOLI": "Per soli titoli",
    "SOLO_TITOLI": "Per soli titoli",
    "TITOLI_COLLOQUIO": "Per titoli e colloquio",
    "COLLOQUIO": "Per colloquio",
    "MOBILITA": "Mobilità volontaria",
    "AVVISO": "Avviso / Selezione pubblica",
    "INCARICO": "Conferimento incarico",
}


# ---------------------------------------------------------------------------
# HTTP & Text Helpers
# ---------------------------------------------------------------------------

def http_req(url, method="GET", payload=None, headers=None, timeout=22, retries=2):
    hdrs = {"User-Agent": UA, "Accept": "*/*"}
    if headers:
        hdrs.update(headers)
    data = None
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        hdrs.setdefault("Content-Type", "application/json")

    last_err = None
    for attempt in range(retries + 1):
        req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
        t0 = time.time()
        try:
            with urllib.request.urlopen(req, timeout=timeout, context=CTX) as resp:
                raw = resp.read().decode("utf-8", errors="replace")
                return resp.status, round((time.time() - t0) * 1000), raw
        except urllib.error.HTTPError as e:
            last_err = e
            if e.code in (429, 500, 502, 503, 504) and attempt < retries:
                time.sleep(1.2 * (attempt + 1))
                continue
            raise
        except Exception as e:
            last_err = e
            if attempt < retries:
                time.sleep(1.0 * (attempt + 1))
                continue
            raise
    raise last_err


def clean_html(raw):
    if isinstance(raw, dict):
        raw = raw.get("value") or raw.get("rendered") or ""
    if not raw:
        return ""
    # Preserve line/block breaks as spaces
    txt = re.sub(r"<(br|p|div|li|tr|h[1-6])[^>]*>", " ", str(raw), flags=re.I)
    txt = re.sub(r"<[^>]+>", " ", txt)
    txt = html.unescape(txt)
    txt = txt.replace("\xa0", " ")
    return re.sub(r"\s+", " ", txt).strip()


def norm_key(text):
    t = clean_html(text).lower()
    t = re.sub(r"[^a-z0-9]+", " ", t)
    return t.strip()


def humanize_title(title):
    """Converts ALL-CAPS bureaucratic titles into clean, readable Italian sentence case."""
    t = clean_html(title)
    if not t:
        return "Avviso pubblico"
    # Remove noisy leading quotes or dashes
    t = t.strip(" -–—\"'")
    letters = [c for c in t if c.isalpha()]
    upper_ratio = (sum(1 for c in letters if c.isupper()) / len(letters)) if letters else 0
    if upper_ratio > 0.65 and len(letters) > 18:
        words = t.split()
        out = []
        for idx, w in enumerate(words):
            core = w.strip(".,;:()[]\"'/-–")
            core_u = core.upper()
            if core_u in PRESERVE_ACRONYMS:
                # Preserve exact acronym form
                out.append(w.upper() if core_u not in ("LAZIO", "ROMA") else w.capitalize())
            elif core_u in ("ROMA", "LAZIO", "LATINA", "FROSINONE", "RIETI", "VITERBO", "ITALIA"):
                out.append(w.capitalize())
            elif idx == 0:
                out.append(w.capitalize())
            else:
                out.append(w.lower())
        t = " ".join(out)
        # Capitalize after colon or dash if helpful
        t = re.sub(r"(:\s+)([a-z])", lambda m: m.group(1) + m.group(2).upper(), t)
    if len(t) > 190:
        t = t[:187].rsplit(" ", 1)[0] + "…"
    return t


def format_date_it(iso_str):
    if not iso_str or len(iso_str) < 10:
        return None
    try:
        y, m, d = int(iso_str[0:4]), int(iso_str[5:7]), int(iso_str[8:10])
        return f"{d} {MONTH_NAMES_IT[m]} {y}"
    except Exception:
        return iso_str[:10]


def extract_deadline_from_text(text):
    """Extracts the most plausible future/recent Italian deadline date from free text."""
    if not text:
        return None, None

    # Priority 1: explicit deadline phrases ("entro il ...", "al ...", "scadenza ...", "chiusura ...")
    ctx_patterns = [
        r"(?:entro(?:\s+le\s+ore\s+[\d:.]+)?\s+(?:del|il)|fino\s+al|scadenza(?:\s+domande)?[:\s]+(?:il\s+)?|alle\s+ore\s+[\d:.]+\s+del|chiusura[:\s]+(?:il\s+)?|termine(?:\s+ultimo)?[:\s]+(?:il\s+)?)\s*(\d{1,2})[°º]?\s+(gennaio|febbraio|marzo|aprile|maggio|giugno|luglio|agosto|settembre|ottobre|novembre|dicembre)\s+(202[6-9]|203\d)",
        r"(?:entro(?:\s+le\s+ore\s+[\d:.]+)?\s+(?:del|il)|fino\s+al|scadenza(?:\s+domande)?[:\s]+|chiusura[:\s]+|termine[:\s]+)\s*(\d{1,2})[/.-](\d{1,2})[/.-](202[6-9]|203\d)",
    ]
    candidates = []
    for pat in ctx_patterns:
        for m in re.finditer(pat, text, flags=re.I):
            g = m.groups()
            try:
                day = int(g[0])
                month = ITALIAN_MONTHS[g[1].lower()] if not g[1].isdigit() else int(g[1])
                year = int(g[2])
                iso = f"{year:04d}-{month:02d}-{day:02d}"
                datetime.strptime(iso, "%Y-%m-%d")
                candidates.append((iso, m.group(0).strip()))
            except Exception:
                pass

    if candidates:
        # Only trust future deadlines (>= today) for active calls; past dates in multi-window calls are historical
        future = [c for c in candidates if c[0] >= TODAY_ISO]
        if future:
            chosen = future[-1]
            return chosen[0], f"Entro il {format_date_it(chosen[0])}"
        return None, "Aperto a finestre / sportello — verifica termini"

    # Priority 2: check for "a sportello / fino ad esaurimento"
    if re.search(r"esaurimento\s+(?:delle\s+)?risorse|a\s+sportello|senza\s+scadenza", text, re.I):
        return None, "A sportello fino a esaurimento risorse"

    return None, None


def extract_amount_badge(text):
    """Extracts a clean short monetary badge like '55 milioni €' or 'Fino a 25.000 €'."""
    if not text:
        return None
    # e.g. "55 milioni di euro" / "2,5 milioni di euro"
    m = re.search(r"\b(\d+(?:[.,]\d+)?)\s+milioni\s+(?:di\s+)?(?:euro|€)", text, re.I)
    if m:
        return f"{m.group(1)} M€"
    # e.g. "fino a 20.000 euro" / "contributo massimo di € 30.000"
    m = re.search(r"(?:fino\s+a|massimo\s+(?:di\s+)?|contributo\s+(?:di\s+)?)\s*(?:€\s*)?(\d{1,3}(?:\.\d{3})+(?:,\d{2})?)\s*(?:euro|€)?", text, re.I)
    if m:
        val = m.group(1).split(",")[0]
        return f"Fino a {val} €"
    # e.g. "€ 500.000" or "500.000 euro"
    m = re.search(r"(?:€\s*(\d{1,3}(?:\.\d{3})+)|(\d{1,3}(?:\.\d{3})+)\s*(?:euro|€))", text, re.I)
    if m:
        val = m.group(1) or m.group(2)
        return f"{val} €"
    return None


def extract_platform_hint(text, source):
    t = (text or "").lower()
    if "gecoweb" in t:
        return "Domanda online su GeCoWEB Plus (con SPID/CIE)"
    if "inpa" in t or source == "inpa":
        return "Candidatura online sul portale ufficiale inPA (SPID/CIE/CNS)"
    if "sian" in t or "agea" in t:
        return "Domanda tramite portale SIAN / AGEA o CAA abilitato"
    if "pec" in t:
        return "Invio domanda via PEC secondo le istruzioni dell'avviso ufficiale"
    if "sicer" in t or source == "burl_sintesi":
        return "Verifica i singoli bandi nella sintesi ufficiale del BURL"
    if "efamilies" in t or "efamiglie" in t or "laziocrea" in t or "bandi.regione.lazio.it" in t:
        return "Domanda online sul portale regionale dedicato (con SPID/CIE)"
    return "Consulta la scheda ufficiale per istruzioni e invio domanda"


def map_profiles(kind, text, targets=None, areas=None, funds=None):
    """Maps an opportunity to 1..3 user profiles for personalized radar filtering."""
    profiles = set()
    blob = " ".join([
        text or "",
        " ".join(targets or []),
        " ".join(areas or []),
        " ".join(funds or []),
    ]).lower()

    if kind in ("concorso", "burl") or any(w in blob for w in ("concorso", "reclutamento", "art. 16", "avviamento al lavoro", "selezione pubblica", "mobilità")):
        profiles.add("concorsi")

    if any(w in blob for w in ("impres", "pmi", "micro-impres", "startup", "start-up", "liberi professionisti", "partita iva", "artigian", "commercio", "credito", "internazionalizz", "gecoweb", "aziende", "industria", "innovazione", "basket bond")):
        profiles.add("imprese")

    if any(w in blob for w in ("agricol", "feasr", "psr", "csr", "agea", "pesca", "feampa", "apicolt", "agrifood", "allevament", "zootecn", "rurale", "pac ")):
        profiles.add("agricoltura")

    if any(w in blob for w in ("giovan", "18-29", "under 35", "under 30", "servizio civile", "- di 18 anni", "talenti", "apprendistato")):
        profiles.add("giovani")

    if any(w in blob for w in ("student", "scuol", "universit", "borsa di studio", "borse di studio", "disco", "dottorat", "laureat", "istruzione", "campus")):
        profiles.add("studenti")

    if any(w in blob for w in ("lavoro", "occupazione", "par gol", "tirocini", "formazione", "disoccupat", "disabil", "art. 16", "l. 68/99", "categorie protette", "apprendistato")):
        profiles.add("lavoro")

    if any(w in blob for w in ("associazion", "no-profit", "non profit", "terzo settore", "ets", "aps", "odv", "sport", "cultura", "cinema", "spettacolo", "audiovisivo", "teatro", "turismo", "comuni", "enti locali")):
        profiles.add("associazioni")

    if any(w in blob for w in ("famigl", "cittadin", "persone fisiche", "affitto", "casa", "trasport", "benessere", "salute", "inclusione", "disabil", "bonus", "buoni servizio", "voucher", "isee", "anziani", "donne")):
        profiles.add("famiglie")

    if not profiles:
        profiles.add("concorsi" if kind == "concorso" else "famiglie")

    # Deterministic priority order
    order = ["concorsi", "famiglie", "giovani", "studenti", "lavoro", "imprese", "agricoltura", "associazioni"]
    return [p for p in order if p in profiles]


def build_deterministic_4p(item_meta, body_text):
    """Builds a clean, readable 4-point 'Burocratese -> Italiano' card without LLM cost."""
    kind = item_meta["kind"]
    source = item_meta["source"]
    deadline_text = item_meta.get("deadline_text") or (
        f"Entro il {format_date_it(item_meta['deadline_at'])}" if item_meta.get("deadline_at") else "Verifica apertura/scadenza nella scheda ufficiale"
    )

    if kind == "concorso" and source == "inpa":
        figura = item_meta.get("figura") or ""
        enti = item_meta.get("authority") or "Pubblica Amministrazione"
        posti = item_meta.get("positions")
        sedi = ", ".join(item_meta.get("provinces") or ["Lazio"])
        proc = item_meta.get("proc_label") or "Selezione pubblica"

        chi = f"Candidati in possesso dei requisiti del bando per il profilo: {figura}." if figura else f"Candidati idonei secondo i requisiti indicati nel bando di {enti}."
        posti_str = f"{posti} {'posto' if posti == 1 else 'posti'} " if posti else "Posti indicati nel bando "
        cosa = f"{posti_str}presso {enti} ({sedi}). Procedura: {proc}."
        quando = deadline_text
        come = extract_platform_hint(body_text, source)
        return {"chi": chi, "cosa": cosa, "quando": quando, "come": come}

    if kind == "burl":
        pub = format_date_it(item_meta.get("published_at")) or "ultima edizione"
        chi = "Cittadini, candidati a concorsi di Comuni/ASL del Lazio e professionisti interessati agli atti regionali."
        preview = (body_text or "")[:210].rsplit(" ", 1)[0] + "…" if len(body_text or "") > 210 else (body_text or "Sintesi dei concorsi e avvisi pubblicati sul BURL.")
        cosa = f"Estratto ufficiale URP dal Bollettino del {pub}: {preview}"
        quando = f"Pubblicato sul BURL del {pub} (le singole scadenze decorrono dalla pubblicazione)."
        come = "Apri la sintesi ufficiale Regione Lazio per leggere ogni singolo atto e i link ai PDF."
        return {"chi": chi, "cosa": cosa, "quando": quando, "come": come}

    # Bandi / Bonus / Avvisi
    targets = item_meta.get("targets") or []
    areas = item_meta.get("areas") or []
    aid = item_meta.get("aid_type") or "Contributo / Avviso pubblico"
    amount = item_meta.get("amount_badge")

    if targets:
        chi = ", ".join(targets[:5]) + (" e altri soggetti indicati nel bando." if len(targets) > 5 else ".")
    elif areas:
        chi = f"Soggetti del Lazio operanti nell'ambito: {', '.join(areas[:3])}."
    else:
        chi = "Destinatari residenti o operanti nel Lazio secondo i requisiti dell'avviso ufficiale."

    short_desc = clean_html(item_meta.get("excerpt") or body_text or "")
    if len(short_desc) > 220:
        short_desc = short_desc[:217].rsplit(" ", 1)[0] + "…"
    amount_part = f" ({amount})" if amount else ""
    if short_desc:
        cosa = f"{aid}{amount_part}. {short_desc}"
    else:
        cosa = f"{aid}{amount_part} promosso da {item_meta.get('authority') or 'Regione Lazio'}."

    quando = deadline_text
    come = extract_platform_hint(body_text or short_desc, source)
    return {"chi": chi, "cosa": cosa, "quando": quando, "come": come}


# ---------------------------------------------------------------------------
# Optional Incremental Gemini Flash Synthesizer (0€ Free Tier when key is set)
# ---------------------------------------------------------------------------

def load_summary_cache():
    if CACHE_FILE.exists():
        try:
            with open(CACHE_FILE, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass
    return {}


def save_summary_cache(cache):
    CACHE_FILE.parent.mkdir(parents=True, exist_ok=True)
    with open(CACHE_FILE, "w", encoding="utf-8") as f:
        json.dump(cache, f, ensure_ascii=False, indent=2)


def maybe_enhance_with_gemini(items, max_calls=25):
    """
    If GEMINI_API_KEY is present in env, translates ONLY new/changed complex bandi
    into crystal-clear 4-point Italian summaries, caching results by content hash.
    Falls back silently to deterministic 4-point summaries if key is absent or quota fails.
    """
    api_key = os.environ.get("GEMINI_API_KEY", "").strip()
    cache = load_summary_cache()
    if not api_key:
        # Still reuse any previously cached LLM summaries if available
        reused = 0
        for it in items:
            h = it.pop("_content_hash", "")
            raw_text = it.pop("_raw_text", "")
            cached = cache.get(it["id"])
            if cached and cached.get("hash") == h and isinstance(cached.get("summary_4p"), dict):
                it["summary_4p"] = cached["summary_4p"]
                it["summary_mode"] = "llm"
                reused += 1
        return reused, 0

    endpoint = (
        "https://generativelanguage.googleapis.com/v1beta/models/"
        f"gemini-2.0-flash:generateContent?key={urllib.parse.quote(api_key)}"
    )
    calls = 0
    reused = 0
    active_ids = set()

    for it in items:
        active_ids.add(it["id"])
        h = it.pop("_content_hash", "")
        raw_text = it.pop("_raw_text", "")
        cached = cache.get(it["id"])
        if cached and cached.get("hash") == h and isinstance(cached.get("summary_4p"), dict):
            it["summary_4p"] = cached["summary_4p"]
            it["summary_mode"] = "llm"
            reused += 1
            continue

        # Prioritize bandi & Regione Lazio avvisi (highest bureaucratic complexity)
        if calls >= max_calls or it["kind"] == "burl":
            continue

        prompt = (
            "Sei un traduttore dal burocratese all'italiano semplice per cittadini del Lazio.\n"
            "Rispondi SOLO con un oggetto JSON valido con esattamente 4 chiavi: "
            "\"chi\", \"cosa\", \"quando\", \"come\" (ciascuna max 180 caratteri, tono chiaro, zero sigle inutili).\n\n"
            f"Titolo: {it['title']}\n"
            f"Ente: {it.get('authority') or 'Regione Lazio'}\n"
            f"Scadenza nota: {it.get('deadline_text') or it.get('deadline_at') or 'non indicata'}\n"
            f"Testo ufficiale:\n{raw_text[:2400]}"
        )
        try:
            _, _, body = http_req(
                endpoint,
                method="POST",
                payload={
                    "contents": [{"parts": [{"text": prompt}]}],
                    "generationConfig": {
                        "temperature": 0.2,
                        "responseMimeType": "application/json",
                    },
                },
                timeout=20,
                retries=1,
            )
            resp_json = json.loads(body)
            txt = resp_json["candidates"][0]["content"]["parts"][0]["text"]
            parsed = json.loads(txt)
            if all(k in parsed and isinstance(parsed[k], str) and parsed[k].strip() for k in ("chi", "cosa", "quando", "come")):
                s4 = {k: parsed[k].strip() for k in ("chi", "cosa", "quando", "come")}
                it["summary_4p"] = s4
                it["summary_mode"] = "llm"
                cache[it["id"]] = {"hash": h, "summary_4p": s4, "updated_at": TODAY_ISO}
                calls += 1
                time.sleep(0.3)
        except Exception as e:
            print(f"  [warn] Gemini fallback for {it['id']}: {e}", file=sys.stderr)
            break

    # Prune stale cache entries not in active feed (keep cache lean)
    pruned = {k: v for k, v in cache.items() if k in active_ids}
    save_summary_cache(pruned)
    return reused, calls


# ---------------------------------------------------------------------------
# Source 1: inPA — Concorsi Pubblici nel Lazio (regioneId="7")
# ---------------------------------------------------------------------------

def fetch_inpa():
    t0 = time.time()
    all_items = []
    page = 0
    total_pages = 1
    page_size = 50

    while page < total_pages and page < 10:
        url = (
            "https://portale.inpa.gov.it/concorsi-smart/api/"
            f"concorso-public-area/search-better?page={page}&size={page_size}"
        )
        _, _, body = http_req(
            url,
            method="POST",
            payload={"regioneId": "7", "status": ["OPEN"]},
            headers={
                "Accept": "application/json",
                "Origin": "https://www.inpa.gov.it",
                "Referer": "https://www.inpa.gov.it/",
            },
        )
        data = json.loads(body)
        total_pages = data.get("totalPages", 1)
        for x in data.get("content", []):
            cid = x.get("id")
            if not cid:
                continue
            raw_sedi = x.get("sedi") or []
            provinces = [p for p in LAZIO_PROVINCES if any(p.lower() in s.lower() for s in raw_sedi)]
            is_national = any("nazionale" in s.lower() for s in raw_sedi)
            if not provinces:
                provinces = ["Nazionale"] if is_national else ["Lazio"]

            scad_iso = (x.get("dataScadenza") or "")[:10] or None
            if scad_iso and scad_iso < TODAY_ISO:
                continue

            pub_iso = (x.get("dataPubblicazione") or "")[:10] or None
            enti = humanize_title(", ".join(x.get("entiRiferimento") or [])) or "Pubblica Amministrazione"
            posti = x.get("numPosti")
            figura = x.get("figuraRicercata") or ""
            proc_raw = x.get("tipoProcedura") or ""
            proc_label = INPA_PROC_MAP.get(proc_raw, proc_raw.replace("_", " ").capitalize() if proc_raw else "Concorso pubblico")
            desc_plain = clean_html(x.get("descrizioneBreve") or x.get("descrizione") or "")
            title = humanize_title(x.get("titolo") or figura or "Concorso pubblico")

            deadline_text = f"Entro il {format_date_it(scad_iso)}" if scad_iso else "Verifica scadenza su inPA"
            amount_badge = f"{posti} {'posto' if posti == 1 else 'posti'}" if isinstance(posti, int) and posti > 0 else None

            cats = x.get("categorie") or ["Concorso"]
            settori = x.get("settori") or []
            tags = list(dict.fromkeys([c for c in cats if c] + [s for s in settori if s] + ([proc_label] if proc_label else [])))[:4]

            meta = {
                "kind": "concorso",
                "source": "inpa",
                "authority": enti,
                "provinces": provinces,
                "positions": posti,
                "figura": figura,
                "proc_label": proc_label,
                "deadline_at": scad_iso,
                "deadline_text": deadline_text,
            }
            summary_4p = build_deterministic_4p(meta, desc_plain)
            profiles = map_profiles("concorso", f"{title} {figura} {enti} {desc_plain}", areas=settori)
            if "concorsi" not in profiles:
                profiles.insert(0, "concorsi")

            content_hash = hashlib.sha1(f"{title}|{scad_iso}|{desc_plain[:300]}".encode()).hexdigest()[:12]
            all_items.append({
                "id": f"inpa:{cid}",
                "kind": "concorso",
                "source": "inpa",
                "source_label": "inPA Concorsi",
                "status": "aperto",
                "title": title,
                "authority": enti,
                "profiles": profiles,
                "provinces": provinces,
                "is_national": is_national,
                "aid_type": cats[0] if cats else "Concorso",
                "amount_badge": amount_badge,
                "positions": posti,
                "published_at": pub_iso,
                "deadline_at": scad_iso,
                "deadline_text": deadline_text,
                "official_url": f"https://www.inpa.gov.it/bandi-e-avvisi/dettaglio-bando-avviso/?concorso_id={cid}",
                "summary_4p": summary_4p,
                "summary_mode": "structured",
                "tags": tags,
                "_content_hash": content_hash,
                "_raw_text": desc_plain,
            })
        page += 1
        if page < total_pages:
            time.sleep(0.2)

    return all_items, round((time.time() - t0) * 1000)


# ---------------------------------------------------------------------------
# Source 2 & 5: Lazio Europa + Lazio Innova (WordPress REST API + Active Slugs)
# ---------------------------------------------------------------------------

def _scrape_wp_active_slugs(base_url, stato_param, max_pages=6):
    slugs = []
    pat = re.escape(base_url) + r'/bandi/(?!page/|feed/)([^"/]+)/'
    for page in range(1, max_pages + 1):
        u = (
            f"{base_url}/bandi/page/{page}/?stati={stato_param}"
            if page > 1
            else f"{base_url}/bandi/?stati={stato_param}"
        )
        try:
            _, _, h = http_req(u)
        except urllib.error.HTTPError:
            break
        found = list(dict.fromkeys(re.findall(pat, h)))
        if not found:
            break
        slugs.extend(found)
        if f"/bandi/page/{page + 1}/" not in h:
            break
        time.sleep(0.2)
    return list(dict.fromkeys(slugs))


def _fetch_wp_bandi_by_slugs(base_url, slugs):
    """Fetches WordPress bandi in batches using ?slug=s1,s2,...&_embed (fast!)."""
    by_slug = {}
    batch_size = 20
    for i in range(0, len(slugs), batch_size):
        chunk = slugs[i : i + batch_size]
        qs = urllib.parse.urlencode({
            "slug": ",".join(chunk),
            "per_page": str(len(chunk)),
            "_embed": "1",
        })
        u = f"{base_url}/wp-json/wp/v2/bandi?{qs}"
        _, _, body = http_req(u, headers={"Accept": "application/json"})
        arr = json.loads(body)
        for it in arr:
            if it.get("slug"):
                by_slug[it["slug"]] = it
        time.sleep(0.2)
    return by_slug


def _wp_item_to_record(it, stato, source_id, source_label):
    terms = {}
    for grp in it.get("_embedded", {}).get("wp:term", []):
        for t in grp:
            terms.setdefault(t.get("taxonomy", "other"), []).append(t.get("name"))

    title = humanize_title(clean_html(it.get("title")))
    excerpt = clean_html(it.get("excerpt"))
    yoast_desc = clean_html((it.get("yoast_head_json") or {}).get("description") or "")
    body_plain = clean_html(it.get("content"))
    # Prefer yoast/excerpt if informative, then body
    lead_text = yoast_desc if len(yoast_desc) > len(excerpt) else excerpt
    combined = f"{lead_text} {body_plain}"

    scad_iso, scad_text = extract_deadline_from_text(f"{lead_text} {body_plain[:2500]}")
    if stato == "prossima_apertura" and not scad_text:
        scad_text = "In prossima apertura (verifica date ufficiali)"
    elif not scad_text:
        scad_text = "Aperto — verifica termini sulla scheda ufficiale"

    amount_badge = extract_amount_badge(f"{lead_text} {body_plain[:1800]}")
    targets = terms.get("destinatari", [])
    funds = terms.get("fondi", []) or terms.get("tipologie-fondi", [])
    aids = terms.get("tipologie-agevolazioni", [])
    areas = terms.get("aree", []) or terms.get("tematiche", [])
    enti = terms.get("enti", [])
    authority = ", ".join(enti[:2]) if enti else ("Lazio Innova S.p.A." if source_id == "lazioinnova" else "Regione Lazio")

    meaningful_aids = [a for a in aids if a.strip().lower() not in ("altro", "aiuto")]
    aid_type = meaningful_aids[0] if meaningful_aids else "Bando / Contributo"
    tags = list(dict.fromkeys(funds[:2] + meaningful_aids[:2] + areas[:2]))[:4]
    profiles = map_profiles("bando", f"{title} {lead_text} {body_plain[:900]}", targets=targets, areas=areas, funds=funds)

    meta = {
        "kind": "bando",
        "source": source_id,
        "authority": authority,
        "targets": targets,
        "areas": areas,
        "aid_type": aid_type,
        "amount_badge": amount_badge,
        "excerpt": lead_text or body_plain[:240],
        "deadline_at": scad_iso,
        "deadline_text": scad_text,
    }
    summary_4p = build_deterministic_4p(meta, body_plain[:2000])
    content_hash = hashlib.sha1(f"{title}|{stato}|{it.get('modified')}|{lead_text[:200]}".encode()).hexdigest()[:12]

    return {
        "id": f"{source_id}:{it['id']}",
        "slug": it.get("slug"),
        "kind": "bando",
        "source": source_id,
        "source_label": source_label,
        "status": stato,
        "title": title,
        "authority": authority,
        "profiles": profiles,
        "provinces": ["Lazio"],
        "is_national": False,
        "aid_type": aid_type,
        "amount_badge": amount_badge,
        "published_at": (it.get("date") or "")[:10] or None,
        "deadline_at": scad_iso,
        "deadline_text": scad_text,
        "official_url": it.get("link"),
        "summary_4p": summary_4p,
        "summary_mode": "structured",
        "tags": tags,
        "_content_hash": content_hash,
        "_raw_text": f"{lead_text}\n{body_plain[:2200]}",
    }


def fetch_lazio_europa():
    t0 = time.time()
    base = "https://www.lazioeuropa.it"
    open_slugs = _scrape_wp_active_slugs(base, "1")
    upcoming_slugs = _scrape_wp_active_slugs(base, "2")
    all_slugs = list(dict.fromkeys(open_slugs + upcoming_slugs))
    by_slug = _fetch_wp_bandi_by_slugs(base, all_slugs)

    items = []
    for s in open_slugs:
        if s in by_slug:
            items.append(_wp_item_to_record(by_slug[s], "aperto", "lazioeuropa", "Lazio Europa"))
    for s in upcoming_slugs:
        if s in by_slug and s not in open_slugs:
            items.append(_wp_item_to_record(by_slug[s], "prossima_apertura", "lazioeuropa", "Lazio Europa"))
    return items, round((time.time() - t0) * 1000)


def fetch_lazio_innova(existing_slugs, existing_titles):
    t0 = time.time()
    base = "https://www.lazioinnova.it"
    open_slugs = _scrape_wp_active_slugs(base, "aperto", max_pages=3)
    upcoming_slugs = _scrape_wp_active_slugs(base, "prossima+apertura", max_pages=2)
    delta_open = [s for s in open_slugs if s not in existing_slugs]
    delta_upcoming = [s for s in upcoming_slugs if s not in existing_slugs and s not in delta_open]
    all_delta = delta_open + delta_upcoming
    by_slug = _fetch_wp_bandi_by_slugs(base, all_delta) if all_delta else {}

    items = []
    for s, stato in [(x, "aperto") for x in delta_open] + [(x, "prossima_apertura") for x in delta_upcoming]:
        it = by_slug.get(s)
        if not it:
            continue
        title_norm = norm_key(clean_html(it.get("title")))
        if title_norm in existing_titles:
            continue
        items.append(_wp_item_to_record(it, stato, "lazioinnova", "Lazio Innova"))
    return items, round((time.time() - t0) * 1000)


# ---------------------------------------------------------------------------
# Source 3: Regione Lazio Drupal JSON:API — Documenti (Bandi e Avvisi attivi)
# ---------------------------------------------------------------------------

def fetch_regione_lazio_docs():
    t0 = time.time()
    # IMPORTANT: Do NOT use '>=' operator in query string (triggers Regione Lazio WAF 403).
    qs = urllib.parse.urlencode({
        "sort": "-field_doc_dt_datascadenza",
        "page[limit]": "50",
        "include": "field_documentazione_canale,field_documentazione_tipobando,field_documentazione_categoria",
    })
    url = f"https://www.regione.lazio.it/jsonapi/documento/documentazione?{qs}"
    _, _, body = http_req(url, headers={"Accept": "application/vnd.api+json"})
    d = json.loads(body)
    inc = {
        (x["type"], x["id"]): x.get("attributes", {}).get("name")
        for x in d.get("included", [])
    }

    items = []
    for it in d.get("data", []):
        a = it.get("attributes", {})
        scad_full = a.get("field_doc_dt_datascadenza")
        scad_iso = scad_full[:10] if scad_full else None
        if not scad_iso or scad_iso < TODAY_ISO:
            continue

        rels = it.get("relationships", {})
        canali = [
            inc.get((x["type"], x["id"]))
            for x in (rels.get("field_documentazione_canale", {}).get("data") or [])
        ]
        canali = [c for c in canali if c]
        tb = rels.get("field_documentazione_tipobando", {}).get("data")
        tipobando = inc.get((tb["type"], tb["id"])) if isinstance(tb, dict) else "Avviso Pubblico"

        abstract = clean_html(a.get("field_doc_txt_mce_abstract"))
        if not abstract:
            continue

        # Detect if this is actually an art. 16 / public recruitment notice
        is_art16 = bool(re.search(r"art\.?\s*16|avviamento\s+al\s+lavoro|assunzione|concorso", abstract, re.I))
        kind = "concorso" if is_art16 else "bando"

        # Build cleaner title from abstract (strip leading legislative boilerplate if possible)
        clean_t = re.sub(r"^(?:Determinazione|Deliberazione|DGR|PR\s+FSE\+?\s*2021-?\s*2027\s*[-–]\s*)", "", abstract, flags=re.I).strip(" -–:.")
        title = humanize_title(clean_t if len(clean_t) > 25 else abstract)

        path = (a.get("path") or {}).get("alias") or f"/documenti/{a.get('drupal_internal__id')}"
        burl_num = a.get("field_doc_numpubbbur")
        doc_num = a.get("field_documentazione_txt_numerod")
        scad_note = clean_html(a.get("field_doc_testo_scadenza"))
        deadline_text = f"Entro il {format_date_it(scad_iso)}" + (f" ({scad_note})" if scad_note and len(scad_note) < 60 else "")
        amount_badge = extract_amount_badge(abstract)
        provinces = [p for p in LAZIO_PROVINCES if p.lower() in abstract.lower()] or ["Lazio"]

        tags = list(dict.fromkeys(([tipobando] if tipobando else []) + canali[:2] + ([f"BURL n.{burl_num}"] if burl_num else [])))[:4]
        profiles = map_profiles(kind, abstract, areas=canali)
        if is_art16 and "lavoro" not in profiles:
            profiles.append("lavoro")

        meta = {
            "kind": kind,
            "source": "regione_lazio",
            "authority": "Regione Lazio",
            "provinces": provinces,
            "areas": canali,
            "aid_type": "Avviso art. 16 / Lavoro" if is_art16 else (tipobando or "Avviso Pubblico"),
            "amount_badge": amount_badge,
            "excerpt": abstract,
            "deadline_at": scad_iso,
            "deadline_text": deadline_text,
        }
        summary_4p = build_deterministic_4p(meta, abstract)
        content_hash = hashlib.sha1(f"{doc_num}|{scad_iso}|{abstract[:250]}".encode()).hexdigest()[:12]

        items.append({
            "id": f"regione_lazio:{a.get('drupal_internal__id')}",
            "kind": kind,
            "source": "regione_lazio",
            "source_label": "Regione Lazio",
            "status": "aperto",
            "title": title,
            "authority": "Regione Lazio",
            "profiles": profiles,
            "provinces": provinces,
            "is_national": False,
            "aid_type": meta["aid_type"],
            "amount_badge": amount_badge,
            "published_at": a.get("field_documentazione_dt_datadocu"),
            "deadline_at": scad_iso,
            "deadline_text": deadline_text,
            "official_url": f"https://www.regione.lazio.it{path}",
            "summary_4p": summary_4p,
            "summary_mode": "structured",
            "tags": tags,
            "_content_hash": content_hash,
            "_raw_text": abstract,
        })

    return items, round((time.time() - t0) * 1000)


# ---------------------------------------------------------------------------
# Source 4: BURL — Sintesi Ufficiale Concorsi & Avvisi (JSON:API)
# ---------------------------------------------------------------------------

def fetch_burl_sintesi(limit=6):
    t0 = time.time()
    url = (
        "https://www.regione.lazio.it/jsonapi/concorso_bur/concorso_bur_regionale"
        f"?sort=-field_concorso_bur_data_pubb&page[limit]={limit}"
    )
    _, _, body = http_req(url, headers={"Accept": "application/vnd.api+json"})
    d = json.loads(body)
    items = []

    for it in d.get("data", []):
        a = it.get("attributes", {})
        pub_iso = a.get("field_concorso_bur_data_pubb")
        title = clean_html(a.get("field_concorso_bur_titolo")) or f"Sintesi BURL del {format_date_it(pub_iso)}"
        testo = clean_html(a.get("field_concorso_bur_testo"))
        path = (a.get("path") or {}).get("alias")
        if not path:
            continue

        provinces = [p for p in LAZIO_PROVINCES if p.lower() in testo.lower()] or ["Lazio"]
        meta = {
            "kind": "burl",
            "source": "burl_sintesi",
            "published_at": pub_iso,
        }
        summary_4p = build_deterministic_4p(meta, testo)
        content_hash = hashlib.sha1(f"{title}|{pub_iso}|{testo[:200]}".encode()).hexdigest()[:12]

        items.append({
            "id": f"burl:{a.get('drupal_internal__id')}",
            "kind": "burl",
            "source": "burl_sintesi",
            "source_label": "BURL Lazio",
            "status": "aperto",
            "title": title,
            "authority": "Bollettino Ufficiale Regione Lazio",
            "profiles": ["concorsi", "lavoro"],
            "provinces": provinces,
            "is_national": False,
            "aid_type": "Bollettino BURL",
            "amount_badge": None,
            "published_at": pub_iso,
            "deadline_at": None,
            "deadline_text": f"BURL del {format_date_it(pub_iso)}" if pub_iso else "Ultima edizione BURL",
            "official_url": f"https://www.regione.lazio.it{path}",
            "summary_4p": summary_4p,
            "summary_mode": "structured",
            "tags": ["BURL", "Concorsi Enti Locali", "Graduatorie"],
            "_content_hash": content_hash,
            "_raw_text": testo[:2200],
        })

    return items, round((time.time() - t0) * 1000)


# ---------------------------------------------------------------------------
# Source 6: DiSCo Lazio — Borse di Studio & Bandi Studenti (WP REST)
# ---------------------------------------------------------------------------

def fetch_laziodisco():
    t0 = time.time()
    url = "https://www.laziodisco.it/wp-json/wp/v2/posts?categories=358&per_page=10"
    _, _, body = http_req(url, headers={"Accept": "application/json"})
    arr = json.loads(body)
    items = []
    for it in arr:
        title = humanize_title(clean_html(it.get("title")))
        excerpt = clean_html(it.get("excerpt"))
        content = clean_html(it.get("content"))
        scad_iso, scad_text = extract_deadline_from_text(f"{excerpt} {content[:2000]}")
        if scad_iso and scad_iso < TODAY_ISO:
            continue
        amount_badge = extract_amount_badge(f"{excerpt} {content[:1500]}")
        meta = {
            "kind": "bando",
            "source": "laziodisco",
            "authority": "DiSCo Lazio",
            "targets": ["Studenti universitari del Lazio"],
            "areas": ["Diritto allo studio"],
            "aid_type": "Borsa / Contributo Studenti",
            "amount_badge": amount_badge,
            "excerpt": excerpt or content[:220],
            "deadline_at": scad_iso,
            "deadline_text": scad_text or "Aperto — verifica termini su DiSCo Lazio",
        }
        summary_4p = build_deterministic_4p(meta, content[:1800])
        content_hash = hashlib.sha1(f"{title}|{it.get('modified')}".encode()).hexdigest()[:12]
        items.append({
            "id": f"laziodisco:{it['id']}",
            "kind": "bando",
            "source": "laziodisco",
            "source_label": "DiSCo Lazio",
            "status": "aperto",
            "title": title,
            "authority": "DiSCo Lazio",
            "profiles": ["studenti", "giovani"],
            "provinces": ["Lazio"],
            "is_national": False,
            "aid_type": "Borsa / Bonus Studenti",
            "amount_badge": amount_badge,
            "published_at": (it.get("date") or "")[:10] or None,
            "deadline_at": scad_iso,
            "deadline_text": meta["deadline_text"],
            "official_url": it.get("link"),
            "summary_4p": summary_4p,
            "summary_mode": "structured",
            "tags": ["Università", "Diritto allo studio", "DiSCo Lazio"],
            "_content_hash": content_hash,
            "_raw_text": f"{excerpt}\n{content[:2000]}",
        })
    return items, round((time.time() - t0) * 1000)


# ---------------------------------------------------------------------------
# Main Orchestrator
# ---------------------------------------------------------------------------

def load_previous_feed(out_path):
    if out_path.exists():
        try:
            with open(out_path, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass
    return None


def main():
    parser = argparse.ArgumentParser(description="Build unified BandiRadar Lazio JSON feed.")
    parser.add_argument("--out", default=str(DEFAULT_OUT), help="Output JSON feed path")
    parser.add_argument("--copy-flutter", help="Optional path to also copy feed.json for Flutter bundled fallback")
    args = parser.parse_args()

    out_path = Path(args.out).resolve()
    out_path.parent.mkdir(parents=True, exist_ok=True)
    prev_feed = load_previous_feed(out_path)
    prev_by_source = {}
    if prev_feed:
        for it in prev_feed.get("items", []):
            prev_by_source.setdefault(it.get("source"), []).append(it)

    all_items = []
    sources_health = []
    le_slugs = set()
    le_titles = set()

    print(f"=== BandiRadar Lazio ETL Pipeline ({TODAY_ISO}) ===\n")

    def run_source(source_id, fn):
        try:
            res_items, ms = fn()
            sources_health.append({"id": source_id, "ok": True, "count": len(res_items), "ms": ms})
            print(f"  [OK]   {source_id:16s} -> {len(res_items):3d} record ({ms}ms)")
            return res_items
        except Exception as e:
            carried = [
                x for x in prev_by_source.get(source_id, [])
                if not x.get("deadline_at") or x["deadline_at"] >= TODAY_ISO
            ]
            sources_health.append({
                "id": source_id, "ok": False, "count": len(carried),
                "carried_over": len(carried), "error": str(e)[:180],
            })
            print(f"  [WARN] {source_id:16s} -> errore ({e}), carry-over={len(carried)}", file=sys.stderr)
            return carried

    # 1. inPA
    all_items.extend(run_source("inpa", fetch_inpa))

    # 2. Lazio Europa
    le_items = run_source("lazioeuropa", fetch_lazio_europa)
    for it in le_items:
        if it.get("slug"):
            le_slugs.add(it["slug"])
        le_titles.add(norm_key(it.get("title")))
    all_items.extend(le_items)

    # 3. Regione Lazio Docs
    rl_items = run_source("regione_lazio", fetch_regione_lazio_docs)
    # Soft dedup vs Lazio Europa titles
    for it in rl_items:
        if norm_key(it.get("title")) not in le_titles:
            all_items.append(it)

    # 4. BURL Sintesi
    all_items.extend(run_source("burl_sintesi", fetch_burl_sintesi))

    # 5. Lazio Innova (delta)
    all_items.extend(run_source("lazioinnova", lambda: fetch_lazio_innova(le_slugs, le_titles)))

    # 6. DiSCo Lazio
    all_items.extend(run_source("laziodisco", fetch_laziodisco))

    # Optional Gemini incremental enhancement (0€ free tier when GEMINI_API_KEY is set)
    reused, new_llm = maybe_enhance_with_gemini(all_items)
    if reused or new_llm:
        print(f"  [AI]   Gemini 4-point cache: reused={reused}, generated={new_llm}")

    # Clean internal helper keys & sort smartly
    for it in all_items:
        it.pop("slug", None)
        it.pop("_content_hash", None)
        it.pop("_raw_text", None)

    # Retain recently closed items (expired within last 30 days) from previous feed
    # so users can check recent outcomes/rankings without cluttering active defaults.
    active_ids = {it["id"] for it in all_items}
    recent_closed_count = 0
    if prev_feed:
        for old in prev_feed.get("items", []):
            oid = old.get("id")
            if not oid or oid in active_ids or old.get("kind") == "burl":
                continue
            closed_ref = old.get("deadline_at") or old.get("closed_at") or old.get("published_at")
            if closed_ref and RECENT_CLOSED_CUTOFF_ISO <= closed_ref[:10] <= TODAY_ISO:
                archived = dict(old)
                archived["status"] = "chiuso"
                archived.setdefault("closed_at", TODAY_ISO)
                all_items.append(archived)
                active_ids.add(oid)
                recent_closed_count += 1
            elif not closed_ref and old.get("status") != "chiuso":
                # Rolling call disappeared from active portal -> keep as closed for 30 days
                archived = dict(old)
                archived["status"] = "chiuso"
                archived["closed_at"] = TODAY_ISO
                all_items.append(archived)
                active_ids.add(oid)
                recent_closed_count += 1

    # Sort: open with nearest deadline first, then open without deadline, then upcoming, then BURL, then recently closed
    def sort_key(it):
        if it.get("status") == "chiuso":
            return (4, -(int((it.get("deadline_at") or it.get("closed_at") or "2000-01-01")[:10].replace("-", ""))), 0)
        if it["kind"] == "burl":
            return (3, "9999-99-99", -(int((it.get("published_at") or "2000-01-01").replace("-", ""))))
        if it["status"] == "prossima_apertura":
            return (2, it.get("deadline_at") or "9999-99-99", 0)
        if it.get("deadline_at"):
            return (0, it["deadline_at"], 0)
        return (1, "9999-99-99", -(int((it.get("published_at") or "2000-01-01").replace("-", ""))))

    all_items.sort(key=sort_key)

    # Compute rich stats (active vs recent closed)
    by_kind = {}
    by_source = {}
    by_profile = {}
    expiring_soon = 0
    active_total = 0
    for it in all_items:
        if it.get("status") == "chiuso":
            continue
        active_total += 1
        by_kind[it["kind"]] = by_kind.get(it["kind"], 0) + 1
        by_source[it["source"]] = by_source.get(it["source"], 0) + 1
        for p in it.get("profiles", []):
            by_profile[p] = by_profile.get(p, 0) + 1
        if it.get("deadline_at"):
            try:
                days_left = (datetime.strptime(it["deadline_at"], "%Y-%m-%d").date() - NOW_UTC.date()).days
                if 0 <= days_left <= 7:
                    expiring_soon += 1
            except Exception:
                pass

    feed = {
        "schema_version": 1,
        "generated_at": NOW_UTC.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "stats": {
            "total": active_total,
            "recent_closed": recent_closed_count,
            "expiring_7d": expiring_soon,
            "by_kind": by_kind,
            "by_source": by_source,
            "by_profile": by_profile,
        },
        "sources_health": sources_health,
        "items": all_items,
    }

    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(feed, f, ensure_ascii=False, separators=(",", ":"))

    size_kb = out_path.stat().st_size / 1024
    print(f"\n✔ Feed generato: {out_path} ({len(all_items)} opportunità, {size_kb:.1f} KB)")
    print(f"  Per tipo:    {by_kind}")
    print(f"  Per profilo: {by_profile}")
    print(f"  In scadenza <= 7 giorni: {expiring_soon}")

    if args.copy_flutter:
        dest = Path(args.copy_flutter).resolve()
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(out_path, dest)
        print(f"✔ Snapshot bundled copiato in: {dest}")


if __name__ == "__main__":
    main()
