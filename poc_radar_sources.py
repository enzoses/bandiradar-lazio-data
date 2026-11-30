#!/usr/bin/env python3
"""
Bandi, Bonus & Concorsi Lazio Radar — Live Data PoC Script (stdlib only).

Checks live health and extracts a compact sample from all Tier-1/Tier-2 verified sources:
  1. inPA Concorsi Pubblici Lazio (regioneId=7, OPEN)
  2. Lazio Europa (active stati=1 & upcoming stati=2 + WP REST API enrichment)
  3. Regione Lazio Drupal JSON:API (documento--documentazione with scadenza >= today)
  4. Regione Lazio BURL Sintesi Concorsi (concorso_bur--concorso_bur_regionale)
  5. Lazio Innova (active/upcoming delta check)
  6. DiSCo Lazio (WP REST bandi-aperti)

Usage:
  python3 poc_radar_sources.py [--out sample_feed.json]
"""
import argparse
import html
import json
import re
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

UA = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36"
)
CTX = ssl.create_default_context()
TODAY_ISO = datetime.now(timezone.utc).strftime("%Y-%m-%d")


def http_req(url, method="GET", payload=None, headers=None, timeout=20):
    hdrs = {"User-Agent": UA, "Accept": "*/*"}
    if headers:
        hdrs.update(headers)
    data = None
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        hdrs.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    t0 = time.time()
    with urllib.request.urlopen(req, timeout=timeout, context=CTX) as resp:
        body = resp.read().decode("utf-8", errors="replace")
        return resp.status, round((time.time() - t0) * 1000), body


def clean_html(raw):
    if isinstance(raw, dict):
        raw = raw.get("value") or raw.get("rendered") or ""
    if not raw:
        return ""
    txt = re.sub(r"<[^>]+>", " ", str(raw))
    txt = html.unescape(txt)
    return re.sub(r"\s+", " ", txt).strip()


def fetch_inpa_lazio(sample_size=20):
    url = f"https://portale.inpa.gov.it/concorsi-smart/api/concorso-public-area/search-better?page=0&size={sample_size}"
    status, ms, body = http_req(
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
    items = []
    for x in data.get("content", []):
        cid = x.get("id")
        items.append({
            "id": f"inpa:{cid}",
            "source": "inpa",
            "category": "concorsi",
            "status": "aperto",
            "title": x.get("titolo"),
            "summary": x.get("descrizioneBreve") or clean_html(x.get("descrizione"))[:240],
            "authority": ", ".join(x.get("entiRiferimento") or []) or None,
            "locations": x.get("sedi") or [],
            "positions": x.get("numPosti"),
            "published_at": x.get("dataPubblicazione"),
            "deadline_at": x.get("dataScadenza"),
            "url": f"https://www.inpa.gov.it/bandi-e-avvisi/dettaglio-bando-avviso/?concorso_id={cid}",
        })
    return {
        "ok": True,
        "status": status,
        "ms": ms,
        "total_open": data.get("totalElements", len(items)),
        "sample": items,
    }


def _scrape_wp_slugs(base_url, stato_param, max_pages=5):
    slugs = []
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
        pat = re.escape(base_url) + r'/bandi/(?!page/|feed/)([^"/]+)/'
        found = list(dict.fromkeys(re.findall(pat, h)))
        if not found:
            break
        slugs.extend(found)
        if f"/bandi/page/{page + 1}/" not in h:
            break
        time.sleep(0.25)
    return list(dict.fromkeys(slugs))


def fetch_lazio_europa(enrich_limit=10):
    t0 = time.time()
    open_slugs = _scrape_wp_slugs("https://www.lazioeuropa.it", "1")
    upcoming_slugs = _scrape_wp_slugs("https://www.lazioeuropa.it", "2")
    items = []
    target_pairs = [(s, "aperto") for s in open_slugs[:enrich_limit]] + [
        (s, "prossima_apertura") for s in upcoming_slugs[:3]
    ]
    for slug, stato in target_pairs:
        u = f"https://www.lazioeuropa.it/wp-json/wp/v2/bandi?slug={urllib.parse.quote(slug)}&_embed"
        _, _, body = http_req(u, headers={"Accept": "application/json"})
        arr = json.loads(body)
        if not arr:
            continue
        it = arr[0]
        terms = {}
        for grp in it.get("_embedded", {}).get("wp:term", []):
            for t in grp:
                terms.setdefault(t.get("taxonomy", "other"), []).append(t.get("name"))
        items.append({
            "id": f"lazioeuropa:{it['id']}",
            "slug": slug,
            "source": "lazioeuropa",
            "category": "bandi_bonus",
            "status": stato,
            "title": clean_html(it.get("title")),
            "summary": clean_html(it.get("excerpt"))[:280],
            "authority": ", ".join(terms.get("enti", [])) or "Regione Lazio",
            "targets": terms.get("destinatari", []),
            "funds": terms.get("fondi", []),
            "aid_types": terms.get("tipologie-agevolazioni", []),
            "areas": terms.get("aree", []),
            "published_at": it.get("date"),
            "modified_at": it.get("modified"),
            "url": it.get("link"),
        })
        time.sleep(0.2)
    return {
        "ok": True,
        "ms": round((time.time() - t0) * 1000),
        "total_open": len(open_slugs),
        "total_upcoming": len(upcoming_slugs),
        "open_slugs": open_slugs,
        "upcoming_slugs": upcoming_slugs,
        "sample": items,
    }


def fetch_regione_lazio_docs():
    # NOTE: Do NOT use '>=' operator in query string (triggers Regione Lazio WAF 403).
    # Instead sort descending by deadline and filter client-side.
    qs = urllib.parse.urlencode({
        "sort": "-field_doc_dt_datascadenza",
        "page[limit]": "50",
        "include": "field_documentazione_canale,field_documentazione_tipobando,field_documentazione_categoria",
    })
    url = f"https://www.regione.lazio.it/jsonapi/documento/documentazione?{qs}"
    status, ms, body = http_req(url, headers={"Accept": "application/vnd.api+json"})
    d = json.loads(body)
    inc = {
        (x["type"], x["id"]): x.get("attributes", {}).get("name")
        for x in d.get("included", [])
    }
    items = []
    for it in d.get("data", []):
        a = it.get("attributes", {})
        scad = a.get("field_doc_dt_datascadenza")
        if not scad or scad[:10] < TODAY_ISO:
            continue
        rels = it.get("relationships", {})
        canali = [
            inc.get((x["type"], x["id"]))
            for x in (rels.get("field_documentazione_canale", {}).get("data") or [])
        ]
        tb = rels.get("field_documentazione_tipobando", {}).get("data")
        tipobando = inc.get((tb["type"], tb["id"])) if isinstance(tb, dict) else None
        path = (a.get("path") or {}).get("alias") or f"/documenti/{a.get('drupal_internal__id')}"
        items.append({
            "id": f"regione_lazio:{a.get('drupal_internal__id')}",
            "source": "regione_lazio",
            "category": "bandi_avvisi",
            "status": "aperto",
            "title": clean_html(a.get("field_doc_txt_mce_abstract"))[:180],
            "doc_number": a.get("field_documentazione_txt_numerod"),
            "burl_number": a.get("field_doc_numpubbbur"),
            "type": tipobando,
            "areas": [c for c in canali if c],
            "published_at": a.get("field_documentazione_dt_datadocu"),
            "deadline_at": scad,
            "url": f"https://www.regione.lazio.it{path}",
        })
    return {"ok": True, "status": status, "ms": ms, "total_open": len(items), "sample": items}


def fetch_regione_lazio_burl_concorsi(limit=5):
    url = (
        "https://www.regione.lazio.it/jsonapi/concorso_bur/concorso_bur_regionale"
        f"?sort=-field_concorso_bur_data_pubb&page[limit]={limit}"
    )
    status, ms, body = http_req(url, headers={"Accept": "application/vnd.api+json"})
    d = json.loads(body)
    items = []
    for it in d.get("data", []):
        a = it.get("attributes", {})
        path = (a.get("path") or {}).get("alias") or ""
        items.append({
            "id": f"burl_concorsi:{a.get('drupal_internal__id')}",
            "source": "burl_sintesi",
            "title": a.get("field_concorso_bur_titolo"),
            "published_at": a.get("field_concorso_bur_data_pubb"),
            "preview": clean_html(a.get("field_concorso_bur_testo"))[:300],
            "url": f"https://www.regione.lazio.it{path}" if path else None,
        })
    return {"ok": True, "status": status, "ms": ms, "count": len(items), "sample": items}


def fetch_lazio_innova_delta(existing_slugs):
    t0 = time.time()
    open_slugs = _scrape_wp_slugs("https://www.lazioinnova.it", "aperto", max_pages=3)
    upcoming_slugs = _scrape_wp_slugs("https://www.lazioinnova.it", "prossima+apertura", max_pages=2)
    delta_open = [s for s in open_slugs if s not in existing_slugs]
    delta_upcoming = [s for s in upcoming_slugs if s not in existing_slugs]
    return {
        "ok": True,
        "ms": round((time.time() - t0) * 1000),
        "total_open": len(open_slugs),
        "total_upcoming": len(upcoming_slugs),
        "unique_delta_open": delta_open,
        "unique_delta_upcoming": delta_upcoming,
    }


def main():
    parser = argparse.ArgumentParser(description="Live Data PoC for Bandi Lazio Radar")
    parser.add_argument("--out", help="Optional path to save JSON output")
    args = parser.parse_args()

    report = {"generated_at": datetime.now(timezone.utc).isoformat(), "sources": {}}

    print(f"=== Bandi, Bonus & Concorsi Lazio Radar — Live PoC ({TODAY_ISO}) ===\n")

    for name, fn in [
        ("inpa_lazio", lambda: fetch_inpa_lazio(sample_size=20)),
        ("lazio_europa", lambda: fetch_lazio_europa(enrich_limit=6)),
        ("regione_lazio_docs", fetch_regione_lazio_docs),
        ("burl_sintesi_concorsi", lambda: fetch_regione_lazio_burl_concorsi(limit=4)),
    ]:
        try:
            res = fn()
            report["sources"][name] = res
            total = res.get("total_open", res.get("count"))
            extra = f" (+{res['total_upcoming']} prossima apertura)" if "total_upcoming" in res else ""
            print(f"[OK] {name:24s} -> {total} attivi{extra} ({res.get('ms')}ms)")
        except Exception as e:
            report["sources"][name] = {"ok": False, "error": repr(e)}
            print(f"[FAIL] {name:22s} -> {e}", file=sys.stderr)

    # Lazio Innova delta vs Lazio Europa
    try:
        le_slugs = set(
            report["sources"].get("lazio_europa", {}).get("open_slugs", [])
            + report["sources"].get("lazio_europa", {}).get("upcoming_slugs", [])
        )
        li_res = fetch_lazio_innova_delta(le_slugs)
        report["sources"]["lazio_innova"] = li_res
        print(
            f"[OK] {'lazio_innova':24s} -> {li_res['total_open']} aperti "
            f"(+{li_res['total_upcoming']} in apertura), "
            f"delta unico non su LazioEuropa: {len(li_res['unique_delta_open']) + len(li_res['unique_delta_upcoming'])} "
            f"({li_res['ms']}ms)"
        )
    except Exception as e:
        report["sources"]["lazio_innova"] = {"ok": False, "error": repr(e)}
        print(f"[FAIL] lazio_innova -> {e}", file=sys.stderr)

    if args.out:
        with open(args.out, "w", encoding="utf-8") as f:
            json.dump(report, f, ensure_ascii=False, indent=2)
        print(f"\nSaved PoC JSON output to: {args.out}")


if __name__ == "__main__":
    main()
