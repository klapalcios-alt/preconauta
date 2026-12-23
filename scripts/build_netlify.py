"""Monta a pasta Netlify/ pronta para publicar (arrastar no painel da Netlify).

O que faz:
1. Copia o site estatico de site/ para Netlify/.
2. Le data/<liga>/site.json (gerado pelo sync_topdeck.py) e grava uma versao
   enxuta em Netlify/data/<liga>/site.json, so com o que o site usa:
   - tira decklists completas (deck_raw), standings, tables, IDs da TopDeck etc.;
   - marca empates (is_draw);
   - junta o comandante de cada deck (commanders), usado para mostrar a arte do Scryfall;
   - conta os precons cadastrados no Deck_map.csv (deck_catalog);
   - marca os jogos listados em ban_exclusions.json (deck_ignored = 1): eles nao contam
     nas estatisticas do deck (ex.: alguem jogou com um deck que ja estava banido);
   - junta o encerramento da temporada e o resultado da final (finais.json).
3. Gera o relatorio PRIVADO relatorios/jogos_com_deck_banido.csv (fora da pasta Netlify,
   nao vai para o site): quem jogou com um deck depois de ele ter sido banido, por liga.

Uso:
    python scripts/build_netlify.py            # gera Netlify/ na raiz do projeto
    python scripts/build_netlify.py --out dist # gera em outra pasta
"""
from __future__ import annotations

import argparse
import csv
import json
import shutil
import sys
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
LEAGUES = ["presencial", "online", "presencial2x2", "online2x2"]

MATCH_FIELDS = [
    "tid", "tournament_name", "start_date", "month", "round", "table",
    "player_name", "is_winner", "deck_key", "deck_name_en", "deck_url", "colecao",
]
MATCH_FIELDS_2X2 = ["team_key", "team_name", "teammate_name"]
SCORE_FIELDS = [
    "tid", "player_name", "tournament_name", "start_date", "month", "matches", "wins",
    "draws", "losses", "points_match", "win_rate", "opp_win_rate", "event_rank",
    "event_points", "event_players",
]
SCORE_FIELDS_2X2 = ["team_key", "team_name", "event_teams"]


def pick(row: dict, fields: list[str]) -> dict:
    return {k: row.get(k) for k in fields if k in row}


def is_draw(m: dict) -> int:
    """Empate da mesa (winner = Draw) ou do jogador (status = Draw, empate parcial)."""
    if str(m.get("winner_name") or m.get("winner_id") or "").strip().lower() == "draw":
        return 1
    status = str(m.get("status") or "").strip().lower()
    return int("draw" in status or "empate" in status)


def first_commander(value) -> str | None:
    """'A / B' ou 'A; B' -> 'A' (a arte usada e a do primeiro comandante)."""
    if not value or not isinstance(value, str):
        return None
    for sep in (" / ", ";", "|"):
        if sep in value:
            value = value.split(sep)[0]
    return value.strip() or None


def commanders_of(raw: dict) -> dict[str, Counter]:
    """deck_key -> contagem de comandantes, cruzando standings (comandante) com matches (deck)."""
    deck_by_player_event: dict[tuple, str] = {}
    for m in raw.get("matches", []):
        if m.get("deck_key"):
            deck_by_player_event[(m.get("tid"), m.get("player_name"))] = m["deck_key"]
    found: dict[str, Counter] = defaultdict(Counter)
    for s in raw.get("standings", []):
        cmd = first_commander(s.get("commanders"))
        deck = deck_by_player_event.get((s.get("tid"), s.get("player_name")))
        if cmd and deck:
            found[deck][cmd] += 1
    return found


def deck_catalog_size() -> int | None:
    path = ROOT / "Deck_map.csv"
    if not path.exists():
        return None
    with open(path, encoding="utf-8-sig", newline="") as f:
        rows = list(csv.DictReader(f))
    names = {(r.get("Nome ENG") or r.get("Nome PT-BR") or "").strip().lower() for r in rows}
    names.discard("")
    return len(names)


def deck_names() -> set[str]:
    """Nomes de deck como aparecem no site (PT-BR do Deck_map.csv, ou ingles se nao houver)."""
    with open(ROOT / "Deck_map.csv", encoding="utf-8-sig", newline="") as f:
        return {(r.get("Nome PT-BR") or r.get("Nome ENG") or "").strip() for r in csv.DictReader(f)} - {""}


def load_seasons() -> dict[str, dict]:
    """finais.json, por ano: temporada encerrada e final de cada liga (null = ainda sem resultado)."""
    path = ROOT / "finais.json"
    if not path.exists():
        return {}
    with open(path, encoding="utf-8-sig") as f:
        return json.load(f)


def check_final(league: str, final: dict | None, sides: set[str], decks: set[str]) -> list[str]:
    """Confere nomes, decks e placar da final digitada a mao. Devolve a lista de problemas."""
    if final is None:
        return []
    errors = []
    winners, played = final["winners"], final["decks"]
    for side, games in played.items():
        if side not in sides:
            errors.append(f"{league}: '{side}' nao aparece nesta liga")
        if len(games) != len(winners):
            errors.append(f"{league}: '{side}' tem decks para {len(games)} jogos, mas a final teve {len(winners)}")
        errors += [f"{league}: deck '{d}' nao esta no Deck_map.csv" for g in games for d in g if d not in decks]
    wins = Counter(w for w in winners if w)
    errors += [f"{league}: vencedor '{w}' nao esta entre os finalistas" for w in wins if w not in played]
    champion = final["champion"]
    if any(wins[champion] <= n for side, n in wins.items() if side != champion) or not wins[champion]:
        errors.append(f"{league}: '{champion}' nao e quem mais venceu na final ({dict(wins)})")
    return errors


def norm(value) -> str:
    return " ".join(str(value or "").split()).casefold()


def load_exclusions() -> list[dict]:
    """ban_exclusions.json: jogos que nao contam para o deck (liga, tid, jogador, deck)."""
    path = ROOT / "ban_exclusions.json"
    if not path.exists():
        return []
    with open(path, encoding="utf-8") as f:
        rows = json.load(f)
    for r in rows:
        r["_hits"] = 0
    return rows


# Limites de banimento de cada liga (iguais aos de site/assets/js/core.js).
BAN_RULES = {
    "presencial": (24, 1 / 3),
    "online": (12, 1 / 3),
    "presencial2x2": (24, 0.4875),
    "online2x2": (12, 0.4875),
}
REPORT = ROOT / "relatorios" / "jogos_com_deck_banido.csv"


def banned_plays(league: str, data: dict) -> list[dict]:
    """Mesma regra do site (banTimeline): eventos em ordem de data; o deck e banido no evento em que
    atinge o limite da liga e continua banido. Devolve os jogos feitos com ele depois disso."""
    min_games, min_wr = BAN_RULES[league]
    events: dict[str, dict] = {}
    for m in data["matches"]:
        events.setdefault(m["tid"], {"date": m.get("start_date") or "", "name": m.get("tournament_name") or m["tid"]})
    order = sorted(events, key=lambda tid: (events[tid]["date"], events[tid]["name"].casefold()))
    by_event: dict[str, list] = defaultdict(list)
    for m in data["matches"]:
        if m.get("deck_key"):
            by_event[m["tid"]].append(m)

    state: dict[str, dict] = {}
    plays: dict[tuple, dict] = {}
    for tid in order:
        ev = events[tid]
        touched = set()
        for m in by_event[tid]:
            key = f"{ev['date'][:4]}|{m['deck_key']}"
            s = state.setdefault(key, {"games": 0, "wins": 0, "ban": None})
            if s["ban"]:
                k = (tid, m.get("player_name"), m["deck_key"])
                r = plays.setdefault(k, {
                    "liga": league, "data": ev["date"], "evento": ev["name"], "tid": tid,
                    "jogador": m.get("player_name"), "dupla": m.get("team_name") or "",
                    "deck": m["deck_key"], "banido_desde": s["ban"]["date"], "evento_do_ban": s["ban"]["name"],
                    "mesas": 0, "vitorias": 0, "empates": 0, "derrotas": 0,
                })
                r["mesas"] += 1
                if int(m.get("is_winner") or 0) == 1:
                    r["vitorias"] += 1
                elif int(m.get("is_draw") or 0) == 1:
                    r["empates"] += 1
                else:
                    r["derrotas"] += 1
                continue
            if m.get("deck_ignored"):
                continue
            s["games"] += 1
            s["wins"] += int(m.get("is_winner") or 0)
            touched.add(key)
        for key in touched:
            s = state[key]
            if not s["ban"] and s["games"] >= min_games and s["wins"] / s["games"] >= min_wr:
                s["ban"] = {"date": ev["date"], "name": ev["name"]}
    return sorted(plays.values(), key=lambda r: (r["data"], r["jogador"] or ""), reverse=True)


def write_report(rows: list[dict]) -> None:
    REPORT.parent.mkdir(exist_ok=True)
    cols = ["liga", "data", "evento", "tid", "jogador", "dupla", "deck", "banido_desde",
            "evento_do_ban", "mesas", "vitorias", "empates", "derrotas"]
    # utf-8-sig + ponto e virgula: abre certinho no Excel em portugues.
    with open(REPORT, "w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cols, delimiter=";")
        w.writeheader()
        w.writerows(rows)


def slim(raw: dict, league: str, commanders: dict[str, str], catalog: int | None, exclusions: list[dict] | None = None) -> dict:
    is2x2 = league.endswith("2x2")
    mf = MATCH_FIELDS + (MATCH_FIELDS_2X2 if is2x2 else [])
    sf = SCORE_FIELDS + (SCORE_FIELDS_2X2 if is2x2 else [])
    rules = [e for e in (exclusions or []) if e.get("league", league) == league]
    matches = []
    for m in raw.get("matches", []):
        row = pick(m, mf)
        row["is_draw"] = is_draw(m)
        for e in rules:
            if (m.get("tid") == e.get("tid") and norm(m.get("player_name")) == norm(e.get("player"))
                    and norm(m.get("deck_key")) == norm(e.get("deck"))):
                row["deck_ignored"] = 1
                e["_hits"] += 1
        matches.append(row)
    decks_used = {m.get("deck_key") for m in matches if m.get("deck_key")}
    out = {
        "league": league,
        "last_updated": raw.get("last_updated"),
        "last_updated_at": raw.get("last_updated_at"),
        "deck_catalog": catalog,
        "commanders": {d: c for d, c in sorted(commanders.items()) if d in decks_used},
        "matches": matches,
        "event_scores": [pick(r, sf) for r in raw.get("event_scores", [])],
        "league_table": raw.get("league_table", []),
        "deck_stats": raw.get("deck_stats", []),
    }
    if is2x2:
        out["team_event_scores"] = [pick(r, SCORE_FIELDS) for r in raw.get("team_event_scores", [])]
        out["team_league_table"] = raw.get("team_league_table", [])
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", default="Netlify", help="pasta de saida (padrao: Netlify)")
    args = ap.parse_args()
    out = (ROOT / args.out).resolve()
    if out == ROOT or ROOT not in out.parents:
        print(f"Pasta de saida invalida: {out}", file=sys.stderr)
        return 1

    raws = {}
    for lg in LEAGUES:
        p = ROOT / "data" / lg / "site.json"
        if not p.exists():
            print(f"AVISO: {p} nao existe; liga {lg} ficara sem dados.", file=sys.stderr)
            continue
        with open(p, encoding="utf-8") as f:
            raws[lg] = json.load(f)
    if not raws:
        print("Nenhum data/<liga>/site.json encontrado. Rode o run_sync.ps1 antes.", file=sys.stderr)
        return 1

    # Comandante de cada deck juntando todas as ligas: o 2x2 nao traz comandante,
    # mas usa os mesmos precons do Mesao, entao aproveita o que veio das outras ligas.
    total: dict[str, Counter] = defaultdict(Counter)
    for raw in raws.values():
        for deck, cnt in commanders_of(raw).items():
            total[deck].update(cnt)
    commanders = {deck: cnt.most_common(1)[0][0] for deck, cnt in total.items()}
    catalog = deck_catalog_size()
    exclusions = load_exclusions()
    seasons = load_seasons()
    # Confere antes de mexer na pasta de saida: um nome errado nao pode derrubar o site publicado.
    names = deck_names() if seasons else set()
    errors = []
    for year, season in seasons.items():
        for lg, raw in raws.items():
            field = "team_name" if lg.endswith("2x2") else "player_name"
            sides = {m.get(field) for m in raw["matches"] if str(m.get("start_date") or "").startswith(year)}
            errors += check_final(lg, season["leagues"].get(lg), sides, names)
    if errors:
        print("Corrija o finais.json:\n  " + "\n  ".join(errors), file=sys.stderr)
        return 1

    # Esvazia a pasta em vez de apagá-la: no Windows apagar falha se ela estiver aberta no Explorer.
    out.mkdir(exist_ok=True)
    for child in out.iterdir():
        if child.is_dir():
            shutil.rmtree(child)
        else:
            child.unlink()
    shutil.copytree(ROOT / "site", out, dirs_exist_ok=True)

    report: list[dict] = []
    for lg, raw in raws.items():
        data = slim(raw, lg, commanders, catalog, exclusions)
        data["seasons"] = {y: {"closed": s["closed"], "final": s["leagues"].get(lg)} for y, s in seasons.items()}
        report += banned_plays(lg, data)
        dest = out / "data" / lg / "site.json"
        dest.parent.mkdir(parents=True, exist_ok=True)
        with open(dest, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
        events = len({m["tid"] for m in data["matches"]})
        print(f"{lg:14} {events:3} eventos  {len(data['matches']):5} linhas  "
              f"{len(data['commanders']):3} comandantes  {dest.stat().st_size / 1024:7.0f} KB")

    write_report(report)
    print()
    print(f"Relatorio privado (nao vai para o site): {REPORT}")
    for lg in LEAGUES:
        n = sum(1 for r in report if r["liga"] == lg)
        if n:
            print(f"  {lg:14} {n:3} casos de jogo com deck ja banido")

    for year, season in seasons.items():
        for lg in raws:
            final = season["leagues"].get(lg)
            print(f"Final {year} {lg:14} {final['champion'] if final else 'SEM RESULTADO (preencha o finais.json)'}")

    for e in exclusions:
        if e["_hits"]:
            print(f"Desconsiderado para o deck: {e['player']} com {e['deck']} em {e['tid']} ({e['_hits']} jogos)")
        else:
            print(f"AVISO: ban_exclusions.json nao achou {e.get('player')} / {e.get('deck')} em {e.get('tid')}. "
                  "Confira o nome do jogador, do deck e o tid.", file=sys.stderr)

    print(f"\nPronto: {out}\nArraste essa pasta em https://app.netlify.com/ (Deploys > arraste e solte).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
