// Núcleo de dados da Liga Preconauta: carregamento, filtros e todos os cálculos.
// Nada aqui mexe na tela — a interface fica em ui.js e nas páginas.

/* Regras de cada liga (iguais às do scripts/sync_topdeck.py). */
export const LEAGUES = {
  presencial: {
    name: "Mesão Presencial", short: "Presencial", is2x2: false,
    blurb: "Mesas de 4 jogadores nos encontros ao vivo.",
    discard: 3, preserveBestMonth: false,
    ban: { games: 24, wr: 1 / 3, label: "33,33%" },
  },
  online: {
    name: "Mesão Online", short: "Online", is2x2: false,
    blurb: "Partidas remotas com a comunidade inteira.",
    discard: 2, preserveBestMonth: true,
    ban: { games: 12, wr: 1 / 3, label: "33,33%" },
  },
  presencial2x2: {
    name: "2x2 Presencial", short: "2x2 Presencial", is2x2: true,
    blurb: "Duplas contra duplas, ao vivo.",
    discard: 3, preserveBestMonth: false,
    ban: { games: 24, wr: 0.4875, label: "48,75%" },
  },
  online2x2: {
    name: "2x2 Online", short: "2x2 Online", is2x2: true,
    blurb: "Duplas contra duplas, à distância.",
    discard: 2, preserveBestMonth: false,
    ban: { games: 12, wr: 0.4875, label: "48,75%" },
  },
};
export const LEAGUE_IDS = Object.keys(LEAGUES);

/* ---------- Utilidades ---------- */
const num = (v) => (Number.isFinite(Number(v)) ? Number(v) : 0);
const byText = (a, b) => String(a).localeCompare(String(b), "pt-BR", { sensitivity: "base" });

/** Igual ao normalize_lookup_key do Python: sem acentos, minúsculo, só letras/números. */
export function lookupKey(value) {
  return String(value ?? "")
    .normalize("NFKD").replace(/[̀-ͯ]/g, "")
    .toLowerCase().replace(/[^a-z0-9]+/g, " ").trim();
}

/** Empate vem pronto do gerador de dados (is_draw = 1). */
const isDraw = (m) => Number(m.is_draw) === 1;

export function quarterOf(month) {
  return Math.floor((Number(String(month).slice(5, 7)) - 1) / 3) + 1;
}

/* ---------- URL ---------- */
/** Só aceita as 4 ligas (Object.hasOwn evita nomes como "__proto__"). */
export const isLeague = (id) => typeof id === "string" && Object.hasOwn(LEAGUES, id);

export function currentLeague() {
  const id = new URLSearchParams(location.search).get("league");
  return isLeague(id) ? id : "presencial";
}

/** Monta o link de uma página mantendo a liga. */
export function pageUrl(page, league, params = {}) {
  const q = new URLSearchParams({ league, ...params });
  for (const [k, v] of [...q]) if (v === "" || v == null) q.delete(k);
  return `${page}?${q}`;
}

/* ---------- Carregamento ---------- */
const cache = new Map();

/* Publicado (Netlify): data/<liga>/site.json ao lado das páginas.
   Teste local abrindo /site/ a partir da raiz do projeto: usa os dados gerados em Netlify/data/. */
const DATA_DIRS = ["data", "../Netlify/data"];

async function fetchLeague(id) {
  let res;
  for (const dir of DATA_DIRS) {
    res = await fetch(`${dir}/${id}/site.json`, { cache: "no-cache" });
    if (res.status !== 404) break;
  }
  return res;
}

export function loadLeague(id) {
  if (!cache.has(id)) {
    cache.set(id, fetchLeague(id)
      .then((res) => {
        if (!res.ok) throw new Error(`Não foi possível carregar os dados da liga (${res.status}).`);
        return res.json();
      })
      .then((raw) => prepare(raw, id)));
  }
  return cache.get(id);
}

/** Organiza os dados brutos: marca empates, tamanho das mesas e monta a lista de eventos. */
function prepare(raw, id) {
  const cfg = LEAGUES[id];
  const matches = (raw.matches || []).map((m) => ({
    ...m,
    key: `${m.tid}|${m.round}|${m.table}`,
    win: Number(m.is_winner) === 1,
    draw: isDraw(m),
    deckIgnored: Number(m.deck_ignored) === 1, // jogo que não conta para o deck (ban_exclusions.json)
    deck: m.deck_key || m.deck_name_en || null,
    // "lado" da mesa: o jogador no Mesão, a dupla no 2x2
    side: cfg.is2x2 ? m.team_key || m.team_name || m.player_name : m.player_name,
  }));

  const sidesByTable = new Map();
  for (const m of matches) {
    if (!sidesByTable.has(m.key)) sidesByTable.set(m.key, new Set());
    sidesByTable.get(m.key).add(m.side);
  }
  for (const m of matches) m.tableSize = sidesByTable.get(m.key).size;

  const scores = raw.event_scores || [];
  const events = new Map();
  for (const r of [...matches, ...scores]) {
    if (!r.tid || !r.start_date || events.has(r.tid)) continue;
    const month = r.month || r.start_date.slice(0, 7);
    events.set(r.tid, {
      tid: r.tid,
      name: r.tournament_name || r.tid,
      date: r.start_date,
      month,
      year: Number(month.slice(0, 4)),
      quarter: quarterOf(month),
    });
  }
  const eventList = [...events.values()].sort((a, b) => a.date.localeCompare(b.date) || byText(a.name, b.name));

  // 2x2: liga a linha de pontuação da dupla (nome) à chave da dupla
  const teamKeyByName = new Map();
  for (const m of matches) if (m.team_name && m.team_key) teamKeyByName.set(`${m.tid}|${m.team_name}`, m.team_key);

  const decks = new Map();
  for (const d of raw.deck_stats || []) decks.set(d.deck_key, d);

  const bans = banTimeline(cfg, matches, eventList);

  return {
    id, cfg, matches, scores, events, eventList, decks, bans,
    teamScores: raw.team_event_scores || [],
    teamKeyByName,
    commanders: raw.commanders || {},
    deckCatalog: raw.deck_catalog || null,
    aliases: raw.player_aliases || {},
    leagueTable: raw.league_table || [],
    teamLeagueTable: raw.team_league_table || [],
    updated: raw.last_updated || null,
    seasons: raw.seasons || {}, // por ano: encerramento e resultado da final (finais.json)
  };
}

/* ---------- Banimento evento a evento (sistema de segurança) ----------
   Cada liga tem seu próprio banimento: este cálculo roda separado para cada liga (Presencial,
   Online, 2x2 Presencial e 2x2 Online), com o limite dela (cfg.ban), por temporada.

   Percorre os eventos da temporada em ordem de data somando os jogos de cada deck.
   - O deck é banido no evento em que atinge o limite e CONTINUA BANIDO até o fim da temporada.
   - Jogos com ele em eventos posteriores não deveriam ter acontecido: ficam marcados (afterBan),
     NÃO entram nas estatísticas do deck (então não conseguem "desbanir" o deck). Para o jogador,
     o resultado vale. A lista de quem jogou fica num relatório privado (scripts/build_netlify.py),
     fora do site.
   - Jogos listados em ban_exclusions.json (deckIgnored) também não contam para o deck. */
function banTimeline(cfg, matches, eventList) {
  const byEvent = new Map();
  for (const m of matches) {
    if (!m.deck) continue;
    if (!byEvent.has(m.tid)) byEvent.set(m.tid, []);
    byEvent.get(m.tid).push(m);
  }
  const state = new Map(); // "ano|deck" -> { games, wins, ban, ignored, after }
  for (const ev of eventList) {
    const touched = new Set();
    for (const m of byEvent.get(ev.tid) || []) {
      const key = `${ev.year}|${m.deck}`;
      const s = state.get(key) || { games: 0, wins: 0, ban: null, ignored: 0, after: 0 };
      state.set(key, s);
      if (s.ban) { m.afterBan = true; m.deckOff = true; m.banSince = s.ban; s.after += 1; continue; }
      if (m.deckIgnored) { m.deckOff = true; s.ignored += 1; continue; }
      s.games += 1;
      s.wins += m.win ? 1 : 0;
      touched.add(key);
    }
    for (const key of touched) {
      const s = state.get(key);
      if (!s.ban && s.games >= cfg.ban.games && s.wins / s.games >= cfg.ban.wr) {
        s.ban = { tid: ev.tid, name: ev.name, date: ev.date, games: s.games, wins: s.wins, wr: s.wins / s.games };
      }
    }
  }
  const bans = new Map(); // "ano|deck" -> { tid, name, date, games, wins, wr, ignored, after }
  for (const [key, s] of state) if (s.ban) bans.set(key, { ...s.ban, ignored: s.ignored, after: s.after });
  return bans;
}

/** Banimento de um deck na temporada (ou null). */
export const banOf = (ctx, deck, year) => ctx.bans.get(`${year}|${deck}`) || null;

/* ---------- Período (filtro) ---------- */
// Formato na URL: ?p=ano | t1..t4 | m:2026-01,2026-02   &ev=tid1,tid2   &ano=2026

export function readPeriod(ctx, defaultP = "ultimo") {
  const q = new URLSearchParams(location.search);
  const years = [...new Set(ctx.eventList.map((e) => e.year))].sort();
  const year = years.includes(Number(q.get("ano"))) ? Number(q.get("ano")) : years.at(-1);
  // Valores aceitos em ?p= (qualquer outra coisa volta para o padrão em vez de quebrar a página)
  const PERIOD = /^(ano|ultimo|t[1-4]|m:\d{4}-(0[1-9]|1[0-2])(,\d{4}-(0[1-9]|1[0-2]))*)$/;
  let p = PERIOD.test(q.get("p") || "") ? q.get("p") : defaultP;
  if (p === "ultimo") {
    const last = ctx.eventList.filter((e) => e.year === year).at(-1);
    p = last ? `t${last.quarter}` : "ano";
  }
  const ev = new Set((q.get("ev") || "").split(",").filter(Boolean));
  return { year, years, p, ev };
}

export function writePeriod(period) {
  const q = new URLSearchParams(location.search);
  q.set("p", period.p);
  if (period.years.length > 1) q.set("ano", period.year);
  if (period.ev.size) q.set("ev", [...period.ev].join(","));
  else q.delete("ev");
  history.replaceState(null, "", `${location.pathname}?${q}`);
}

/** Eventos do ano/trimestre/meses escolhidos (antes do filtro de eventos específicos). */
export function eventsInPeriod(ctx, period) {
  const months = period.p.startsWith("m:") ? new Set(period.p.slice(2).split(",")) : null;
  return ctx.eventList.filter((e) => {
    if (e.year !== period.year) return false;
    if (months) return months.has(e.month);
    if (/^t[1-4]$/.test(period.p)) return e.quarter === Number(period.p[1]);
    return true;
  });
}

/** Conjunto final de eventos (tid) usado em todos os cálculos da página. */
export function periodTids(ctx, period) {
  const list = eventsInPeriod(ctx, period).map((e) => e.tid);
  const picked = list.filter((tid) => period.ev.has(tid));
  return new Set(picked.length ? picked : list);
}

export function periodLabel(period) {
  if (period.p === "ano") return `Ano ${period.year}`;
  if (/^t[1-4]$/.test(period.p)) return `${period.p[1]}º trimestre de ${period.year}`;
  const n = period.p.slice(2).split(",").length;
  return n === 1 ? monthName(period.p.slice(2)) : `${n} meses de ${period.year}`;
}

const MONTHS = ["jan", "fev", "mar", "abr", "mai", "jun", "jul", "ago", "set", "out", "nov", "dez"];
export function monthName(month, long = false) {
  const i = Number(String(month).slice(5, 7)) - 1;
  const full = ["janeiro", "fevereiro", "março", "abril", "maio", "junho", "julho", "agosto", "setembro", "outubro", "novembro", "dezembro"];
  return long ? `${full[i]} de ${String(month).slice(0, 4)}` : MONTHS[i];
}

/* ---------- Pontos da liga (regra trimestral) ----------
   Por jogador e trimestre:
   - eventos em que ele faltou contam como 0 ponto;
   - com 4+ eventos no trimestre, descarta os N piores (presencial 3, online 2);
   - na liga Online o melhor resultado de cada mês é protegido do descarte.
   Mesma lógica de compute_quarterly_points() no Python. */

function compareResultAsc(a, b) {
  return a.ep - b.ep || a.pm - b.pm || a.wr - b.wr || a.ow - b.ow || a.date.localeCompare(b.date);
}

export function leaguePoints(ctx, rows, keyOf = (r) => r.player_name) {
  const eventsByQuarter = new Map();
  const groups = new Map();
  for (const r of rows) {
    const ev = ctx.events.get(r.tid);
    const who = keyOf(r);
    if (!ev || !who) continue;
    const q = `${ev.year}-${ev.quarter}`;
    if (!eventsByQuarter.has(q)) eventsByQuarter.set(q, new Set());
    eventsByQuarter.get(q).add(r.tid);
    const g = `${who}\u0001${q}`;
    if (!groups.has(g)) groups.set(g, { who, q, rows: [] });
    groups.get(g).rows.push(r);
  }

  const result = new Map();
  for (const { who, q, rows: own } of groups.values()) {
    // Uma linha por resultado (homônimos no mesmo evento somam, como no backend) + faltas como 0.
    const present = new Set(own.map((r) => r.tid));
    const absent = [...eventsByQuarter.get(q)].filter((tid) => !present.has(tid)).map((tid) => ({ tid }));
    const list = [...own, ...absent].map((r) => {
      const ev = ctx.events.get(r.tid);
      return {
        tid: r.tid, month: ev.month, date: ev.date, absent: !present.has(r.tid) || r.event_points === undefined,
        ep: num(r.event_points), pm: num(r.points_match), wr: num(r.win_rate), ow: num(r.opp_win_rate),
      };
    });

    const dropped = new Set();
    if (list.length >= 4) {
      const protectedRows = new Set();
      if (ctx.cfg.preserveBestMonth) {
        const bestByMonth = new Map();
        for (const row of list) {
          const best = bestByMonth.get(row.month);
          if (!best || compareResultAsc(row, best) > 0) bestByMonth.set(row.month, row);
        }
        bestByMonth.forEach((row) => protectedRows.add(row));
      }
      list.filter((row) => !protectedRows.has(row)).sort(compareResultAsc)
        .slice(0, ctx.cfg.discard).forEach((row) => dropped.add(row));
    }

    const entry = result.get(who) || { points: 0, dropped: new Set(), absent: new Set() };
    for (const row of list) {
      if (dropped.has(row)) entry.dropped.add(row.tid);
      else entry.points += row.ep;
      if (row.absent) entry.absent.add(row.tid);
    }
    result.set(who, entry);
  }
  return result;
}

/* ---------- Classificação de jogadores ---------- */

export function playerTable(ctx, tids) {
  const scores = ctx.scores.filter((r) => tids.has(r.tid));
  const points = leaguePoints(ctx, scores);
  const players = new Map();
  const get = (name) => {
    if (!players.has(name)) {
      players.set(name, { name, games: 0, wins: 0, draws: 0, events: new Set(), decks: new Map(), oppSum: 0, oppWeight: 0, results: [] });
    }
    return players.get(name);
  };

  const seen = new Set();
  for (const m of ctx.matches) {
    if (!tids.has(m.tid) || !m.player_name || seen.has(`${m.player_name}|${m.key}`)) continue;
    seen.add(`${m.player_name}|${m.key}`);
    const p = get(m.player_name);
    p.games += 1;
    p.wins += m.win;
    p.draws += m.draw;
    p.events.add(m.tid);
    if (m.deck) p.decks.set(m.deck, (p.decks.get(m.deck) || 0) + 1);
  }

  for (const r of scores) {
    if (!r.player_name) continue;
    const p = get(r.player_name);
    p.events.add(r.tid);
    const weight = num(r.matches) || 1;
    if (Number.isFinite(Number(r.opp_win_rate))) {
      p.oppSum += num(r.opp_win_rate) * weight;
      p.oppWeight += weight;
    }
    p.results.push({ tid: r.tid, date: r.start_date, ep: num(r.event_points), rank: num(r.event_rank), wr: num(r.win_rate) });
  }

  const list = [...players.values()].map((p) => {
    const pts = points.get(p.name);
    const mainDeck = [...p.decks].sort((a, b) => b[1] - a[1] || byText(a[0], b[0]))[0]?.[0] || null;
    p.results.sort((a, b) => a.date.localeCompare(b.date));
    return {
      name: p.name,
      points: pts ? pts.points : 0,
      games: p.games, wins: p.wins, draws: p.draws, losses: Math.max(0, p.games - p.wins - p.draws),
      wr: p.games ? p.wins / p.games : null,
      opp: p.oppWeight ? p.oppSum / p.oppWeight : null,
      events: p.events.size,
      titles: p.results.filter((r) => r.rank === 1).length,
      mainDeck,
      results: p.results,
    };
  });
  return rankList(list);
}

/** Ordena pelos critérios oficiais: pontos, win rate, opp win rate, participações. */
function rankList(list) {
  list.sort((a, b) =>
    b.points - a.points || (b.wr ?? -1) - (a.wr ?? -1) || (b.opp ?? -1) - (a.opp ?? -1) || b.events - a.events || byText(a.name, b.name));
  const top = list[0]?.points ?? 0;
  list.forEach((row, i) => { row.rank = i + 1; row.gap = top - row.points; });
  return list;
}

/** Quem chega mais forte: média de pontos nos últimos 4 eventos jogados (mínimo 3 eventos). */
export function inForm(table, size = 5) {
  return table
    .filter((p) => p.results.length >= 3)
    .map((p) => {
      const last = p.results.slice(-4);
      return { ...p, formAvg: last.reduce((s, r) => s + r.ep, 0) / last.length, formWr: last.reduce((s, r) => s + r.wr, 0) / last.length, formN: last.length };
    })
    .sort((a, b) => b.formAvg - a.formAvg || b.formWr - a.formWr || a.rank - b.rank)
    .slice(0, size);
}

/** Evolução dos pontos da liga evento a evento (para o gráfico da corrida). */
export function pointsRace(ctx, tids, names, rowsSource = ctx.scores, keyOf = (r) => r.player_name) {
  const evs = ctx.eventList.filter((e) => tids.has(e.tid));
  const series = names.map((name) => ({ name, values: [] }));
  const upTo = new Set();
  for (const ev of evs) {
    upTo.add(ev.tid);
    const pts = leaguePoints(ctx, rowsSource.filter((r) => upTo.has(r.tid)), keyOf);
    series.forEach((s) => s.values.push(pts.get(s.name)?.points ?? 0));
  }
  return { events: evs, series };
}

/* ---------- Detalhe do jogador ---------- */

/** Resolve o nome digitado/na URL para o nome usado nos dados (ignora maiúsculas e apelidos). */
export function resolvePlayer(ctx, raw) {
  const target = lookupKey(raw);
  if (!target) return null;
  const alias = Object.entries(ctx.aliases).find(([from]) => lookupKey(from) === target);
  const wanted = alias ? lookupKey(alias[1]) : target;
  const hit = ctx.matches.find((m) => lookupKey(m.player_name) === wanted) || ctx.scores.find((r) => lookupKey(r.player_name) === wanted);
  return hit ? hit.player_name : null;
}

/** Eventos do jogador no período, com pontos e se contaram ou foram descartados. */
export function playerEvents(ctx, name, tids) {
  const scores = ctx.scores.filter((r) => tids.has(r.tid));
  const pts = leaguePoints(ctx, scores).get(name);
  const deckByEvent = new Map();
  for (const m of ctx.matches) {
    if (m.player_name === name && tids.has(m.tid) && m.deck) deckByEvent.set(m.tid, m.deck);
  }
  const mine = new Map(scores.filter((r) => r.player_name === name).map((r) => [r.tid, r]));
  // Mostra todos os eventos dos trimestres em que ele jogou (faltas aparecem como 0).
  const quarters = new Set([...mine.keys()].map((tid) => { const e = ctx.events.get(tid); return `${e.year}-${e.quarter}`; }));
  return ctx.eventList
    .filter((e) => tids.has(e.tid) && quarters.has(`${e.year}-${e.quarter}`))
    .map((e) => {
      const r = mine.get(e.tid);
      return {
        ...e,
        absent: !r,
        ep: num(r?.event_points), rank: r ? num(r.event_rank) : null, players: r ? num(r.event_players) : null,
        wins: num(r?.wins), games: num(r?.matches), wr: r ? num(r.win_rate) : null,
        team: r?.team_name || null,
        deck: deckByEvent.get(e.tid) || null,
        kept: !(pts?.dropped.has(e.tid)),
      };
    });
}

/** Desempenho do jogador com cada deck. */
export function playerDecks(ctx, name, tids) {
  const decks = new Map();
  for (const m of ctx.matches) {
    if (m.player_name !== name || !tids.has(m.tid) || !m.deck) continue;
    const d = decks.get(m.deck) || { deck: m.deck, games: 0, wins: 0, draws: 0, exp: 0 };
    d.games += 1; d.wins += m.win; d.draws += m.draw; d.exp += 1 / m.tableSize;
    decks.set(m.deck, d);
  }
  return [...decks.values()].map((d) => ({ ...d, wr: d.wins / d.games, expected: d.exp / d.games, delta: d.wins / d.games - d.exp / d.games }))
    .sort((a, b) => b.games - a.games || b.wr - a.wr);
}

/** Confronto direto: em cada mesa que dividiu com alguém, quem venceu. */
export function headToHead(ctx, name, tids) {
  const tables = groupTables(ctx, tids);
  const opp = new Map();
  for (const rows of tables.values()) {
    const me = rows.find((r) => r.player_name === name);
    if (!me) continue;
    const others = new Map();
    for (const r of rows) {
      if (r.side === me.side) continue;
      if (!others.has(r.side)) others.set(r.side, { label: ctx.cfg.is2x2 ? r.team_name || r.player_name : r.player_name, rows: [] });
      others.get(r.side).rows.push(r);
    }
    for (const [side, o] of others) {
      const e = opp.get(side) || { name: o.label, tables: 0, won: 0, lost: 0, other: 0, last: "" };
      e.tables += 1;
      if (me.win) e.won += 1;
      else if (o.rows.some((r) => r.win)) e.lost += 1;
      else e.other += 1;
      if (me.start_date > e.last) e.last = me.start_date;
      opp.set(side, e);
    }
  }
  return [...opp.values()].map((e) => ({ ...e, wr: e.won / e.tables })).sort((a, b) => b.tables - a.tables || byText(a.name, b.name));
}

function groupTables(ctx, tids) {
  const tables = new Map();
  for (const m of ctx.matches) {
    if (!tids.has(m.tid)) continue;
    if (!tables.has(m.key)) tables.set(m.key, []);
    tables.get(m.key).push(m);
  }
  return tables;
}

/* ---------- Decks ---------- */

export function deckTable(ctx, tids) {
  const decks = new Map();
  for (const m of ctx.matches) {
    if (!tids.has(m.tid) || !m.deck || m.deckOff) continue;
    let d = decks.get(m.deck);
    if (!d) {
      const meta = ctx.decks.get(m.deck) || {};
      d = {
        deck: m.deck,
        en: meta.deck_name_en || m.deck_name_en || null,
        set: meta.colecao || m.colecao || null,
        url: meta.deck_url || m.deck_url || null,
        games: 0, wins: 0, draws: 0, exp: 0, players: new Set(), events: new Set(),
      };
      decks.set(m.deck, d);
    }
    d.games += 1; d.wins += m.win; d.draws += m.draw; d.exp += 1 / m.tableSize;
    d.players.add(m.player_name); d.events.add(m.tid);
  }
  return [...decks.values()].map((d) => ({
    ...d,
    losses: d.games - d.wins - d.draws,
    wr: d.wins / d.games,
    expected: d.exp / d.games,
    delta: d.wins / d.games - d.exp / d.games,
    pilots: d.players.size,
    eventCount: d.events.size,
  }));
}

/**
 * Situação do deck frente à regra de banimento na temporada.
 * deck: linha do deckTable da temporada inteira (para o "em risco").
 * Banido vem da linha do tempo (banTimeline): traz a data e o evento em que o deck foi banido.
 */
export function banStatus(deck, ctx, year) {
  const cfg = ctx.cfg;
  const ban = banOf(ctx, deck.deck, year);
  if (ban) return { type: "ban", text: "Banido", since: ban.date, ...ban };
  const { games, wr } = deck;
  if (wr >= cfg.ban.wr && games >= 4) {
    const left = cfg.ban.games - games;
    return { type: "risk", text: `Em risco: já vence acima do limite; banido se mantiver isso por mais ${left} jogo${left > 1 ? "s" : ""}` };
  }
  if (games >= cfg.ban.games / 2 && wr >= cfg.ban.wr - 0.05) {
    return { type: "risk", text: `Em risco: vence ${(wr * 100).toFixed(1).replace(".", ",")}%, o limite é ${cfg.ban.label}` };
  }
  return null;
}

/** Detalhe de um deck: pilotos, confrontos contra outros decks e uso por mês. */
export function deckDetail(ctx, deck, tids) {
  const tables = groupTables(ctx, tids);
  const pilots = new Map();
  const vs = new Map();
  const months = new Map();
  for (const rows of tables.values()) {
    const mine = rows.filter((r) => r.deck === deck && !r.deckOff);
    if (!mine.length) continue;
    const mySides = new Set(mine.map((r) => r.side));
    const iWon = mine.some((r) => r.win);
    const isDrawTable = rows.some((r) => r.draw);
    for (const r of mine) {
      const p = pilots.get(r.player_name) || { name: r.player_name, games: 0, wins: 0 };
      p.games += 1; p.wins += r.win;
      pilots.set(r.player_name, p);
      const ev = ctx.events.get(r.tid);
      const mo = months.get(ev.month) || { month: ev.month, games: 0, wins: 0 };
      mo.games += 1; mo.wins += r.win;
      months.set(ev.month, mo);
    }
    // Resultado deste deck em cada mesa, contado contra cada deck adversário presente nela.
    const opponents = new Set(rows.filter((r) => !mySides.has(r.side) && r.deck && r.deck !== deck && !r.deckOff).map((r) => r.deck));
    for (const other of opponents) {
      const e = vs.get(other) || { deck: other, tables: 0, wins: 0, draws: 0, losses: 0 };
      e.tables += 1;
      if (iWon) e.wins += 1;
      else if (isDrawTable) e.draws += 1;
      else e.losses += 1;
      vs.set(other, e);
    }
  }
  return {
    pilots: [...pilots.values()].map((p) => ({ ...p, wr: p.wins / p.games })).sort((a, b) => b.games - a.games || b.wr - a.wr),
    matchups: [...vs.values()].map((e) => ({ ...e, wr: e.wins / e.tables })).sort((a, b) => b.tables - a.tables || byText(a.deck, b.deck)),
    months: [...months.values()].sort((a, b) => a.month.localeCompare(b.month)),
  };
}

/* ---------- Duplas (2x2) ---------- */

export function teamKeyOf(ctx, row) {
  const known = ctx.teamKeyByName.get(`${row.tid}|${row.player_name}`);
  if (known) return known;
  const parts = String(row.player_name || "").split("&").map(lookupKey).filter(Boolean).sort();
  return parts.join(" & ") || null;
}

export function teamTable(ctx, tids) {
  const scores = ctx.teamScores.filter((r) => tids.has(r.tid));
  const keyOf = (r) => teamKeyOf(ctx, r);
  const points = leaguePoints(ctx, scores, keyOf);
  const names = new Map(ctx.teamLeagueTable.map((t) => [t.team_key, t.team_name]));
  const teams = new Map();
  const get = (key) => {
    if (!teams.has(key)) {
      teams.set(key, { key, name: names.get(key) || key, games: 0, wins: 0, draws: 0, events: new Set(), players: new Set(), decks: new Map(), titles: 0, oppSum: 0, oppWeight: 0, results: [] });
    }
    return teams.get(key);
  };

  const seen = new Set();
  for (const m of ctx.matches) {
    if (!tids.has(m.tid) || !m.team_key) continue;
    const t = get(m.team_key);
    if (m.team_name && !names.has(m.team_key)) t.name = m.team_name;
    t.players.add(m.player_name);
    if (m.deck) t.decks.set(m.deck, (t.decks.get(m.deck) || 0) + 1);
    if (seen.has(`${m.team_key}|${m.key}`)) continue;
    seen.add(`${m.team_key}|${m.key}`);
    t.games += 1; t.wins += m.win; t.draws += m.draw; t.events.add(m.tid);
  }
  for (const r of scores) {
    const key = keyOf(r);
    if (!key) continue;
    const t = get(key);
    t.events.add(r.tid);
    if (num(r.event_rank) === 1) t.titles += 1;
    const w = num(r.matches) || 1;
    t.oppSum += num(r.opp_win_rate) * w; t.oppWeight += w;
    t.results.push({ tid: r.tid, date: r.start_date, ep: num(r.event_points), rank: num(r.event_rank), wr: num(r.win_rate) });
  }

  const list = [...teams.values()].map((t) => {
    t.results.sort((a, b) => a.date.localeCompare(b.date));
    return {
      key: t.key, name: t.name, players: [...t.players].sort(byText),
      points: points.get(t.key)?.points ?? 0,
      games: t.games, wins: t.wins, draws: t.draws, losses: Math.max(0, t.games - t.wins - t.draws),
      wr: t.games ? t.wins / t.games : null,
      opp: t.oppWeight ? t.oppSum / t.oppWeight : null,
      events: t.events.size, titles: t.titles,
      decks: [...t.decks].sort((a, b) => b[1] - a[1] || byText(a[0], b[0])).map(([deck]) => deck),
      results: t.results,
    };
  });
  return rankList(list);
}

/* ---------- Comunidade (todas as ligas juntas) ---------- */

/** Totais de todas as ligas no mesmo período (ano/trimestre/meses), para dar contexto aos números. */
export function communityStats(ctxs, period) {
  const tables = new Set(), players = new Set(), decks = new Set();
  let events = 0;
  for (const ctx of ctxs) {
    const tids = new Set(eventsInPeriod(ctx, period).map((e) => e.tid));
    events += tids.size;
    for (const m of ctx.matches) {
      if (!tids.has(m.tid)) continue;
      tables.add(`${ctx.id}|${m.key}`);
      if (m.player_name) players.add(lookupKey(m.player_name));
      if (m.deck && !/^https?:/i.test(m.deck)) decks.add(lookupKey(m.deck));
    }
  }
  return { events, tables: tables.size, players: players.size, decks: decks.size };
}

/* ---------- Final da temporada ---------- */

/** A organização encerrou a temporada (finais.json)? */
export const seasonClosed = (ctx, year) => ctx.seasons[year]?.closed === true;

/**
 * Resultado da final (ou null se ainda não foi lançado). A final não vale pontos nem conta
 * para win rate ou banimento: por isso vem separada dos jogos da liga.
 * sides: campeão primeiro; games[i].won é null quando o jogo não aconteceu.
 */
export function seasonFinal(ctx, year) {
  const final = ctx.seasons[year]?.final;
  if (!final) return null;
  const { champion, winners } = final;
  const sides = Object.entries(final.decks).map(([name, decks]) => ({
    name,
    wins: winners.filter((w) => w === name).length,
    games: decks.map((list, i) => ({ decks: list, won: winners[i] ? winners[i] === name : null })),
  })).sort((a, b) => (b.name === champion) - (a.name === champion) || b.wins - a.wins);
  return { champion, sides, total: winners.length, played: winners.filter(Boolean).length };
}

/**
 * Campeão de cada trimestre (vaga na final). Se alguém já classificado vencer outro trimestre,
 * a vaga passa para o próximo colocado daquele trimestre.
 * status: "done" (trimestre encerrado), "live" (em andamento: líder atual), "pending" (sem eventos).
 */
export function quarterFinalists(ctx, year, tableOf) {
  const today = ctx.updated || new Date().toISOString().slice(0, 10);
  const closed = seasonClosed(ctx, year);
  const taken = new Set();
  const idOf = (r) => r.key || r.name;
  return [1, 2, 3, 4].map((q) => {
    const evs = ctx.eventList.filter((e) => e.year === year && e.quarter === q);
    const end = `${year}-${String(q * 3).padStart(2, "0")}-31`;
    if (!evs.length) return { q, status: closed || today > end ? "done" : "pending", entry: null, events: 0 };
    const table = tableOf(ctx, new Set(evs.map((e) => e.tid)));
    const entry = table.find((r) => r.points > 0 && !taken.has(idOf(r))) || null;
    if (entry) taken.add(idOf(entry));
    const champion = table[0];
    return {
      q, events: evs.length, entry,
      status: closed || today > end ? "done" : "live",
      replaces: entry && champion && idOf(champion) !== idOf(entry) ? champion : null,
    };
  });
}

/** Mesas em que dois lados (jogadores no Mesão, duplas no 2x2) se enfrentaram. */
export function pairRecord(ctx, tids, sideA, sideB) {
  const rec = { tables: 0, a: 0, b: 0, other: 0 };
  for (const rows of groupTables(ctx, tids).values()) {
    const a = rows.filter((r) => r.side === sideA), b = rows.filter((r) => r.side === sideB);
    if (!a.length || !b.length) continue;
    rec.tables += 1;
    if (a.some((r) => r.win)) rec.a += 1;
    else if (b.some((r) => r.win)) rec.b += 1;
    else rec.other += 1;
  }
  return rec;
}

/** Decks usados por um lado (jogador ou dupla) com o desempenho de cada um. */
export function sideDecks(ctx, tids, side) {
  const decks = new Map();
  for (const m of ctx.matches) {
    if (m.side !== side || !tids.has(m.tid) || !m.deck) continue;
    const d = decks.get(m.deck) || { deck: m.deck, games: 0, wins: 0, exp: 0 };
    d.games += 1; d.wins += m.win; d.exp += 1 / m.tableSize;
    decks.set(m.deck, d);
  }
  return [...decks.values()].map((d) => ({ ...d, wr: d.wins / d.games, expected: d.exp / d.games }))
    .sort((a, b) => b.games - a.games || b.wr - a.wr);
}

/**
 * Força para estimar chances: win rate da temporada "puxado" para o normal quando há poucos jogos
 * (soma 8 jogos imaginários com o win rate esperado). Assim, 2 vitórias em 2 jogos não viram 100%.
 */
export function strength(wins, games, expected, prior = 8) {
  return (wins + prior * expected) / (games + prior);
}
