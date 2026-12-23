// Decks: metagame do período, banidos, decks em risco e tabela completa.
import { LEAGUES, currentLeague, loadLeague, readPeriod, periodTids, periodLabel, deckTable, banStatus, pageUrl } from "../core.js?v=14";
import { renderShell, pageHead, renderFilters, sortableTable, wrCell, strengthCell, statusBadge, esc, pct, plural, dateBr, showError, deckLabel, isUrl, kpi, tip, TIPS } from "../ui.js?v=14";

const league = currentLeague();
const cfg = LEAGUES[league];
renderShell("decks", league);
const app = document.getElementById("app");

try {
  const ctx = await loadLeague(league);
  const period = readPeriod(ctx, "ano");
  let search = "";
  let rows = [];

  app.innerHTML = `${pageHead(league, "Decks", ctx.updated)}<div id="filtros"></div><div id="conteudo"></div>`;
  const content = document.getElementById("conteudo");
  const deckLink = (deck) => pageUrl("deck.html", league, { deck, p: period.p });

  const drawTable = () => {
    const term = search.trim().toLowerCase();
    const list = term ? rows.filter((d) => `${d.deck} ${d.en} ${d.set}`.toLowerCase().includes(term)) : rows;
    sortableTable(document.getElementById("tabela-decks"), {
      rows: list,
      pageSize: 30,
      sort: { key: "games", dir: "desc" },
      empty: "Nenhum deck encontrado.",
      columns: [
        { key: "deck", label: "Deck", value: (d) => d.deck, desc: false, cls: "name",
          html: (d) => `<a href="${deckLink(d.deck)}">${esc(deckLabel(d.deck))}</a><small>${esc(d.set || (d.en !== d.deck ? d.en : "") || "")}</small>` },
        { key: "games", label: "Jogos", value: (d) => d.games, cls: "num", html: (d) => d.games },
        { key: "share", label: "% do meta", tip: TIPS.share, value: (d) => d.share, cls: "num hide-sm", html: (d) => pct(d.share) },
        { key: "record", label: "V-E-D", value: (d) => d.wins, cls: "num hide-sm", html: (d) => `${d.wins}-${d.draws}-${d.losses}` },
        { key: "wr", label: "Win rate", tip: "Em quantas mesas o deck venceu. O traço na barra marca o normal por sorteio.", value: (d) => d.wr, cls: "r", html: (d) => wrCell(d.wr, d.expected) },
        { key: "force", label: "Força", tip: TIPS.strength, value: (d) => d.wr / d.expected, cls: "num hide-xs", html: (d) => strengthCell(d.wr, d.expected) },
        { key: "pilots", label: "Pilotos", value: (d) => d.pilots, cls: "num hide-sm", html: (d) => d.pilots },
        { key: "status", label: "Situação", tip: TIPS.status, value: (d) => (d.status ? (d.status.type === "ban" ? 2 : 1) : 0), cls: "hide-xs", html: (d) => statusBadge(d.status, { long: true }) },
      ],
    });
  };

  const draw = (opts = {}) => {
    const filters = renderFilters(document.getElementById("filtros"), ctx, period, draw, {
      search: { label: "Buscar deck ou coleção", value: search, onInput: (v) => { search = v; drawTable(); } },
    });
    if (opts.keepOpen) filters.reopen();

    // Banimento sempre olha a temporada inteira, independente do filtro.
    const seasonTids = new Set(ctx.eventList.filter((e) => e.year === period.year).map((e) => e.tid));
    const season = new Map(deckTable(ctx, seasonTids).map((d) => [d.deck, { ...d, status: banStatus(d, ctx, period.year) }]));
    // Banidos mais recentes primeiro.
    const banned = [...season.values()].filter((d) => d.status?.type === "ban").sort((a, b) => b.status.since.localeCompare(a.status.since) || b.wr - a.wr);
    const risk = [...season.values()].filter((d) => d.status?.type === "risk").sort((a, b) => b.wr - a.wr);

    const tids = periodTids(ctx, period);
    rows = deckTable(ctx, tids);
    const totalGames = rows.reduce((s, d) => s + d.games, 0);
    rows.forEach((d) => { d.share = d.games / totalGames; d.status = season.get(d.deck)?.status || null; });
    const namedDecks = rows.filter((d) => !isUrl(d.deck)).length;
    const seasonCount = season.size;

    // "Liga Mesão Presencial S4 - E5" -> "S4 - E5"
    const shortEvent = (name) => String(name).match(/S\d+\s*-\s*E\d+/i)?.[0] || name;
    const banItem = (d) => d.status.type === "ban" ? `
      <li><a href="${deckLink(d.deck)}">${esc(deckLabel(d.deck))}</a>
      <small><b class="ban-since">Banido desde ${dateBr(d.status.since)}</b> (${esc(shortEvent(d.status.name))}), ao chegar a ${d.status.games} jogos com ${pct(d.status.wr)} de vitórias</small>
      <span class="v">${pct(d.wr)}<small>win rate</small></span></li>` : `
      <li><a href="${deckLink(d.deck)}">${esc(deckLabel(d.deck))}</a><small>${d.games} jogos na temporada. ${esc(d.status.text.replace("Em risco: ", ""))}</small>
      <span class="v">${pct(d.wr)}<small>win rate</small></span></li>`;

    content.innerHTML = `
      <div class="kpis">
        ${kpi(namedDecks, "decks jogados", namedDecks, ctx.deckCatalog, `dos ${ctx.deckCatalog} precons cadastrados — ${esc(periodLabel(period).toLowerCase())}`)}
        <div class="kpi"><b>${totalGames}</b><span>jogos com deck registrado</span></div>
        ${kpi(banned.length, banned.length === 1 ? "deck banido" : "decks banidos", banned.length, seasonCount, `de ${seasonCount} decks jogados na temporada`)}
        ${kpi(risk.length, "em risco de banimento", risk.length, seasonCount, `de ${seasonCount} decks jogados na temporada`)}
      </div>

      <div class="two-col" style="margin-bottom:24px">
        <section class="panel">
          <div class="panel-head"><h2>Banidos</h2><span class="hint">${cfg.ban.games}+ jogos e win rate de ${cfg.ban.label} ou mais. Banido continua banido.</span></div>
          ${banned.length ? `<ul class="mini-list">${banned.map(banItem).join("")}</ul>` : '<p class="empty">Nenhum deck banido nesta temporada.</p>'}
        </section>
        <section class="panel">
          <div class="panel-head"><h2>Em risco de banimento${tip("Decks que já vencem acima do limite mas ainda não têm jogos suficientes, ou que estão a até 5% do limite de win rate. Se continuarem vencendo assim, serão banidos.")}</h2><span class="hint">Perto do limite</span></div>
          ${risk.length ? `<ul class="mini-list">${risk.map(banItem).join("")}</ul>` : '<p class="empty">Nenhum deck perto do limite.</p>'}
        </section>
      </div>

      <section class="panel">
        <div class="panel-head">
          <h2>Todos os decks</h2>
          <span class="hint">Clique no deck para ver pilotos e confrontos</span>
        </div>
        <div id="tabela-decks"></div>
        <p class="note">Win rate esperado (traço na barra) = chance de vencer por sorteio: ${cfg.is2x2 ? "50% contra outra dupla" : "25% numa mesa de 4, 33% numa mesa de 3"}. “Força” compara o win rate com esse normal: 1,0× = normal, 1,5× = 50% a mais. Situação considera a temporada ${period.year} inteira.</p>
      </section>`;

    drawTable();

  };

  draw();
} catch (err) {
  showError(app, err);
}
