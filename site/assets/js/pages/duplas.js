// Duplas (só ligas 2x2): ranking das duplas com os decks que cada uma usou.
import { LEAGUES, currentLeague, loadLeague, readPeriod, periodTids, periodLabel, teamTable, pointsRace, teamKeyOf, pageUrl, seasonClosed } from "../core.js?v=14";
import { renderShell, pageHead, renderFilters, sortableTable, lineChart, formCell, esc, pct, dateBr, plural, icon, showError, notice, deckLabel, TIPS, deckArt, artImg, foil, seasonStrip } from "../ui.js?v=14";

const league = currentLeague();
const cfg = LEAGUES[league];
renderShell("duplas", league);
const app = document.getElementById("app");
const COLORS = ["var(--s1)", "var(--s2)", "var(--s3)", "var(--s4)", "var(--s5)"];

try {
  if (!cfg.is2x2) throw notice("O ranking de duplas existe só nas ligas 2x2. Escolha 2x2 Presencial ou 2x2 Online no topo.");
  const ctx = await loadLeague(league);
  const period = readPeriod(ctx, "ultimo");
  let search = "";
  let table = [];

  app.innerHTML = `${pageHead(league, "Duplas", ctx.updated)}<div id="filtros"></div><div id="conteudo"></div>`;
  const content = document.getElementById("conteudo");
  const playerLink = (name) => pageUrl("player.html", league, { name, p: period.p });
  const deckLink = (deck) => pageUrl("deck.html", league, { deck, p: period.p });

  const drawTable = () => {
    const term = search.trim().toLowerCase();
    const rows = term ? table.filter((t) => `${t.name} ${t.decks.join(" ")}`.toLowerCase().includes(term)) : table;
    sortableTable(document.getElementById("ranking"), {
      rows,
      pageSize: 25,
      sort: { key: "rank", dir: "asc" },
      rowClass: (t) => (t.rank <= 3 ? `top-${t.rank}` : ""),
      columns: [
        { key: "rank", label: "#", value: (t) => t.rank, desc: false, cls: "rank", html: (t) => `<span class="rk">${t.rank}</span>` },
        { key: "name", label: "Dupla", value: (t) => t.name, desc: false, cls: "name",
          html: (t) => `${t.players.map((p) => `<a href="${playerLink(p)}">${esc(p)}</a>`).join(" &amp; ")}<small>${t.decks.slice(0, 3).map((d) => esc(deckLabel(d))).join(", ")}${t.decks.length > 3 ? ` e mais ${t.decks.length - 3}` : ""}</small>` },
        { key: "points", label: "Pontos", tip: TIPS.points, value: (t) => t.points, cls: "num",
          html: (t) => `<span class="pts">${t.points}</span>${t.gap > 0 ? `<br><span class="gap">−${t.gap}</span>` : ""}` },
        { key: "wr", label: "Win rate", tip: TIPS.wr, value: (t) => t.wr, cls: "num", html: (t) => pct(t.wr) },
        { key: "events", label: "Etapas", value: (t) => t.events, cls: "num hide-xs", html: (t) => t.events },
        { key: "titles", label: "Títulos", value: (t) => t.titles, cls: "num hide-sm", html: (t) => t.titles || "–" },
        { key: "record", label: "V-E-D", value: (t) => t.wins, cls: "num hide-sm", html: (t) => `${t.wins}-${t.draws}-${t.losses}` },
        { key: "form", label: "Forma", tip: TIPS.form, cls: "hide-xs", html: (t) => formCell(t.results) },
      ],
    });
  };

  const draw = (opts = {}) => {
    const filters = renderFilters(document.getElementById("filtros"), ctx, period, draw, {
      search: { label: "Buscar dupla, jogador ou deck", value: search, onInput: (v) => { search = v; drawTable(); } },
    });
    if (opts.keepOpen) filters.reopen();
    const tids = periodTids(ctx, period);
    table = teamTable(ctx, tids);
    const leader = table[0];
    const second = table[1];
    const champions = table.filter((t) => t.titles > 0).sort((a, b) => b.titles - a.titles || a.rank - b.rank).slice(0, 5);

    content.innerHTML = `
      ${seasonStrip(ctx, period.year)}
      ${leader && leader.points > 0 ? `
        <section class="leader on-dark" aria-label="Dupla líder">
          ${leader.decks.length && deckArt(ctx, leader.decks[0]) ? `<div class="art" aria-hidden="true">${artImg(deckArt(ctx, leader.decks[0]))}</div>` : ""}
          <div class="crown">${icon.crown}</div>
          <div class="who">
            <small>${seasonClosed(ctx, period.year) ? "1º lugar" : "Dupla líder"} — ${esc(periodLabel(period))}</small>
            <h2>${esc(leader.players.join(" & "))}</h2>
            <p class="muted">${pct(leader.wr)} de vitórias em ${plural(leader.events, "etapa", "etapas")}${leader.decks.length ? `, com ${leader.decks.slice(0, 2).map((d) => `<a href="${deckLink(d)}">${esc(deckLabel(d))}</a>`).join(" e ")}` : ""}.</p>
          </div>
          <div class="score"><b>${leader.points}</b><span>${!second ? "pontos" : second.points === leader.points ? "pontos, empatada no topo e à frente no desempate" : `pontos, ${plural(leader.points - second.points, "ponto", "pontos")} à frente`}</span></div>
        </section>` : ""}

      <div class="layout">
        <section class="panel">
          <div class="panel-head"><h2>Ranking de duplas</h2><span class="hint">Mesmas regras de descarte da liga (${cfg.discard} piores por trimestre)</span></div>
          <div id="ranking"></div>
        </section>
        <aside class="stack">
          <section class="panel">
            <div class="panel-head"><h2>Mais títulos</h2><span class="hint">Etapas vencidas</span></div>
            ${champions.length ? `<ul class="mini-list">${champions.map((t) => `<li><span>${esc(t.players.join(" & "))}</span><small>${t.rank}º no ranking</small><span class="v">${t.titles}<small>${t.titles === 1 ? "título" : "títulos"}</small></span></li>`).join("")}</ul>` : '<p class="empty">Nenhuma etapa concluída no período.</p>'}
          </section>
          <section class="panel">
            <h2>Ranking individual</h2>
            <p class="muted" style="margin-top:8px">Os pontos de cada jogador, somando as duplas em que jogou, ficam na <a href="${pageUrl("liga.html", league, { p: period.p })}">Classificação</a>.</p>
          </section>
        </aside>
      </div>

      <section class="panel" style="margin-top:24px">
        <div class="panel-head"><h2>Corrida pelos pontos</h2><span class="hint">5 primeiras duplas, etapa a etapa</span></div>
        <div id="corrida"></div>
      </section>`;

    foil(content.querySelector(".leader"));
    drawTable();

    const top = table.slice(0, 5);
    const race = pointsRace(ctx, tids, top.map((t) => t.key), ctx.teamScores, (r) => teamKeyOf(ctx, r));
    const el = document.getElementById("corrida");
    if (race.events.length < 2 || !top.length) {
      el.innerHTML = '<p class="empty">Escolha um período com pelo menos 2 etapas para ver a evolução.</p>';
    } else {
      lineChart(el, {
        labels: race.events.map((e) => dateBr(e.date)),
        series: race.series.map((s, i) => ({ ...s, name: top[i].players.join(" & "), color: COLORS[i] })),
        yLabel: "Pontos acumulados das duplas",
      });
    }
  };

  draw();
} catch (err) {
  showError(app, err);
}
