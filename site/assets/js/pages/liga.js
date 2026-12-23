// Classificação: líder, ranking, quem está em forma e a corrida pelos pontos.
import { LEAGUES, LEAGUE_IDS, currentLeague, loadLeague, readPeriod, periodTids, periodLabel, playerTable, inForm, pointsRace, deckTable, communityStats, pageUrl, seasonClosed } from "../core.js?v=14";
import { renderShell, pageHead, renderFilters, sortableTable, lineChart, formCell, esc, pct, dec, dateBr, plural, icon, showError, deckLabel, isUrl, kpi, tip, TIPS, strengthCell, deckArt, artImg, foil, seasonStrip } from "../ui.js?v=14";

const league = currentLeague();
const cfg = LEAGUES[league];
renderShell("liga", league);
const app = document.getElementById("app");
const COLORS = ["var(--s1)", "var(--s2)", "var(--s3)", "var(--s4)", "var(--s5)"];

try {
  const ctx = await loadLeague(league);
  // As outras ligas só servem para comparar com a comunidade: a página aparece antes e o contexto chega depois.
  let allLeagues = null;
  let drawKpis = () => {};
  Promise.all(LEAGUE_IDS.map(loadLeague)).then((all) => { allLeagues = all; drawKpis(); }).catch(() => {});
  const period = readPeriod(ctx, "ultimo");
  let search = "";
  let table = [];

  app.innerHTML = `${pageHead(league, "Classificação", ctx.updated)}<div id="filtros"></div><div id="conteudo"></div>`;
  const content = document.getElementById("conteudo");
  const playerLink = (name) => pageUrl("player.html", league, { name, p: period.p });
  const deckLink = (deck) => pageUrl("deck.html", league, { deck });

  const drawRanking = () => {
    const term = search.trim().toLowerCase();
    const rows = term ? table.filter((p) => p.name.toLowerCase().includes(term) || String(p.mainDeck).toLowerCase().includes(term)) : table;
    sortableTable(document.getElementById("ranking"), {
      rows,
      pageSize: 25,
      sort: { key: "rank", dir: "asc" },
      empty: term ? "Nenhum jogador ou deck com esse nome." : "Nenhum resultado neste período.",
      rowClass: (p) => (p.rank <= 3 ? `top-${p.rank}` : ""),
      columns: [
        { key: "rank", label: "#", value: (p) => p.rank, desc: false, cls: "rank", html: (p) => `<span class="rk">${p.rank}</span>` },
        { key: "name", label: "Jogador", value: (p) => p.name, desc: false, cls: "name",
          html: (p) => `<a href="${playerLink(p.name)}">${esc(p.name)}</a>${p.mainDeck ? `<small>${esc(deckLabel(p.mainDeck))}</small>` : ""}` },
        { key: "points", label: "Pontos", tip: TIPS.points, value: (p) => p.points, cls: "num",
          html: (p) => `<span class="pts">${p.points}</span>${p.gap > 0 ? `<br><span class="gap">−${p.gap}</span>` : ""}` },
        { key: "wr", label: "Win rate", tip: TIPS.wr, value: (p) => p.wr, cls: "num", html: (p) => pct(p.wr) },
        { key: "opp", label: "Opp WR", tip: TIPS.opp, value: (p) => p.opp, cls: "num hide-sm", html: (p) => pct(p.opp) },
        { key: "events", label: "Eventos", value: (p) => p.events, cls: "num hide-xs", html: (p) => p.events },
        { key: "record", label: "V-E-D", value: (p) => p.wins, cls: "num hide-sm", html: (p) => `${p.wins}-${p.draws}-${p.losses}` },
        { key: "form", label: "Forma", tip: TIPS.form, cls: "hide-xs", html: (p) => formCell(p.results) },
      ],
    });
  };

  const draw = (opts = {}) => {
    const filters = renderFilters(document.getElementById("filtros"), ctx, period, draw, {
      search: { label: "Buscar jogador ou deck", value: search, onInput: (v) => { search = v; drawRanking(); } },
    });
    if (opts.keepOpen) filters.reopen();

    const tids = periodTids(ctx, period);
    table = playerTable(ctx, tids);
    const leader = table[0];
    const second = table[1];
    const tables = new Set(ctx.matches.filter((m) => tids.has(m.tid)).map((m) => m.key)).size;
    const decks = deckTable(ctx, tids);
    const minGames = Math.max(6, Math.round(tables / 40));
    const strongDecks = decks.filter((d) => d.games >= minGames).sort((a, b) => b.wr / b.expected - a.wr / a.expected).slice(0, 5);
    const form = inForm(table);
    const namedDecks = decks.filter((d) => !isUrl(d.deck)).length;
    const leaderArt = leader ? deckArt(ctx, leader.mainDeck) : null;

    content.innerHTML = `
      ${seasonStrip(ctx, period.year)}
      ${leader && leader.points > 0 ? `
        <section class="leader on-dark" aria-label="Líder">
          ${leaderArt ? `<div class="art" aria-hidden="true">${artImg(leaderArt)}</div>` : ""}
          <div class="crown">${icon.crown}</div>
          <div class="who">
            <small>${seasonClosed(ctx, period.year) ? "1º lugar" : "Líder"} — ${esc(periodLabel(period))}</small>
            <h2><a href="${playerLink(leader.name)}">${esc(leader.name)}</a></h2>
            <p class="muted">${pct(leader.wr)} de vitórias em ${plural(leader.events, "evento", "eventos")}${leader.mainDeck ? `, jogando principalmente <a href="${deckLink(leader.mainDeck)}">${esc(deckLabel(leader.mainDeck))}</a>` : ""}.</p>
          </div>
          <div class="score"><b>${leader.points}</b><span>${!second ? "pontos" : second.points === leader.points ? `pontos, empatado com ${esc(second.name)} e à frente no desempate` : `pontos, ${plural(leader.points - second.points, "ponto", "pontos")} à frente de ${esc(second.name)}`}</span></div>
        </section>` : ""}

      <div id="kpis"></div>

      <div class="layout">
        <section class="panel">
          <div class="panel-head">
            <h2>Ranking ${cfg.is2x2 ? "individual" : ""}</h2>
            <span class="hint">${cfg.is2x2 ? `Pontos de cada jogador pelas etapas com sua dupla. <a href="${pageUrl("duplas.html", league, { p: period.p })}">Ver ranking de duplas</a>` : "Clique no nome para ver o histórico completo."}</span>
          </div>
          <div id="ranking"></div>
          <p class="note">Desempate: pontos, win rate, win rate dos oponentes (Opp WR) e número de eventos. Forma = pontos nos últimos 5 eventos (barra dourada = vitória no evento).</p>
        </section>

        <aside class="stack">
          <section class="panel">
            <div class="panel-head"><h2>Em forma${tip("Quem chega mais forte: média de pontos de liga nos últimos 4 eventos jogados (mínimo de 3 eventos no período). Máximo possível: 3,00.")}</h2><span class="hint">Média nos últimos 4 eventos</span></div>
            ${form.length ? `<ul class="mini-list">${form.map((p) => `
              <li><a href="${playerLink(p.name)}">${esc(p.name)}</a><small>${p.rank}º no ranking, ${pct(p.formWr, 0)} de vitórias recentes</small>
              <span class="v">${dec(p.formAvg, 2)}<small>pts/evento</small></span></li>`).join("")}</ul>`
              : '<p class="empty">Precisa de pelo menos 3 eventos por jogador no período.</p>'}
          </section>

          <section class="panel">
            <div class="panel-head"><h2>Decks mais fortes${tip(TIPS.strength)}</h2><span class="hint">Mín. ${minGames} jogos</span></div>
            ${strongDecks.length ? `<ul class="mini-list">${strongDecks.map((d) => `
              <li><a href="${deckLink(d.deck)}">${esc(deckLabel(d.deck))}</a><small>vence ${pct(d.wr, 0)} das mesas (normal: ${pct(d.expected, 0)}) em ${d.games} jogos</small>
              <span class="v">${strengthCell(d.wr, d.expected)}<small>força</small></span></li>`).join("")}</ul>
              <p class="note">Força 1,0× = vence o normal; 1,5× = vence 50% a mais que o normal.</p>`
              : '<p class="empty">Ainda há poucos jogos neste período.</p>'}
          </section>

          <section class="panel">
            <h2>Como os pontos contam</h2>
            <p class="muted" style="margin-top:8px">Cada evento vale 3 pontos para o campeão, 2 para o top e 1 para os demais. No trimestre, faltas contam 0 e, a partir de 4 eventos, os ${cfg.discard} piores resultados são descartados${cfg.preserveBestMonth ? " (o melhor resultado de cada mês nunca é descartado)" : ""}.</p>
            <p style="margin-top:8px"><a href="${pageUrl("regras.html", league)}">Regras completas</a></p>
          </section>
        </aside>
      </div>

      <section class="panel" style="margin-top:24px">
        <div class="panel-head"><h2>Corrida pelos pontos</h2><span class="hint">Pontos acumulados dos 5 primeiros, evento a evento</span></div>
        <div id="corrida"></div>
      </section>`;

    drawKpis = () => {
      const el = document.getElementById("kpis");
      if (!el) return;
      const comm = allLeagues ? communityStats(allLeagues, period) : null;
      el.innerHTML = `
        <div class="kpis">
          ${comm ? kpi(tids.size, tids.size === 1 ? "evento" : "eventos", tids.size, comm.events, `de ${comm.events} eventos somando as 4 ligas`) : kpi(tids.size, tids.size === 1 ? "evento" : "eventos")}
          ${comm ? kpi(tables, "mesas jogadas", tables, comm.tables, `de ${comm.tables} mesas em toda a comunidade`) : kpi(tables, "mesas jogadas")}
          ${comm ? kpi(table.length, "jogadores", table.length, comm.players, `de ${comm.players} jogadores diferentes na comunidade`) : kpi(table.length, "jogadores")}
          ${kpi(namedDecks, "decks diferentes", namedDecks, ctx.deckCatalog, `dos ${ctx.deckCatalog} precons cadastrados${comm ? `; a comunidade toda usou ${comm.decks}` : ""}`)}
        </div>
        ${comm ? `<p class="note kpis-note">Comparação com todas as ligas da Preconauta no mesmo período (${esc(periodLabel(period).toLowerCase())}).</p>` : ""}`;
    };
    drawKpis();
    foil(content.querySelector(".leader"));
    drawRanking();

    const race = pointsRace(ctx, tids, table.slice(0, 5).map((p) => p.name));
    const raceEl = document.getElementById("corrida");
    if (race.events.length < 2 || !table.length) {
      raceEl.innerHTML = '<p class="empty">Escolha um período com pelo menos 2 eventos para ver a evolução.</p>';
    } else {
      lineChart(raceEl, {
        labels: race.events.map((e) => dateBr(e.date)),
        series: race.series.map((s, i) => ({ ...s, color: COLORS[i] })),
        yLabel: "Pontos acumulados na liga",
      });
    }
  };

  draw();
} catch (err) {
  showError(app, err);
}
