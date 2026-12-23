// Jogador: pontos evento a evento (o que contou e o que foi descartado), decks e confrontos diretos.
import { LEAGUES, currentLeague, loadLeague, readPeriod, periodTids, periodLabel, playerTable, playerEvents, playerDecks, headToHead, resolvePlayer, pageUrl } from "../core.js?v=14";
import { renderShell, renderFilters, sortableTable, wrCell, strengthCell, tip, TIPS, esc, pct, dateBr, plural, initials, showError, notice, deckLabel, icon, deckArt, artImg } from "../ui.js?v=14";

const league = currentLeague();
const cfg = LEAGUES[league];
renderShell("player", league);
const app = document.getElementById("app");
const raw = new URLSearchParams(location.search).get("name") || "";

try {
  const ctx = await loadLeague(league);
  const period = readPeriod(ctx, "ano");
  const name = resolvePlayer(ctx, raw);
  if (!name) throw notice(raw ? `Não encontramos “${raw}” nesta liga. Confira o nome ou escolha outra liga no topo.` : "Nenhum jogador escolhido.");
  document.title = `${name} — Liga Preconauta`;

  app.innerHTML = `<a class="back" href="${pageUrl("liga.html", league, { p: period.p })}">${icon.back}Classificação</a><div id="perfil"></div><div id="filtros"></div><div id="conteudo"></div>`;
  const content = document.getElementById("conteudo");
  const deckLink = (deck) => pageUrl("deck.html", league, { deck, p: period.p });

  const draw = (opts = {}) => {
    const filters = renderFilters(document.getElementById("filtros"), ctx, period, draw);
    if (opts.keepOpen) filters.reopen();
    const tids = periodTids(ctx, period);
    const me = playerTable(ctx, tids).find((p) => p.name === name);

    document.getElementById("perfil").innerHTML = `
      <section class="profile">
        <div class="avatar" aria-hidden="true"><span>${esc(initials(name))}</span>${artImg(deckArt(ctx, me?.mainDeck))}</div>
        <div>
          <h1>${esc(name)}</h1>
          <p class="sub">${me ? `${me.rank}º lugar — ${esc(periodLabel(period))}` : `Sem jogos em ${esc(periodLabel(period).toLowerCase())}`}</p>
          <div class="tags">
            ${me?.titles ? `<span class="badge title">${icon.trophy}${plural(me.titles, "evento vencido", "eventos vencidos")}</span>` : ""}
            ${me?.mainDeck ? `<a class="chip" href="${deckLink(me.mainDeck)}">Deck principal: ${esc(deckLabel(me.mainDeck))}</a>` : ""}
          </div>
        </div>
      </section>`;

    if (!me) {
      content.innerHTML = '<p class="empty">Escolha outro período para ver os resultados.</p>';
      return;
    }

    const events = playerEvents(ctx, name, tids);
    const decks = playerDecks(ctx, name, tids);
    const h2h = headToHead(ctx, name, tids);
    const solid = h2h.filter((o) => o.tables >= 2);
    const prey = [...solid].sort((a, b) => b.won - a.won || a.lost - b.lost)[0];
    const nemesis = [...solid].sort((a, b) => b.lost - a.lost || a.won - b.won)[0];
    const dropped = events.filter((e) => !e.kept);
    const total = me.games || 1;
    const vs = cfg.is2x2 ? "Dupla adversária" : "Adversário";

    content.innerHTML = `
      <div class="stat-row">
        <div class="kpi gold"><b>${me.points}</b><span>pontos na liga${tip(TIPS.points)}</span></div>
        <div class="kpi"><b>${me.rank}º</b><span>${me.gap ? `${plural(me.gap, "ponto", "pontos")} atrás do líder` : "líder"}</span></div>
        <div class="kpi"><b>${pct(me.wr)}</b><span>win rate${tip(TIPS.wr)}</span></div>
        <div class="kpi"><b>${pct(me.opp)}</b><span>win rate dos oponentes${tip(TIPS.opp)}</span></div>
        <div class="kpi"><b>${me.events}</b><span>eventos</span></div>
      </div>

      <section class="panel" style="margin-bottom:24px">
        <div class="panel-head"><h2>Pontos por evento${tip("Cada barra é um evento do período, na ordem das datas. O número em cima é quantos pontos de liga ele valeu (3 = venceu o evento, 2 = top, 1 = participou). Barras listradas foram descartadas pela regra do trimestre; traço baixo = não jogou (conta 0).")}</h2><span class="hint">${dropped.length ? `${plural(dropped.length, "resultado descartado", "resultados descartados")} pela regra do trimestre` : "Nenhum resultado descartado"}</span></div>
        <div class="event-bars" role="img" aria-label="Pontos em cada evento">
          ${events.map((e) => `<button type="button" data-kept="${e.kept}" data-absent="${e.absent}" style="height:${(e.ep / 3) * 100}%" title="${esc(e.name)} (${dateBr(e.date)}): ${e.absent ? "não jogou" : `${e.ep} pts, ${e.rank}º lugar`}${e.kept ? "" : " — descartado"}">${e.absent ? "" : `<span>${e.ep}</span>`}</button>`).join("")}
        </div>
        <div class="bar-axis"><span>${dateBr(events[0]?.date)}</span><span>${dateBr(events.at(-1)?.date)}</span></div>
        <div class="legend"><span><i class="box" style="background:var(--league)"></i>Contou</span><span><i class="box" style="background:repeating-linear-gradient(45deg,var(--faint) 0 2px,transparent 2px 5px);box-shadow:inset 0 0 0 1px var(--faint)"></i>Descartado</span><span><i class="box" style="background:var(--line)"></i>Falta (0 ponto)</span></div>
        <div class="wdl" aria-hidden="true"><span class="w" style="flex:${me.wins}"></span><span class="d" style="flex:${me.draws}"></span><span class="l" style="flex:${me.losses}"></span></div>
        <div class="wdl-legend"><span><b>${me.wins}</b> vitórias (${pct(me.wins / total, 0)})</span><span><b>${me.draws}</b> empates</span><span><b>${me.losses}</b> derrotas</span></div>
        <details style="margin-top:14px"><summary class="link-btn">Ver evento por evento</summary><div id="tab-eventos" style="margin-top:10px"></div></details>
      </section>

      <div class="two-col">
        <section class="panel">
          <div class="panel-head"><h2>Confrontos diretos${tip("Mesas que você dividiu com cada adversário. Venceu = você ganhou a mesa; Perdeu = o adversário ganhou. O resto foi empate ou vitória de outro jogador.")}</h2><span class="hint">Mesas divididas com cada ${cfg.is2x2 ? "dupla" : "jogador"}</span></div>
          ${prey && nemesis && prey !== nemesis ? `
            <div class="callouts">
              <div class="callout"><small>Mais venceu</small><b>${esc(prey.name)}</b><span>${prey.won} vitórias em ${prey.tables} mesas</span></div>
              <div class="callout bad"><small>Mais perdeu para</small><b>${esc(nemesis.name)}</b><span>${nemesis.lost} derrotas em ${nemesis.tables} mesas</span></div>
            </div>` : ""}
          <div id="tab-h2h"></div>
        </section>
        <section class="panel">
          <div class="panel-head"><h2>Decks</h2><span class="hint">Desempenho com cada deck</span></div>
          <div id="tab-decks"></div>
          <p class="note">Traço na barra = win rate normal por sorteio. Força 1,0× = normal.</p>
        </section>
      </div>`;

    sortableTable(document.getElementById("tab-eventos"), {
      rows: events,
      sort: { key: "date", dir: "desc" },
      columns: [
        { key: "date", label: "Data", value: (e) => e.date, cls: "num", html: (e) => dateBr(e.date) },
        { key: "name", label: "Evento", value: (e) => e.name, desc: false, cls: "name", html: (e) => `${esc(e.name)}${e.team ? `<small>${esc(e.team)}</small>` : ""}` },
        { key: "deck", label: "Deck", value: (e) => e.deck || "", cls: "hide-sm", html: (e) => (e.deck ? `<a href="${deckLink(e.deck)}">${esc(deckLabel(e.deck))}</a>` : "–") },
        { key: "rank", label: "Colocação", value: (e) => e.rank ?? 999, desc: false, cls: "num", html: (e) => (e.absent ? "–" : `${e.rank}º<span class="faint"> de ${e.players}</span>`) },
        { key: "ep", label: "Pts", value: (e) => e.ep, cls: "num", html: (e) => `<span class="strong">${e.ep}</span>` },
        { key: "kept", label: "Situação", value: (e) => (e.absent ? 0 : e.kept ? 2 : 1), html: (e) => (e.absent ? '<span class="faint">Falta</span>' : e.kept ? "Contou" : '<span class="faint">Descartado</span>') },
      ],
    });

    sortableTable(document.getElementById("tab-h2h"), {
      rows: h2h,
      pageSize: 12,
      sort: { key: "tables", dir: "desc" },
      columns: [
        { key: "name", label: vs, value: (o) => o.name, desc: false, cls: "name", html: (o) => (cfg.is2x2 ? esc(o.name) : `<a href="${pageUrl("player.html", league, { name: o.name, p: period.p })}">${esc(o.name)}</a>`) },
        { key: "tables", label: "Mesas", value: (o) => o.tables, cls: "num", html: (o) => o.tables },
        { key: "won", label: "Venceu", value: (o) => o.won, cls: "num", html: (o) => o.won },
        { key: "lost", label: "Perdeu", value: (o) => o.lost, cls: "num", html: (o) => o.lost },
        { key: "last", label: "Última", value: (o) => o.last, cls: "num hide-xs", html: (o) => dateBr(o.last) },
      ],
    });

    sortableTable(document.getElementById("tab-decks"), {
      rows: decks,
      sort: { key: "games", dir: "desc" },
      columns: [
        { key: "deck", label: "Deck", value: (d) => d.deck, desc: false, cls: "name", html: (d) => `<a href="${deckLink(d.deck)}">${esc(deckLabel(d.deck))}</a>` },
        { key: "games", label: "Jogos", value: (d) => d.games, cls: "num", html: (d) => d.games },
        { key: "wr", label: "Win rate", value: (d) => d.wr, cls: "r", html: (d) => wrCell(d.wr, d.expected) },
        { key: "force", label: "Força", tip: TIPS.strength, value: (d) => d.wr / d.expected, cls: "num hide-xs", html: (d) => strengthCell(d.wr, d.expected) },
      ],
    });
  };

  draw();
} catch (err) {
  showError(app, err);
}
