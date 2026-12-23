// Detalhe do deck: win rate contra cada deck adversário, quem pilota melhor e uso por mês.
import { LEAGUES, currentLeague, loadLeague, readPeriod, periodTids, periodLabel, deckTable, deckDetail, banStatus, pageUrl, monthName } from "../core.js?v=13";
import { renderShell, renderFilters, sortableTable, wrCell, strengthCell, statusBadge, esc, pct, plural, dateBr, showError, notice, deckLabel, isUrl, safeUrl, artUrl, icon, tip, TIPS } from "../ui.js?v=13";

const league = currentLeague();
const cfg = LEAGUES[league];
renderShell("deck", league);
const app = document.getElementById("app");
const deck = new URLSearchParams(location.search).get("deck") || "";
const MIN_TABLES = 3;

try {
  const ctx = await loadLeague(league);
  const period = readPeriod(ctx, "ano");
  document.title = `${deckLabel(deck)} — Liga Preconauta`;
  app.innerHTML = `<a class="back" href="${pageUrl("decks.html", league, { p: period.p })}">${icon.back}Todos os decks</a><div id="perfil"></div><div id="filtros"></div><div id="conteudo"></div>`;
  const content = document.getElementById("conteudo");
  const playerLink = (name) => pageUrl("player.html", league, { name, p: period.p });
  const deckLink = (d) => pageUrl("deck.html", league, { deck: d, p: period.p });

  const seasonTids = new Set(ctx.eventList.filter((e) => e.year === period.year).map((e) => e.tid));
  const season = deckTable(ctx, seasonTids).find((d) => d.deck === deck);
  if (!season) throw notice(`O deck “${deck}” não aparece nesta liga.`);
  const meta = ctx.decks.get(deck) || {};
  const commander = ctx.commanders[deck];
  const url = safeUrl(season.url || (isUrl(deck) ? deck : null));
  const status = banStatus(season, ctx, period.year);

  document.getElementById("perfil").innerHTML = `
    <section class="profile">
      ${commander ? `<div class="art"><img src="${artUrl(commander)}" alt="Arte de ${esc(commander)}" loading="lazy"></div>` : ""}
      <div>
        <h1>${esc(deckLabel(deck))}</h1>
        <p class="sub">${[commander, meta.deck_name_en && meta.deck_name_en !== deck ? meta.deck_name_en : null, season.set].filter(Boolean).map(esc).join(" — ")}</p>
        <div class="tags">${statusBadge(status, { long: true })}${url ? `<a class="chip" href="${esc(url)}" target="_blank" rel="noopener noreferrer">Ver lista no Moxfield</a>` : ""}</div>
        ${status?.type === "ban" ? `<p class="note">Banido em ${dateBr(status.since, true)} (${esc(status.name)}), ao chegar a ${status.games} jogos com ${pct(status.wr)} de vitórias. Continua banido até o fim da temporada.</p>` : ""}
      </div>
    </section>`;

  // Sem arte disponível no Scryfall: some com o quadro em vez de mostrar imagem quebrada.
  document.querySelector("#perfil .art img")?.addEventListener("error", (e) => e.target.parentElement.remove());

  // Lista curta (top 5) de confrontos
  const matchupList = (list, empty) => (list.length ? `<ul class="mini-list">${list.map((m) => `
    <li><a href="${deckLink(m.deck)}">${esc(deckLabel(m.deck))}</a>
    <small>${plural(m.tables, "mesa", "mesas")}: ${plural(m.wins, "vitória", "vitórias")}, ${plural(m.draws, "empate", "empates")}, ${plural(m.losses, "derrota", "derrotas")}</small>
    <span class="v">${pct(m.wr, 0)}<small>win rate</small></span></li>`).join("")}</ul>` : `<p class="empty">${empty}</p>`);

  const draw = (opts = {}) => {
    const filters = renderFilters(document.getElementById("filtros"), ctx, period, draw);
    if (opts.keepOpen) filters.reopen();
    const tids = periodTids(ctx, period);
    const d = deckTable(ctx, tids).find((x) => x.deck === deck);
    if (!d) {
      content.innerHTML = `<p class="empty">Este deck não foi jogado em ${esc(periodLabel(period).toLowerCase())}.</p>`;
      return;
    }
    const detail = deckDetail(ctx, deck, tids);
    const solid = detail.matchups.filter((m) => m.tables >= MIN_TABLES);
    const best = [...solid].sort((a, b) => b.wr - a.wr || b.tables - a.tables).slice(0, 5);
    const worst = [...solid].sort((a, b) => a.wr - b.wr || b.tables - a.tables).slice(0, 5);
    const bestMonth = Math.max(...detail.months.map((m) => m.games));

    content.innerHTML = `
      <div class="stat-row">
        <div class="kpi"><b>${d.games}</b><span>jogos</span></div>
        <div class="kpi"><b>${pct(d.wr)}</b><span>win rate (${d.wins}V ${d.draws}E ${d.losses}D)</span></div>
        <div class="kpi"><b>${strengthCell(d.wr, d.expected)}</b><span>força${tip(TIPS.strength)}</span>
          <div class="kpi-ctx"><small>Vence ${pct(d.wr, 0)} das mesas; o normal seria ${pct(d.expected, 0)}.</small></div></div>
        <div class="kpi"><b>${d.pilots}</b><span>${d.pilots === 1 ? "piloto" : "pilotos"}</span></div>
        <div class="kpi"><b>${d.eventCount}</b><span>eventos</span></div>
      </div>

      <section class="panel" style="margin-bottom:24px">
        <div class="panel-head">
          <h2>Confrontos${tip(`Para cada deck adversário: em quantas mesas os dois se encontraram e como ${deckLabel(deck)} terminou essas mesas (vitória, empate ou derrota). Win rate contra = vitórias ÷ mesas. Compare com o win rate geral do deck (${pct(d.wr, 0)}).`)}</h2>
          <span class="hint">Win rate geral: ${pct(d.wr, 0)}. Rankings com no mínimo ${MIN_TABLES} mesas.</span>
        </div>
        <div class="two-col">
          <div><h3 class="section-title" style="font-size:1.05rem">Mais facilidade contra</h3>${matchupList(best, "Ainda não há confrontos com mesas suficientes.")}</div>
          <div><h3 class="section-title" style="font-size:1.05rem">Mais dificuldade contra</h3>${matchupList(worst, "Ainda não há confrontos com mesas suficientes.")}</div>
        </div>
        <details style="margin-top:16px"><summary class="link-btn">Ver todos os ${detail.matchups.length} decks enfrentados</summary><div id="tab-confrontos" style="margin-top:10px"></div></details>
      </section>

      <div class="two-col">
        <section class="panel">
          <div class="panel-head"><h2>Pilotos</h2><span class="hint">Quem mais joga e quem vence mais</span></div>
          <div id="tab-pilotos"></div>
        </section>
        <section class="panel">
          <div class="panel-head"><h2>Uso por mês</h2><span class="hint">Jogos e win rate</span></div>
          <table class="data"><tbody>${detail.months.map((m) => `
            <tr><td>${monthName(m.month)}</td>
            <td style="width:50%"><div class="wr" style="grid-template-columns:1fr"><span class="track"><span class="fill" style="width:${(m.games / bestMonth) * 100}%"></span></span></div></td>
            <td class="num">${m.games} jogos</td><td class="num">${pct(m.wins / m.games, 0)}</td></tr>`).join("")}</tbody></table>
        </section>
      </div>`;

    sortableTable(document.getElementById("tab-confrontos"), {
      rows: detail.matchups,
      pageSize: 20,
      sort: { key: "tables", dir: "desc" },
      columns: [
        { key: "deck", label: "Deck adversário", value: (m) => m.deck, desc: false, cls: "name", html: (m) => `<a href="${deckLink(m.deck)}">${esc(deckLabel(m.deck))}</a>` },
        { key: "tables", label: "Mesas", value: (m) => m.tables, cls: "num", html: (m) => m.tables },
        { key: "wins", label: "V", value: (m) => m.wins, cls: "num", html: (m) => m.wins },
        { key: "draws", label: "E", value: (m) => m.draws, cls: "num", html: (m) => m.draws },
        { key: "losses", label: "D", value: (m) => m.losses, cls: "num", html: (m) => m.losses },
        { key: "wr", label: "Win rate contra", value: (m) => m.wr, cls: "r", html: (m) => wrCell(m.wr, d.wr, "o win rate geral do deck") },
      ],
    });

    sortableTable(document.getElementById("tab-pilotos"), {
      rows: detail.pilots,
      pageSize: 10,
      sort: { key: "games", dir: "desc" },
      columns: [
        { key: "name", label: "Jogador", value: (p) => p.name, desc: false, cls: "name", html: (p) => `<a href="${playerLink(p.name)}">${esc(p.name)}</a>` },
        { key: "games", label: "Jogos", value: (p) => p.games, cls: "num", html: (p) => p.games },
        { key: "wr", label: "Win rate", tip: TIPS.wr, value: (p) => p.wr, cls: "r", html: (p) => wrCell(p.wr, d.expected) },
      ],
    });
  };

  draw();
} catch (err) {
  showError(app, err);
}
