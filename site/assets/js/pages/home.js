// Home: escolha da liga, com uma prévia dos finalistas de cada uma.
import { LEAGUES, LEAGUE_IDS, loadLeague, playerTable, teamTable, quarterFinalists, deckTable, pageUrl, seasonClosed, seasonFinal } from "../core.js?v=14";
import { renderShell, esc, dateBr, deckArt, artImg, deckLabel, isUrl, icon } from "../ui.js?v=14";

renderShell("index", null);
const app = document.getElementById("app");
app.classList.remove("wrap");

app.innerHTML = `
  <section class="home-hero">
    <div>
      <h1 class="visually-hidden">Liga Preconauta</h1>
      <img src="assets/img/logo.png" alt="Preconauta — Infinity Geek Hub" width="560" height="340">
      <p id="chamada">Classificação, decks e estatísticas das quatro ligas de Commander precon. Escolha a sua para ver quem lidera e o que está ganhando.</p>
    </div>
  </section>
  <div class="wrap"><div class="league-cards">${LEAGUE_IDS.map((id) => `
    <article class="league-card" data-l="${id}" id="card-${id}">
      <figure class="card-art"></figure>
      <div><h2><a href="${pageUrl("liga.html", id)}">${esc(LEAGUES[id].name)}</a></h2><p class="desc">${esc(LEAGUES[id].blurb)}</p></div>
      <dl><div><dt>Eventos</dt><dd>–</dd></div><div><dt>Jogadores</dt><dd>–</dd></div><div><dt>Último evento</dt><dd>–</dd></div></dl>
      <div class="finals"><small class="faint">Carregando…</small></div>
      <div class="go-row">
        <a class="go" href="${pageUrl("liga.html", id)}">Ver classificação</a>
        <a class="go go-final" href="${pageUrl("final.html", id)}">Ver ${LEAGUES[id].is2x2 ? "semifinais" : "final"}</a>
      </div>
    </article>`).join("")}</div></div>`;

/** Uma linha por trimestre: quem tem a vaga, ou "Em breve" se o trimestre ainda não teve jogos. */
function finalistRow(slot, is2x2, champion) {
  const label = `<span class="qt">${slot.q}º tri</span>`;
  if (!slot.entry) {
    const text = slot.events || slot.status === "done" ? "Sem classificado" : "Em breve";
    return `<li class="soon">${label}<span class="who">${text}</span><span></span></li>`;
  }
  const name = is2x2 ? slot.entry.players.join(" & ") : slot.entry.name;
  const live = slot.status === "live" ? ' <span class="live">Líder parcial</span>' : "";
  const crown = slot.entry.name === champion ? ` ${icon.trophy}` : "";
  return `<li>${label}<span class="who">${esc(name)}${crown}${live}</span><span class="p">${slot.entry.points} pts</span></li>`;
}

for (const id of LEAGUE_IDS) {
  const is2x2 = LEAGUES[id].is2x2;
  loadLeague(id).then((ctx) => {
    const year = ctx.eventList.at(-1)?.year ?? new Date().getFullYear();
    const tids = new Set(ctx.eventList.filter((e) => e.year === year).map((e) => e.tid));
    const card = document.getElementById(`card-${id}`);
    const dd = card.querySelectorAll("dd");
    dd[0].textContent = tids.size;
    dd[1].textContent = playerTable(ctx, tids).length;
    dd[2].textContent = dateBr(ctx.eventList.at(-1)?.date);

    // Arte do deck mais jogado da liga no ano: a "cara" do metagame atual.
    const top = deckTable(ctx, tids).filter((d) => !isUrl(d.deck) && ctx.commanders[d.deck]).sort((a, b) => b.games - a.games)[0];
    if (top) {
      card.querySelector(".card-art").innerHTML = `${artImg(deckArt(ctx, top.deck))}<figcaption>Deck mais jogado: ${esc(deckLabel(top.deck))}</figcaption>`;
    }

    const slots = quarterFinalists(ctx, year, is2x2 ? teamTable : playerTable);
    const closed = seasonClosed(ctx, year);
    const final = seasonFinal(ctx, year);
    if (closed) document.getElementById("chamada").textContent = `Temporada ${year} encerrada. Veja as finais, os campeões de cada trimestre e as estatísticas das quatro ligas de Commander precon.`;
    if (final) card.querySelector(".go-final").textContent = "Ver final";
    const champion = final
      ? `<p class="champion">${icon.trophy}<span><small>${is2x2 ? "Dupla campeã" : "Campeão"} ${year}</small><b>${esc(final.champion)}</b></span></p>`
      : closed ? `<p class="champion pending">${icon.trophy}<span><small>Final ${year}</small>Resultado ainda não publicado</span></p>` : "";
    card.querySelector(".finals").innerHTML = `
      ${champion}
      <p class="finals-title">${is2x2 ? `Semifinalistas ${year}` : `Finalistas ${year}`}${is2x2 ? '<small class="faint">1º x 2º tri e 3º x 4º tri</small>' : '<small class="faint">campeão de cada trimestre</small>'}</p>
      <ul>${slots.map((s) => finalistRow(s, is2x2, final?.champion)).join("")}</ul>`;
  }).catch(() => {
    document.querySelector(`#card-${id} .finals`).innerHTML = '<small class="faint">Dados indisponíveis no momento.</small>';
  });
}
