// Final da temporada.
// Mesão: mesa final com o campeão de cada trimestre (4 jogadores).
// 2x2: semifinais — campeã do 1º tri x campeã do 2º tri e campeã do 3º tri x campeã do 4º tri.
// Com o resultado lançado em finais.json, a página abre com o campeão e o placar jogo a jogo.
import { LEAGUES, currentLeague, loadLeague, readPeriod, playerTable, teamTable, quarterFinalists, pairRecord, sideDecks, deckTable, deckDetail, banStatus, strength, pageUrl, seasonClosed, seasonFinal } from "../core.js?v=14";
import { renderShell, pageHead, esc, pct, plural, showError, deckLabel, statusBadge, tip, TIPS, strengthCell, deckArt, artImg, initials, foil, icon } from "../ui.js?v=14";

const league = currentLeague();
const cfg = LEAGUES[league];
renderShell("final", league);
const app = document.getElementById("app");
const COLORS = ["var(--s1)", "var(--s2)", "var(--s3)", "var(--s4)"];

const CHANCE_TIP = "Estimativa simples, não é previsão: usa o win rate de cada um na temporada, puxado para o normal quando há poucos jogos (como se cada um tivesse 8 jogos extras com resultado médio). Depois divide as chances proporcionalmente. Não considera os decks escolhidos para a final.";

try {
  const ctx = await loadLeague(league);
  const { year } = readPeriod(ctx); // ?ano=AAAA abre a final de outra temporada; o padrão é a mais recente
  const seasonTids = new Set(ctx.eventList.filter((e) => e.year === year).map((e) => e.tid));
  const bans = new Map(deckTable(ctx, seasonTids).map((d) => [d.deck, banStatus(d, ctx, year)]));
  const deckLink = (deck) => pageUrl("deck.html", league, { deck, p: "ano", ano: year });
  const playerLink = (name) => pageUrl("player.html", league, { name, p: "ano", ano: year });

  const closed = seasonClosed(ctx, year);
  const final = seasonFinal(ctx, year);

  /** Deck da final: só vira link se o deck tem página (foi jogado nas etapas desta liga). */
  const finalDeck = (deck) => (bans.has(deck) ? `<a href="${deckLink(deck)}">${esc(deckLabel(deck))}</a>` : esc(deckLabel(deck)));

  /** Campeão da temporada e o placar da final, jogo a jogo. */
  const finalResult = () => {
    if (!final) return "";
    const [champ, ...others] = final.sides;
    const winningDecks = champ.games.filter((g) => g.won).flatMap((g) => g.decks);
    const art = winningDecks.map((d) => deckArt(ctx, d)).filter(Boolean).at(-1);
    const score = cfg.is2x2 ? `${champ.wins} × ${others[0].wins}` : champ.wins;
    const games = [...Array(final.total).keys()];
    const verdict = { true: "Venceu", false: "Perdeu", null: "Não teve" };
    return `
      <section class="leader on-dark" aria-label="${cfg.is2x2 ? "Dupla campeã" : "Campeão"}">
        ${art ? `<div class="art" aria-hidden="true">${artImg(art)}</div>` : ""}
        <div class="crown">${icon.trophy}</div>
        <div class="who">
          <small>${cfg.is2x2 ? "Dupla campeã" : "Campeão"} ${year} — ${esc(cfg.name)}</small>
          <h2>${esc(champ.name)}</h2>
          <p class="muted">Venceu a final com ${winningDecks.map(finalDeck).join(", ").replace(/, ([^,]*)$/, " e $1")}.</p>
        </div>
        <div class="score"><b>${score}</b><span>${cfg.is2x2 ? `contra ${esc(others[0].name)}` : `vitórias em ${final.played} jogos`}</span></div>
      </section>
      <section class="panel" style="margin-bottom:24px">
        <div class="panel-head"><h2>Resultado da final</h2><span class="hint">Deck de cada ${cfg.is2x2 ? "dupla" : "jogador"}, jogo a jogo</span></div>
        <div class="table-wrap"><table class="data matrix result">
          <thead><tr><th>${cfg.is2x2 ? "Dupla" : "Jogador"}</th>${games.map((i) => `<th class="c">Jogo ${i + 1}</th>`).join("")}<th class="c">Vitórias</th></tr></thead>
          <tbody>${final.sides.map((s) => `<tr class="${s === champ ? "top-1" : ""}"><td class="name">${esc(s.name)}</td>${s.games.map((g) => `<td class="cell ${g.won ? "won" : ""} ${g.won === null ? "off" : ""}">${g.decks.map(finalDeck).join("<br>")}<small>${verdict[g.won]}</small></td>`).join("")}<td class="cell"><span class="pts">${s.wins}</span></td></tr>`).join("")}</tbody>
        </table></div>
        <p class="note">Os jogos da final não valem pontos e não entram no win rate nem no banimento de decks.</p>
      </section>`;
  };

  const slotLabel = (s) => `${s.q}º trimestre`;
  const finalStatus = (s) => {
    if (s.entry?.name === final.champion) return `<b class="won">${cfg.is2x2 ? "Campeã" : "Campeão"} ${year}</b>`;
    return !cfg.is2x2 ? "Finalista" : final.sides.some((x) => x.name === s.entry?.name) ? "Vice-campeã" : "Semifinalista";
  };
  const slotStatus = (s) => (final ? finalStatus(s) : s.status === "done" ? (cfg.is2x2 ? "Classificada" : "Classificado") : s.status === "live" ? '<span class="live">Líder parcial</span>' : "Aguardando");

  /** Lista de decks de um lado (jogador/dupla) com win rate, força e aviso de banido. */
  const deckLines = (side, limit = 3) => {
    const list = sideDecks(ctx, seasonTids, side).slice(0, limit);
    if (!list.length) return '<p class="faint">Sem decks registrados.</p>';
    return `<ul class="mini-list">${list.map((d) => `
      <li><a href="${deckLink(d.deck)}">${esc(deckLabel(d.deck))}</a>
      <small>${d.games} jogos, ${pct(d.wr, 0)} de vitórias ${bans.get(d.deck)?.type === "ban" ? statusBadge(bans.get(d.deck)) : ""}</small>
      <span class="v">${strengthCell(d.wr, d.expected)}<small>força</small></span></li>`).join("")}</ul>`;
  };

  const chanceBar = (items) => {
    const total = items.reduce((s, i) => s + i.s, 0);
    return `<div class="chance-bar">${items.map((i) => `<span style="flex:${i.s};background:${i.color}" data-tip="${esc(i.name)}: ${pct(i.s / total, 0)}">${pct(i.s / total, 0)}</span>`).join("")}</div>
      <div class="legend">${items.map((i) => `<span><i class="box" style="background:${i.color}"></i>${esc(i.name)} — ${pct(i.s / total, 0)}</span>`).join("")}</div>`;
  };

  /** Vaga ainda aberta: o verso da carta. */
  const pending = (s) => `<div class="finalist card-back">
    <img src="assets/img/icon.png" alt="" width="104" height="64">
    <p class="cb-title">A definir</p>
    <p class="cb-sub">${slotLabel(s)} — ${s.events ? "sem pontuação ainda" : "os eventos ainda não começaram"}</p>
  </div>`;

  /**
   * Finalista como carta de Magic: nome e custo (o trimestre vira mana genérica), arte do comandante,
   * linha de tipo com a vaga, caixa de texto com os números e caixa de P/T com os pontos do trimestre.
   */
  const mtgCard = ({ s, color, title, label, deck, body }) => {
    const art = deckArt(ctx, deck);
    return `<article class="finalist mtg on-dark" style="--c:${color}">
      <div class="mtg-frame">
        <div class="mtg-name"><h3>${title}</h3><span class="pip" title="${slotLabel(s)}">${s.q}</span></div>
        <div class="mtg-art"><span class="mtg-initials">${esc(initials(label))}</span>${artImg(art, deck ? `Arte do comandante de ${deckLabel(deck)}` : "")}</div>
        <div class="mtg-type"><span>${cfg.is2x2 ? "Campeã" : "Campeão"} — ${slotLabel(s)}</span><span>${slotStatus(s)}</span></div>
        <div class="mtg-text">${body}</div>
        <div class="mtg-pt" data-tip="Pontos de liga no ${slotLabel(s)}">${s.entry.points}<small>pts</small></div>
      </div>
    </article>`;
  };

  if (!cfg.is2x2) {
    /* ---------- Mesão: mesa final de 4 ---------- */
    const slots = quarterFinalists(ctx, year, playerTable);
    const season = new Map(playerTable(ctx, seasonTids).map((p) => [p.name, p]));
    const finalists = slots.filter((s) => s.entry).map((s, i) => {
      const p = season.get(s.entry.name);
      const decks = sideDecks(ctx, seasonTids, p.name);
      const exp = decks.reduce((sum, d) => sum + d.expected * d.games, 0) / (decks.reduce((sum, d) => sum + d.games, 0) || 1) || 0.25;
      return { slot: s, p, name: p.name, color: COLORS[s.q - 1], s: strength(p.wins, p.games, exp), mainDeck: decks[0]?.deck || null, finalDeck: decks.find((d) => bans.get(d.deck)?.type !== "ban")?.deck || null, i };
    });

    const h2h = finalists.length > 1 ? `
      <div class="table-wrap"><table class="data matrix">
        <thead><tr><th></th>${finalists.map((f) => `<th class="c">${esc(f.name)}</th>`).join("")}</tr></thead>
        <tbody>${finalists.map((a) => `<tr><td class="name">${esc(a.name)}</td>${finalists.map((b) => {
          if (a === b) return '<td class="cell faint">—</td>';
          const r = pairRecord(ctx, seasonTids, a.name, b.name);
          return r.tables ? `<td class="cell" data-tip="${esc(a.name)} e ${esc(b.name)} dividiram ${r.tables} mesas: ${esc(a.name)} venceu ${r.a}, ${esc(b.name)} venceu ${r.b}, nas outras ${r.other} ninguém dos dois venceu.">${r.a} × ${r.b}<small>${plural(r.tables, "mesa", "mesas")}</small></td>` : '<td class="cell faint">nunca<small>se enfrentaram</small></td>';
        }).join("")}</tr>`).join("")}</tbody>
      </table></div>` : '<p class="empty">Precisa de pelo menos 2 finalistas definidos.</p>';

    const withDeck = finalists.filter((f) => f.finalDeck);
    const deckMatrix = withDeck.length > 1 ? `
      <div class="table-wrap"><table class="data matrix">
        <thead><tr><th>Deck de</th>${withDeck.map((f) => `<th class="c">${esc(deckLabel(f.finalDeck))}</th>`).join("")}</tr></thead>
        <tbody>${withDeck.map((a) => {
          const matchups = new Map(deckDetail(ctx, a.finalDeck, seasonTids).matchups.map((m) => [m.deck, m]));
          return `<tr><td class="name"><a href="${deckLink(a.finalDeck)}">${esc(deckLabel(a.finalDeck))}</a><small>${esc(a.name)}</small></td>${withDeck.map((b) => {
            if (a === b) return '<td class="cell faint">—</td>';
            const m = matchups.get(b.finalDeck);
            return m ? `<td class="cell" data-tip="Em ${m.tables} mesas com ${esc(deckLabel(b.finalDeck))}, ${esc(deckLabel(a.finalDeck))} venceu ${m.wins}, empatou ${m.draws} e perdeu ${m.losses}.">${pct(m.wr, 0)}<small>${plural(m.tables, "mesa", "mesas")}</small></td>` : '<td class="cell faint">sem<small>dados</small></td>';
          }).join("")}</tr>`;
        }).join("")}</tbody>
      </table></div>` : '<p class="empty">Ainda não há decks suficientes para comparar.</p>';

    app.innerHTML = `
      ${pageHead(league, `Final ${year}`, ctx.updated)}
      <p class="muted" style="max-width:70ch;margin:-4px 0 22px">${final
        ? `Os classificados de cada trimestre disputaram o título na mesma mesa, em melhor de ${final.total}: quem vencesse ${final.sides[0].wins} jogos primeiro era campeão.`
        : closed
          ? "Temporada encerrada: os quatro finalistas estão definidos. O resultado da final ainda não foi publicado."
          : "Os campeões de cada trimestre se enfrentam na mesa final. Quem vencer leva a temporada. Trimestre em andamento mostra o líder atual."}</p>
      ${finalResult()}

      <div class="finalists">${slots.map((s) => {
        const f = finalists.find((x) => x.slot === s);
        if (!f) return pending(s);
        return mtgCard({
          s, color: f.color, label: f.name, deck: f.mainDeck,
          title: `<a href="${playerLink(f.name)}">${esc(f.name)}</a>`,
          body: `
            ${s.replaces ? `<p class="inherited">Vaga herdada: ${esc(s.replaces.name)} venceu o trimestre, mas já estava classificado.</p>` : ""}
            <dl>
              <div><dt>Ranking</dt><dd>${f.p.rank}º</dd></div>
              <div><dt>Win rate${tip(TIPS.wr)}</dt><dd>${pct(f.p.wr, 0)}</dd></div>
              <div><dt>Títulos</dt><dd>${f.p.titles}</dd></div>
            </dl>
            <div class="decks">${deckLines(f.name)}</div>`,
        });
      }).join("")}</div>

      <section class="panel" style="margin-bottom:24px">
        <div class="panel-head"><h2>${final ? "Chance estimada antes da final" : "Chance estimada de vencer a mesa"}${tip(CHANCE_TIP)}</h2><span class="hint">Pelo desempenho na temporada</span></div>
        ${finalists.length ? chanceBar(finalists.map((f) => ({ name: f.name, s: f.s, color: f.color }))) : '<p class="empty">Nenhum finalista definido ainda.</p>'}
        <p class="note">Numa mesa de 4 equilibrada, cada um teria 25%.</p>
      </section>

      <div class="stack">
        <section class="panel">
          <div class="panel-head"><h2>Retrospecto entre os finalistas${tip("Mesas da temporada em que dois finalistas jogaram juntos. Leia pela linha: “3 × 1” = o jogador da linha venceu 3 dessas mesas e o da coluna venceu 1.")}</h2></div>
          ${h2h}
        </section>
        <section class="panel">
          <div class="panel-head"><h2>Decks principais frente a frente${tip("Para o deck mais jogado de cada finalista (fora os banidos): win rate do deck da linha nas mesas em que cruzou com o deck da coluna, em toda a liga — não só com estes jogadores.")}</h2></div>
          ${deckMatrix}
          <p class="note">Banidos não podem ser usados; por isso o deck considerado é o mais jogado entre os liberados.</p>
        </section>
      </div>`;
  } else {
    /* ---------- 2x2: semifinais ---------- */
    const slots = quarterFinalists(ctx, year, teamTable);
    const season = new Map(teamTable(ctx, seasonTids).map((t) => [t.key, t]));
    const card = (s, color) => {
      if (!s.entry) return pending(s);
      const t = season.get(s.entry.key);
      const topDeck = sideDecks(ctx, seasonTids, t.key)[0]?.deck || null;
      return mtgCard({
        s, color, label: t.players.join(" "), deck: topDeck,
        title: t.players.map((p) => `<a href="${playerLink(p)}">${esc(p)}</a>`).join(" &amp; "),
        body: `
          ${s.replaces ? `<p class="inherited">Vaga herdada: ${esc(s.replaces.name)} venceu o trimestre, mas já estava classificada.</p>` : ""}
          <dl>
            <div><dt>Ranking</dt><dd>${t.rank}º</dd></div>
            <div><dt>Win rate${tip(TIPS.wr)}</dt><dd>${pct(t.wr, 0)}</dd></div>
            <div><dt>Títulos</dt><dd>${t.titles}</dd></div>
          </dl>
          <div class="decks">${deckLines(t.key, 4)}</div>`,
      });
    };

    const semi = (n, a, b) => {
      const ta = a.entry && season.get(a.entry.key), tb = b.entry && season.get(b.entry.key);
      let analysis = '<p class="empty">A análise aparece quando as duas duplas estiverem definidas.</p>';
      if (ta && tb) {
        const sa = strength(ta.wins, ta.games, 0.5, 4), sb = strength(tb.wins, tb.games, 0.5, 4);
        const rec = pairRecord(ctx, seasonTids, ta.key, tb.key);
        const advanced = final?.sides.find((x) => x.name === ta.name || x.name === tb.name);
        const nameA = ta.players.join(" & "), nameB = tb.players.join(" & ");
        const cross = [];
        for (const da of sideDecks(ctx, seasonTids, ta.key).slice(0, 4)) {
          const mu = new Map(deckDetail(ctx, da.deck, seasonTids).matchups.map((m) => [m.deck, m]));
          for (const db of sideDecks(ctx, seasonTids, tb.key).slice(0, 4)) {
            const m = mu.get(db.deck);
            if (m) cross.push({ a: da.deck, b: db.deck, ...m });
          }
        }
        cross.sort((x, y) => y.tables - x.tables);
        analysis = `
          ${advanced ? `<p class="advanced">Avançou à final: <b>${esc(advanced.name)}</b></p>` : ""}
          <div class="two-col">
            <div>
              <h3 class="section-title" style="font-size:1.05rem">Chance estimada${final ? " antes do jogo" : ""}${tip(CHANCE_TIP.replace("8 jogos", "4 jogos"))}</h3>
              ${chanceBar([{ name: nameA, s: sa, color: COLORS[a.q - 1] }, { name: nameB, s: sb, color: COLORS[b.q - 1] }])}
              <h3 class="section-title" style="font-size:1.05rem;margin-top:18px">Confronto direto</h3>
              <p class="muted">${rec.tables ? `Já se enfrentaram em ${plural(rec.tables, "mesa", "mesas")}: ${esc(nameA)} venceu ${rec.a}, ${esc(nameB)} venceu ${rec.b}${rec.other ? `, ${rec.other} empate${rec.other > 1 ? "s" : ""}` : ""}.` : "As duas duplas não se enfrentaram nas etapas da temporada."}</p>
            </div>
            <div>
              <h3 class="section-title" style="font-size:1.05rem">Decks de uma contra os da outra${tip("Win rate do deck da primeira dupla nas mesas, em toda a liga, em que cruzou com o deck da segunda. Mostra só pares que já se enfrentaram.")}</h3>
              ${cross.length ? `<ul class="mini-list">${cross.slice(0, 6).map((c) => `<li><span>${esc(deckLabel(c.a))} <span class="faint">x</span> ${esc(deckLabel(c.b))}</span><small>${c.tables} mesas: ${c.wins}V ${c.draws}E ${c.losses}D</small><span class="v">${pct(c.wr, 0)}<small>p/ o 1º</small></span></li>`).join("")}</ul>` : '<p class="empty">Esses decks ainda não se cruzaram.</p>'}
            </div>
          </div>`;
      }
      return `<section class="panel">
        <div class="panel-head"><h2>Semifinal ${n}</h2><span class="hint">Campeã do ${a.q}º tri x campeã do ${b.q}º tri</span></div>
        <div class="semi-teams" style="margin-bottom:18px">${card(a, COLORS[a.q - 1])}<span class="vs">x</span>${card(b, COLORS[b.q - 1])}</div>
        ${analysis}
      </section>`;
    };

    app.innerHTML = `
      ${pageHead(league, `${final ? "Final" : "Semifinais"} ${year}`, ctx.updated)}
      <p class="muted" style="max-width:70ch;margin:-4px 0 22px">${final
        ? "As duplas campeãs de cada trimestre disputaram as semifinais (1º tri x 2º tri e 3º tri x 4º tri) e as vencedoras fizeram a final."
        : `As duplas campeãs de cada trimestre disputam o título: 1º tri x 2º tri e 3º tri x 4º tri. As vencedoras se enfrentam na final.${closed ? "" : " Trimestre em andamento mostra a dupla líder atual."}`}</p>
      ${finalResult()}
      <div class="semis">${semi(1, slots[0], slots[1])}${semi(2, slots[2], slots[3])}</div>`;
  }
  app.querySelectorAll(".mtg").forEach(foil);
} catch (err) {
  showError(app, err);
}
