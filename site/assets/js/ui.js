// Peças de interface reaproveitadas por todas as páginas.
import { LEAGUES, LEAGUE_IDS, pageUrl, eventsInPeriod, writePeriod, monthName, seasonClosed, seasonFinal } from "./core.js?v=13";

/* ---------- Texto e números ---------- */
export const esc = (v) => String(v ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]);
export const pct = (v, d = 1) => (v == null || !Number.isFinite(v) ? "–" : `${(v * 100).toFixed(d).replace(".", ",")}%`);
export const dec = (v, d = 1) => Number(v).toFixed(d).replace(".", ",");
export const dateBr = (iso, withYear = false) => (iso ? `${iso.slice(8, 10)}/${iso.slice(5, 7)}${withYear ? `/${iso.slice(0, 4)}` : ""}` : "–");
export const plural = (n, one, many) => `${n} ${n === 1 ? one : many}`;
export const initials = (name) => String(name).split(/\s+/).filter(Boolean).slice(0, 2).map((w) => w[0]).join("").toUpperCase();

/** Arte do comandante (Scryfall). Só existe para decks com decklist cadastrada. */
export const artUrl = (commander) =>
  commander ? `https://api.scryfall.com/cards/named?exact=${encodeURIComponent(commander)}&format=image&version=art_crop` : null;

/** Arte do comandante de um deck da liga (null se o deck não tem comandante conhecido). */
export const deckArt = (ctx, deck) => (deck ? artUrl(ctx.commanders[deck]) : null);

/** <img> de arte que simplesmente some se o Scryfall não tiver a carta. */
export const artImg = (url, alt = "") =>
  url ? `<img src="${esc(url)}" alt="${esc(alt)}" loading="lazy" decoding="async" onerror="this.remove()">` : "";

/**
 * Brilho foil: o reflexo holográfico acompanha o ponteiro, como inclinar uma carta foil na mão.
 * Desligado para quem pede menos movimento; no toque o brilho fica parado.
 */
export function foil(el) {
  if (!el || matchMedia("(prefers-reduced-motion: reduce)").matches) return;
  el.addEventListener("pointermove", (e) => {
    if (e.pointerType !== "mouse") return;
    const r = el.getBoundingClientRect();
    el.style.setProperty("--fx", `${(((e.clientX - r.left) / r.width) * 100).toFixed(1)}%`);
    el.style.setProperty("--fy", `${(((e.clientY - r.top) / r.height) * 100).toFixed(1)}%`);
  });
  el.addEventListener("pointerleave", () => { el.style.removeProperty("--fx"); el.style.removeProperty("--fy"); });
}

/* ---------- Ícones ---------- */
const svg = (path) => `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${path}</svg>`;
export const icon = {
  crown: svg('<path d="m2 6 4 11h12l4-11-6 5-4-7-4 7-6-5Z"/><path d="M5 21h14"/>'),
  search: svg('<circle cx="11" cy="11" r="7"/><path d="m20 20-3.5-3.5"/>'),
  sun: svg('<circle cx="12" cy="12" r="4"/><path d="M12 2v2M12 20v2M4.9 4.9l1.4 1.4M17.7 17.7l1.4 1.4M2 12h2M20 12h2M4.9 19.1l1.4-1.4M17.7 6.3l1.4-1.4"/>'),
  moon: svg('<path d="M21 12.8A9 9 0 1 1 11.2 3a7 7 0 0 0 9.8 9.8Z"/>'),
  ban: svg('<circle cx="12" cy="12" r="9"/><path d="m5.6 5.6 12.8 12.8"/>'),
  alert: svg('<path d="M12 3 2 21h20L12 3Z"/><path d="M12 10v4M12 18h.01"/>'),
  back: svg('<path d="M19 12H5M12 19l-7-7 7-7"/>'),
  trophy: svg('<path d="M8 21h8M12 17v4M7 4h10v5a5 5 0 0 1-10 0V4Z"/><path d="M17 5h3v2a3 3 0 0 1-3 3M7 5H4v2a3 3 0 0 0 3 3"/>'),
};

/* ---------- Dicas (tooltips) ----------
   tip("texto") gera um "?" que mostra a explicação ao passar o mouse, focar com Tab ou tocar no celular.
   Qualquer elemento com data-tip="..." também ganha a dica. */
export const tip = (text) => `<span class="tip" tabindex="0" role="note" aria-label="${esc(text)}" data-tip="${esc(text)}">?</span>`;

export const TIPS = {
  points: "Pontos da liga: 3 por vencer o evento, 2 por ficar no top e 1 por participar. No trimestre, faltas valem 0 e, a partir de 4 eventos, os piores resultados são descartados.",
  wr: "Win rate: em quantas mesas jogadas a pessoa venceu. Numa mesa de 4, vencer 25% das vezes é o normal.",
  opp: "Win rate dos oponentes: o quanto os adversários enfrentados costumam vencer. Mais alto = enfrentou mesas mais difíceis. É o 2º critério de desempate.",
  form: "Pontos ganhos em cada um dos últimos 5 eventos (da esquerda para a direita). Barra dourada = venceu o evento.",
  strength: "Força = win rate ÷ win rate normal. 1,0× é o normal (vencer 1 mesa em cada 4 no Mesão, ou 1 em 2 no 2x2). 1,5× = vence 50% a mais que o normal; 0,5× = metade do normal.",
  share: "Fatia do metagame: de todos os jogos com deck registrado no período, quantos foram com este deck.",
  status: "Banido: atingiu o mínimo de jogos com win rate igual ou acima do limite; continua banido até o fim da temporada, mesmo que alguém jogue com ele de novo. Em risco: está perto disso.",
};

let tipsReady = false;
function initTips() {
  if (tipsReady) return;
  tipsReady = true;
  const box = document.createElement("div");
  box.className = "tip-box";
  box.hidden = true;
  document.body.append(box);
  let current = null;
  const show = (el) => {
    current = el;
    box.textContent = el.dataset.tip;
    box.hidden = false;
    const r = el.getBoundingClientRect();
    const w = box.offsetWidth, h = box.offsetHeight;
    const left = Math.max(8, Math.min(innerWidth - w - 8, r.left + r.width / 2 - w / 2));
    const top = r.bottom + 8 + h > innerHeight ? r.top - h - 8 : r.bottom + 8;
    box.style.left = `${left}px`;
    box.style.top = `${top}px`;
  };
  const hide = () => { current = null; box.hidden = true; };
  document.addEventListener("pointerover", (e) => { const el = e.target.closest?.("[data-tip]"); if (el && e.pointerType === "mouse") show(el); });
  document.addEventListener("pointerout", (e) => { if (e.pointerType === "mouse" && e.target.closest?.("[data-tip]")) hide(); });
  document.addEventListener("focusin", (e) => { const el = e.target.closest?.("[data-tip]"); if (el) show(el); });
  document.addEventListener("focusout", hide);
  document.addEventListener("click", (e) => {
    const el = e.target.closest?.("[data-tip]");
    if (el && el !== current) show(el); else if (!el) hide();
  });
  addEventListener("scroll", hide, { passive: true });
}

/** Bloco de número com contexto: "34 eventos — de 103 na comunidade (33%)" + barrinha. */
export function kpi(value, label, part = null, total = null, context = "") {
  const share = total ? part / total : null;
  return `<div class="kpi"><b>${value}</b><span>${label}</span>${share != null ? `
    <div class="kpi-ctx"><div class="share"><i style="width:${Math.min(100, share * 100)}%"></i></div><small>${context} (${pct(share, 0)})</small></div>` : ""}</div>`;
}

/** Selo de situação. long: mostra "Banido desde dd/mm"; a dica sempre explica quando e por quê. */
export function statusBadge(status, { long = false } = {}) {
  if (!status) return "";
  const banned = status.type === "ban" && status.since;
  const text = banned && long ? `Banido desde ${dateBr(status.since)}` : status.text;
  const tipText = banned
    ? `Banido em ${dateBr(status.since, true)} (${status.name}), ao chegar a ${status.games} jogos com ${pct(status.wr)} de vitórias. Continua banido até o fim da temporada.`
    : "";
  return `<span class="badge ${status.type}"${tipText ? ` tabindex="0" data-tip="${esc(tipText)}"` : ""}>${status.type === "ban" ? icon.ban : icon.alert}${esc(text)}</span>`;
}

/* ---------- Tema claro/escuro ---------- */
function toggleTheme() {
  const next = document.documentElement.dataset.theme === "light" ? "dark" : "light";
  document.documentElement.dataset.theme = next;
  try { localStorage.setItem("tema", next); } catch { /* navegação privada */ }
  renderThemeButton();
}
function renderThemeButton() {
  const btn = document.querySelector(".theme-toggle");
  if (!btn) return;
  const light = document.documentElement.dataset.theme === "light";
  btn.innerHTML = light ? icon.moon : icon.sun;
  btn.setAttribute("aria-label", light ? "Usar tema escuro" : "Usar tema claro");
}

/* ---------- Estrutura da página: topo, abas e rodapé ---------- */
export function renderShell(page, league) {
  const cfg = league ? LEAGUES[league] : null;
  if (league) document.body.dataset.league = league;

  const switcher = LEAGUE_IDS.map((id) => {
    const target = page === "index" || page === "regras" || page === "privacidade" ? "liga.html" : page === "duplas" && !LEAGUES[id].is2x2 ? "liga.html" : page === "player" || page === "deck" ? "liga.html" : `${page}.html`;
    return `<a href="${pageUrl(target, id)}" data-l="${id}" aria-current="${id === league && page !== "index"}">${esc(LEAGUES[id].short)}</a>`;
  }).join("");

  const tabs = league ? [
    ["liga", "Classificação"],
    ["decks", "Decks"],
    ...(cfg.is2x2 ? [["duplas", "Duplas"]] : []),
    ["final", "Final"],
    ["regras", "Regras"],
  ].map(([p, label]) => {
    const current = p === page || (p === "liga" && page === "player") || (p === "decks" && page === "deck");
    return `<a href="${pageUrl(`${p}.html`, league)}" ${current ? 'aria-current="page"' : ""}>${label}</a>`;
  }).join("") : "";

  document.getElementById("topo").innerHTML = `
    <div class="topbar">
      <div class="wrap topbar-row">
        <a class="brand" href="index.html"><img src="assets/img/icon.png" alt="" width="52" height="32"><span>Liga Preconauta</span></a>
        <nav class="league-switch" aria-label="Escolher liga">${switcher}</nav>
        <button class="icon-btn theme-toggle" type="button"></button>
      </div>
      ${tabs ? `<nav class="wrap tabs" aria-label="Seções">${tabs}</nav>` : ""}
    </div>`;
  document.querySelector(".theme-toggle").addEventListener("click", toggleTheme);
  renderThemeButton();
  initTips();

  const q = league ? `?league=${league}` : "";
  document.getElementById("rodape").innerHTML = `
    <div class="wrap footer">
      <div class="footer-grid">
        <div>
          <h3>Liga Preconauta</h3>
          <p>O maior canal de precon do Brasil. Junte-se à comunidade e mostre suas habilidades.</p>
          <p class="quote">“Outros criadores apenas mostram precons. Preconautas mostram o que os torna mágicos.”</p>
        </div>
        <div>
          <h3>Comunidade</h3>
          <ul>
            <li><a href="https://chat.whatsapp.com/CcmWGGMiBze6l3Fj8YT4Fe" target="_blank" rel="noopener noreferrer">WhatsApp</a></li>
            <li><a href="https://www.instagram.com/preconautamtg/" target="_blank" rel="noopener noreferrer">Instagram @PreconautaMTG</a></li>
            <li><a href="https://www.youtube.com/@Preconauta" target="_blank" rel="noopener noreferrer">YouTube</a></li>
            <li><a href="https://lnk.bio/Preconauta" target="_blank" rel="noopener noreferrer">Todos os links</a></li>
          </ul>
        </div>
        <div>
          <h3>Liga</h3>
          <ul>
            <li><a href="regras.html${q}">Regras e pontuação</a></li>
            <li><a href="privacidade.html${q}">Privacidade</a></li>
          </ul>
        </div>
      </div>
      <div class="footer-bottom">
        <p class="copy">© ${new Date().getFullYear()} Liga Preconauta. Dados dos torneios: TopDeck.gg. Artes de cards: Scryfall / Wizards of the Coast.</p>
        <p class="maker-seal" aria-label="Feito por Tio Du">
          <svg viewBox="0 0 24 24" aria-hidden="true"><path d="M12 2l2.2 6.6H21l-5.5 4 2.1 6.6L12 15.2l-5.6 4 2.1-6.6L3 8.6h6.8z"/></svg>
          <span><small>Feito por</small>Tio Du</span>
        </p>
      </div>
    </div>`;
}

export function pageHead(league, title, updated, extra = "") {
  return `
    <div class="page-head">
      <div>
        ${league ? `<p class="league-name">${esc(LEAGUES[league].name)}</p>` : ""}
        <h1>${esc(title)}</h1>
      </div>
      <div class="updated">${updated ? `Dados atualizados em ${dateBr(updated, true)}` : ""}${extra}</div>
    </div>`;
}

/** Faixa "temporada encerrada" com o campeão e o link da final (vazia enquanto a temporada está aberta). */
export function seasonStrip(ctx, year) {
  if (!seasonClosed(ctx, year)) return "";
  const final = seasonFinal(ctx, year);
  const text = final
    ? `${ctx.cfg.is2x2 ? "Dupla campeã" : "Campeão"}: <b>${esc(final.champion)}</b>`
    : "O resultado da final ainda não foi publicado.";
  return `<p class="season-strip">${icon.trophy}<span><strong>Temporada ${year} encerrada.</strong> ${text}</span><a href="${pageUrl("final.html", ctx.id, { ano: year })}">Ver a final</a></p>`;
}

/** Erro de uso (ex.: jogador inexistente): mostra só a orientação, sem "recarregue". */
export const notice = (message) => Object.assign(new Error(message), { name: "Aviso" });

export function showError(el, err) {
  const isNotice = err.name === "Aviso";
  el.innerHTML = `<div class="notice"><strong>${isNotice ? "Nada para mostrar aqui" : "Não deu para carregar a página."}</strong><p class="muted">${esc(err.message || err)}${isNotice ? "" : " Recarregue a página; se continuar, avise a organização."}</p></div>`;
  console.error(err);
}

/* ---------- Barra de filtros (período + eventos + busca) ---------- */
let closeListenerAdded = false;
export function renderFilters(el, ctx, period, onChange, { search = null } = {}) {
  const yearEvents = ctx.eventList.filter((e) => e.year === period.year);
  const quarters = [1, 2, 3, 4].filter((q) => yearEvents.some((e) => e.quarter === q));
  const months = [...new Set(yearEvents.map((e) => e.month))];
  const pickedMonths = period.p.startsWith("m:") ? new Set(period.p.slice(2).split(",")) : new Set();
  const inPeriod = eventsInPeriod(ctx, period).slice().reverse();
  const evLabel = period.ev.size ? `${plural(period.ev.size, "evento", "eventos")}` : "Todos os eventos";

  el.innerHTML = `
    <div class="filters" role="group" aria-label="Filtros">
      ${period.years.length > 1 ? `<div class="filter-group"><span class="label">Ano</span>${period.years.map((y) => `<button class="chip" data-year="${y}" aria-pressed="${y === period.year}">${y}</button>`).join("")}</div>` : ""}
      <div class="filter-group">
        <span class="label">Período</span>
        <button class="chip" data-p="ano" aria-pressed="${period.p === "ano"}">Ano todo</button>
        ${quarters.map((q) => `<button class="chip" data-p="t${q}" aria-pressed="${period.p === `t${q}`}" title="${q}º trimestre">T${q}</button>`).join("")}
      </div>
      <div class="filter-group">
        <span class="label">Meses</span>
        ${months.map((m) => `<button class="chip" data-m="${m}" aria-pressed="${pickedMonths.has(m)}" title="${monthName(m, true)}">${monthName(m)}</button>`).join("")}
      </div>
      <details class="dropdown filter-group">
        <summary class="chip" aria-pressed="${period.ev.size > 0}">${evLabel}</summary>
        <div class="dropdown-panel">
          ${inPeriod.map((e) => `<label><input type="checkbox" value="${esc(e.tid)}" ${period.ev.has(e.tid) ? "checked" : ""}><span>${esc(e.name)}<br><small class="faint">${dateBr(e.date, true)}</small></span></label>`).join("") || '<p class="empty">Nenhum evento neste período.</p>'}
          <div class="actions"><button class="link-btn" data-ev-clear type="button">Limpar seleção</button><span class="faint">${plural(inPeriod.length, "evento", "eventos")}</span></div>
        </div>
      </details>
      ${search ? `<label class="search"><span class="visually-hidden">${esc(search.label)}</span>${icon.search}<input type="search" placeholder="${esc(search.label)}" value="${esc(search.value || "")}"></label>` : ""}
    </div>`;

  const apply = (patch) => {
    Object.assign(period, patch);
    writePeriod(period);
    onChange();
  };
  el.querySelectorAll("[data-year]").forEach((b) => b.addEventListener("click", () => apply({ year: Number(b.dataset.year), p: "ano", ev: new Set() })));
  el.querySelectorAll("[data-p]").forEach((b) => b.addEventListener("click", () => apply({ p: b.dataset.p, ev: new Set() })));
  el.querySelectorAll("[data-m]").forEach((b) => b.addEventListener("click", () => {
    const set = new Set(pickedMonths);
    set.has(b.dataset.m) ? set.delete(b.dataset.m) : set.add(b.dataset.m);
    apply({ p: set.size ? `m:${[...set].sort().join(",")}` : "ano", ev: new Set() });
  }));
  const dd = el.querySelector(".dropdown");
  dd.querySelectorAll("input").forEach((box) => box.addEventListener("change", () => {
    const set = new Set(period.ev);
    box.checked ? set.add(box.value) : set.delete(box.value);
    period.ev = set;
    writePeriod(period);
    onChange({ keepOpen: true });
  }));
  dd.querySelector("[data-ev-clear]")?.addEventListener("click", () => apply({ ev: new Set() }));
  if (!closeListenerAdded) {
    closeListenerAdded = true;
    document.addEventListener("click", (e) => {
      const open = document.querySelector(".filters .dropdown[open]");
      if (open && !open.contains(e.target)) open.open = false;
    });
  }
  if (search) {
    const input = el.querySelector(".search input");
    input.addEventListener("input", () => search.onInput(input.value));
  }
  return { reopen: () => { dd.open = true; } };
}

/* ---------- Tabela ordenável e paginada ---------- */
// columns: [{ key, label, value: row => valor para ordenar, html: row => célula, cls, desc: true (ordem inicial) }]
export function sortableTable(el, { columns, rows, sort, pageSize = 0, empty = "Nada encontrado.", rowClass = () => "" }) {
  const state = { key: sort?.key ?? columns[0].key, dir: sort?.dir ?? "desc", page: 1 };
  const draw = () => {
    const col = columns.find((c) => c.key === state.key);
    const sorted = [...rows].sort((a, b) => {
      const va = col.value(a), vb = col.value(b);
      const cmp = typeof va === "string" || typeof vb === "string"
        ? String(va ?? "").localeCompare(String(vb ?? ""), "pt-BR", { sensitivity: "base" })
        : (va ?? -Infinity) - (vb ?? -Infinity);
      return state.dir === "asc" ? cmp : -cmp;
    });
    const pages = pageSize ? Math.max(1, Math.ceil(sorted.length / pageSize)) : 1;
    state.page = Math.min(state.page, pages);
    const view = pageSize ? sorted.slice((state.page - 1) * pageSize, state.page * pageSize) : sorted;
    el.innerHTML = `
      <div class="table-wrap"><table class="data">
        <thead><tr>${columns.map((c) => `<th class="${c.cls || ""}" ${c.value ? `aria-sort="${c.key === state.key ? (state.dir === "asc" ? "ascending" : "descending") : "none"}"` : ""}>${c.value ? `<button type="button" data-key="${c.key}">${c.label}</button>` : c.label}${c.tip ? tip(c.tip) : ""}</th>`).join("")}</tr></thead>
        <tbody>${view.length ? view.map((r) => `<tr class="${rowClass(r)}">${columns.map((c) => `<td class="${c.cls || ""}">${c.html(r)}</td>`).join("")}</tr>`).join("") : `<tr><td colspan="${columns.length}" class="empty">${empty}</td></tr>`}</tbody>
      </table></div>
      ${pages > 1 ? `<div class="pager"><span>${(state.page - 1) * pageSize + 1}–${Math.min(state.page * pageSize, sorted.length)} de ${sorted.length}</span><div><button class="chip" data-pg="-1" ${state.page === 1 ? "disabled" : ""}>Anterior</button><button class="chip" data-pg="1" ${state.page === pages ? "disabled" : ""}>Próxima</button></div></div>` : ""}`;
    el.querySelectorAll("th button").forEach((b) => b.addEventListener("click", () => {
      const c = columns.find((x) => x.key === b.dataset.key);
      if (state.key === c.key) state.dir = state.dir === "asc" ? "desc" : "asc";
      else { state.key = c.key; state.dir = c.desc === false ? "asc" : "desc"; }
      state.page = 1;
      draw();
    }));
    el.querySelectorAll("[data-pg]").forEach((b) => b.addEventListener("click", () => { state.page += Number(b.dataset.pg); draw(); }));
  };
  draw();
}

/* Célula de win rate: valor + barra, com traço no win rate esperado (1 ÷ lados da mesa). */
export function wrCell(wr, expected, markLabel = "o normal") {
  const w = Math.max(0, Math.min(1, wr ?? 0));
  return `<div class="wr"><span class="val">${pct(wr)}</span><span class="track" data-tip="Venceu ${pct(wr)} das mesas. O traço marca ${markLabel}: ${pct(expected, 0)}."><span class="fill" style="width:${w * 100}%"></span>${expected != null ? `<span class="exp" style="left:${expected * 100}%"></span>` : ""}</span></div>`;
}

/** Força = win rate ÷ win rate normal (1,0× = normal). Explicação completa na dica. */
export function strengthCell(wr, expected) {
  if (wr == null || !expected) return "–";
  const ratio = wr / expected;
  const cls = ratio >= 1.05 ? "up" : ratio <= 0.95 ? "down" : "";
  const how = ratio >= 1 ? `${dec((ratio - 1) * 100, 0)}% a mais que o normal` : `${dec((1 - ratio) * 100, 0)}% a menos que o normal`;
  return `<span class="delta ${cls}" tabindex="0" data-tip="Vence ${pct(wr)} das mesas; o normal seria ${pct(expected, 0)}. Ou seja, ${how}.">${dec(ratio, 2)}×</span>`;
}

/** Forma recente: barrinhas dos últimos eventos (altura = pontos ganhos). */
export function formCell(results, n = 5) {
  const last = results.slice(-n);
  return `<span class="form" title="Pontos nos últimos ${last.length} eventos: ${last.map((r) => r.ep).join(", ")}">${last.map((r) => `<i data-p="${Math.min(3, r.ep)}"></i>`).join("")}</span>`;
}

/* ---------- Gráfico de linhas (corrida pelos pontos) ---------- */
// Mede o texto como ele vai aparecer, para reservar o espaço exato dos nomes no fim das linhas.
let measureCtx = null;
function textWidth(text, font = "600 14px Barlow, 'Segoe UI', sans-serif") {
  measureCtx ||= document.createElement("canvas").getContext("2d");
  measureCtx.font = font;
  return measureCtx.measureText(text).width;
}

/**
 * Desenha no tamanho real da caixa (1 unidade = 1 pixel), assim o texto fica sempre em 12px
 * e a margem direita é calculada pelo nome mais comprido: nada sai da caixa.
 * Redesenha quando a largura da caixa muda (girar o celular, redimensionar a janela).
 */
export function lineChart(el, opts) {
  let lastW = 0;
  const render = () => {
    const w = Math.round(el.clientWidth);
    if (!w || w === lastW) return;
    lastW = w;
    drawLineChart(el, w, opts);
  };
  el.__chartObserver?.disconnect();
  if ("ResizeObserver" in window) {
    el.__chartObserver = new ResizeObserver(render);
    el.__chartObserver.observe(el);
  }
  render();
}

function drawLineChart(el, width, { labels, series, yLabel = "" }) {
  const W = Math.max(280, width);
  const H = W < 560 ? 240 : 300;
  // Em tela estreita os nomes ficam só na legenda de baixo; nas largas, ao lado das linhas.
  const endLabels = W >= 560;
  const labelW = endLabels ? Math.max(...series.map((s) => textWidth(`● ${shortName(s.name)}`))) : 0;
  const m = { t: 14, r: endLabels ? Math.min(W * 0.35, Math.ceil(labelW) + 22) : 14, b: 28, l: 34 };
  const iw = W - m.l - m.r, ih = H - m.t - m.b;
  const max = Math.max(1, ...series.flatMap((s) => s.values));
  const step = max > 30 ? 10 : max > 12 ? 5 : 2;
  const top = Math.ceil(max / step) * step;
  const x = (i) => m.l + (labels.length > 1 ? (i / (labels.length - 1)) * iw : iw / 2);
  const y = (v) => m.t + ih - (v / top) * ih;
  const ticks = []; for (let v = 0; v <= top; v += step) ticks.push(v);

  // rótulos no fim das linhas, afastados para não se sobreporem
  const ends = series.map((s, i) => ({ i, y: y(s.values.at(-1) ?? 0) })).sort((a, b) => a.y - b.y);
  for (let k = 1; k < ends.length; k++) if (ends[k].y - ends[k - 1].y < 18) ends[k].y = ends[k - 1].y + 18;
  const endY = new Map(ends.map((e) => [e.i, e.y]));
  const xEvery = Math.ceil(labels.length / Math.max(3, Math.floor(iw / 70)));

  el.innerHTML = `
    <div class="chart">
      <svg viewBox="0 0 ${W} ${H}" width="${W}" height="${H}" role="img" aria-label="${esc(yLabel)}">
        <g class="grid">${ticks.map((v) => `<line x1="${m.l}" x2="${m.l + iw}" y1="${y(v)}" y2="${y(v)}"/>`).join("")}</g>
        <g class="axis">${ticks.map((v) => `<text x="${m.l - 8}" y="${y(v) + 4.5}" text-anchor="end">${v}</text>`).join("")}
          ${labels.map((l, i) => (i === labels.length - 1 || (i % xEvery === 0 && labels.length - 1 - i >= xEvery / 2) ? `<text x="${x(i)}" y="${H - 8}" text-anchor="middle">${esc(l)}</text>` : "")).join("")}</g>
        <line class="hover-line" y1="${m.t}" y2="${m.t + ih}" x1="${m.l}" x2="${m.l}" visibility="hidden"/>
        ${series.map((s) => `<polyline class="series" style="stroke:${s.color}" points="${s.values.map((v, i) => `${x(i)},${y(v)}`).join(" ")}"/>`).join("")}
        <g class="dots"></g>
        ${endLabels ? series.map((s, i) => `<text class="end-label" x="${x(labels.length - 1) + 10}" y="${endY.get(i) + 5}"><tspan style="fill:${s.color}">●</tspan> ${esc(shortName(s.name))}</text>`).join("") : ""}
        <rect x="${m.l}" y="${m.t}" width="${iw}" height="${ih}" fill="transparent" class="hit"/>
      </svg>
      <div class="tooltip" hidden></div>
    </div>
    <div class="legend">${series.map((s) => `<span><i style="color:${s.color}"></i>${esc(s.name)}</span>`).join("")}</div>`;

  const svgEl = el.querySelector("svg");
  const tip = el.querySelector(".tooltip");
  const line = el.querySelector(".hover-line");
  const dots = el.querySelector(".dots");
  const hide = () => { tip.hidden = true; line.setAttribute("visibility", "hidden"); dots.innerHTML = ""; };
  const show = (clientX) => {
    const box = svgEl.getBoundingClientRect();
    const sx = ((clientX - box.left) / box.width) * W;
    const i = Math.max(0, Math.min(labels.length - 1, Math.round(((sx - m.l) / iw) * (labels.length - 1))));
    line.setAttribute("x1", x(i)); line.setAttribute("x2", x(i)); line.setAttribute("visibility", "visible");
    dots.innerHTML = series.map((s) => `<circle class="dot" r="4.5" cx="${x(i)}" cy="${y(s.values[i])}" style="fill:${s.color}"/>`).join("");
    const rows = series.map((s) => ({ s, v: s.values[i] })).sort((a, b) => b.v - a.v);
    tip.innerHTML = `<b>${esc(labels[i])}</b>${rows.map(({ s, v }) => `<div class="row"><span><i style="background:${s.color}"></i>${esc(shortName(s.name))}</span><strong>${v}</strong></div>`).join("")}`;
    tip.hidden = false;
    const px = (x(i) / W) * box.width;
    tip.style.left = `${px + 170 > box.width ? px - 170 : px + 12}px`;
    tip.style.top = "8px";
  };
  const hit = el.querySelector(".hit");
  hit.addEventListener("pointermove", (e) => show(e.clientX));
  hit.addEventListener("pointerleave", hide);
}

/** "Melquesedeque da Silva Rocha" -> "Melquesedeque Rocha"; dupla "Arthur Sartori & Marcos Sartori" -> "Arthur & Marcos". */
const shortName = (name) => {
  const s = String(name);
  if (s.includes("&")) return s.split("&").map((p) => p.trim().split(/\s+/)[0]).join(" & ");
  const parts = s.split(/\s+/);
  return parts.length > 2 ? `${parts[0]} ${parts.at(-1)}` : s;
};

/** Nome de exibição do deck (decks fora do Deck_map chegam só com o link do Moxfield). */
export const isUrl = (s) => /^https?:\/\//i.test(String(s || ""));
export const deckLabel = (deck) => (isUrl(deck) ? "Deck não cadastrado" : deck || "–");

/** Só deixa passar links https (bloqueia javascript:, data: etc. vindos dos dados). */
export const safeUrl = (u) => (/^https:\/\/[^\s"'<>]+$/i.test(String(u || "")) ? u : null);
