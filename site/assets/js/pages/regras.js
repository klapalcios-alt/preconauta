// Regras: pontuação, descarte, desempate, banimento e conduta.
import { LEAGUES, LEAGUE_IDS, isLeague } from "../core.js?v=13";
import { renderShell, pageHead } from "../ui.js?v=13";

const q = new URLSearchParams(location.search).get("league");
const league = isLeague(q) ? q : null;
renderShell("regras", league);

document.getElementById("app").innerHTML = `
  ${pageHead(league, "Regras da liga", null)}
  <article class="prose">
    <h2>Pontos por evento</h2>
    <p>A colocação final de cada evento vale pontos para a liga. Quanto maior o evento, maior o grupo que leva 2 pontos:</p>
    <div class="table-wrap"><table class="data">
      <thead><tr><th>Participantes</th><th class="num">Campeão</th><th class="num">2 pontos</th><th class="num">Demais</th></tr></thead>
      <tbody>
        <tr><td>Até 12</td><td class="num">3</td><td class="num">2º ao 4º</td><td class="num">1</td></tr>
        <tr><td>13 a 24</td><td class="num">3</td><td class="num">2º ao 8º</td><td class="num">1</td></tr>
        <tr><td>25 a 36</td><td class="num">3</td><td class="num">2º ao 12º</td><td class="num">1</td></tr>
        <tr><td>37 ou mais</td><td class="num">3</td><td class="num">2º ao 16º</td><td class="num">1</td></tr>
      </tbody>
    </table></div>
    <p>A colocação no evento segue: pontos das partidas (vitória 3, empate 1), depois win rate, depois win rate dos oponentes.</p>

    <h2>Pontos da liga (por trimestre)</h2>
    <p>Os pontos são somados por trimestre: jan–mar, abr–jun, jul–set e out–dez. O total do ano é a soma dos trimestres.</p>
    <ul>
      <li>Eventos do trimestre em que você não jogou contam como <strong>0 ponto</strong>.</li>
      <li>Com <strong>menos de 4 eventos</strong> no trimestre, nada é descartado.</li>
      <li>Com 4 ou mais, os piores resultados são descartados:</li>
    </ul>
    <div class="table-wrap"><table class="data">
      <thead><tr><th>Liga</th><th class="num">Descarta</th><th>Proteção</th></tr></thead>
      <tbody>${LEAGUE_IDS.map((id) => `<tr${id === league ? ' class="top-1"' : ""}><td>${LEAGUES[id].name}</td><td class="num">${LEAGUES[id].discard} piores</td><td>${LEAGUES[id].preserveBestMonth ? "O melhor resultado de cada mês nunca é descartado" : "–"}</td></tr>`).join("")}</tbody>
    </table></div>
    <p>Na página de cada jogador dá para ver quais resultados contaram e quais foram descartados.</p>

    <h2>Desempate na classificação</h2>
    <ol><li>Pontos da liga</li><li>Win rate (vitórias ÷ partidas)</li><li>Win rate dos oponentes</li><li>Número de eventos jogados</li></ol>

    <h2>Banimento de decks</h2>
    <p>Um deck que vence demais é banido da liga. O limite considera todos os jogos do deck na temporada:</p>
    <div class="table-wrap"><table class="data">
      <thead><tr><th>Liga</th><th class="num">Jogos mínimos</th><th class="num">Win rate</th></tr></thead>
      <tbody>${LEAGUE_IDS.map((id) => `<tr${id === league ? ' class="top-1"' : ""}><td>${LEAGUES[id].name}</td><td class="num">${LEAGUES[id].ban.games}</td><td class="num">${LEAGUES[id].ban.label} ou mais</td></tr>`).join("")}</tbody>
    </table></div>
    <p><strong>Banido continua banido.</strong> O deck é banido no evento em que atinge o limite e continua banido até o fim da temporada. Se alguém jogar com ele depois disso, esses jogos não contam para o deck (ele não é desbanido por isso) e o resultado vale normalmente para o jogador.</p>
    <p>Cada liga tem o seu próprio banimento: um deck banido no Mesão Presencial continua liberado nas outras ligas até atingir o limite delas.</p>
    <p>No Mesão, 33,33% é acima do esperado numa mesa de 4 (25%). No 2x2, 48,75% é quase o esperado contra outra dupla (50%) — por isso o limite é maior. A página de decks mostra também os decks <strong>em risco</strong>: os que já passaram do win rate mas ainda não têm jogos suficientes, ou estão a até 5 pontos percentuais do limite.</p>

    <h2>Conduta</h2>
    <h3>1. Respeito</h3>
    <p>Respeite todos os participantes. Não são tolerados ataques pessoais, linguagem ofensiva, discriminação ou assédio.</p>
    <h3>2. Integridade</h3>
    <p>Não utilize meios fraudulentos para obter vantagem. Resultados devem refletir partidas reais e justas.</p>
    <h3>3. Dados e decks</h3>
    <p>Os decks devem ser enviados corretamente e com links válidos. A organização pode solicitar correção de informações.</p>
    <h3>4. Organização</h3>
    <p>A organização pode ajustar regras e formatos quando necessário para manter a qualidade e a justiça da liga.</p>
    <h3>5. Penalidades</h3>
    <p>Violações podem resultar em advertência, perda de pontos, suspensão ou banimento, conforme a gravidade.</p>

    <h2>Contato com a organização</h2>
    <p>Sugestões, reclamações ou denúncias:</p>
    <ul>
      <li>Henrique Langa — <a href="https://wa.me/5541998539839" target="_blank" rel="noopener noreferrer">41 99853-9839</a></li>
      <li>Rafael Brazoloto (Brazza) — <a href="https://wa.me/5541988568666" target="_blank" rel="noopener noreferrer">41 98856-8666</a></li>
    </ul>
  </article>`;
