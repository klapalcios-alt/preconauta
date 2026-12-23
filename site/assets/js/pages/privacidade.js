// Política de privacidade (texto fixo).
import { isLeague } from "../core.js?v=14";
import { renderShell, pageHead } from "../ui.js?v=14";

const q = new URLSearchParams(location.search).get("league");
const league = isLeague(q) ? q : null;
renderShell("privacidade", league);

document.getElementById("app").innerHTML = `
  ${pageHead(league, "Privacidade", null)}
  <article class="prose">
    <p>A Liga Preconauta respeita sua privacidade. Este texto explica quais dados aparecem no site e como são usados.</p>
    <h2>Dados exibidos</h2>
    <p>Usamos dados públicos dos torneios no TopDeck.gg — nome do jogador, resultados, decks e desempenho — e informações enviadas pelos organizadores.</p>
    <h2>Uso dos dados</h2>
    <p>Os dados servem para calcular rankings, estatísticas e publicar os resultados da liga. Não vendemos nem compartilhamos dados para fins comerciais.</p>
    <h2>Armazenamento no navegador</h2>
    <p>O site guarda no seu navegador apenas a preferência de tema claro ou escuro. Não usamos cookies de rastreamento.</p>
    <h2>Imagens de cards</h2>
    <p>As artes dos comandantes são carregadas do Scryfall. Magic: The Gathering e suas artes pertencem à Wizards of the Coast.</p>
    <h2>Correções e remoção</h2>
    <p>Para corrigir ou remover seus dados, fale com a organização pelos contatos na página de <a href="regras.html${league ? `?league=${league}` : ""}">regras</a>.</p>
    <p class="faint">Atualizado em 08/11/2026.</p>
  </article>`;
