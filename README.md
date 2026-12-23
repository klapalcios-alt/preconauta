# PRECONAUTA-LEAGUE

Projeto para sincronizar dados do TopDeck, gerar CSVs/JSON e alimentar o site estático.

## Como adicionar eventos
Edite `events.json` na raiz com a lista de TIDs e a liga:

```json
[
  { "tid": "liga-mesao-online-s1-e01", "league": "online" },
  { "tid": "liga-mesao-presencial-s1-e01", "league": "presencial" },
  { "tid": "liga-2x2-online-s1-e01", "league": "online2x2", "format": "2x2" },
  { "tid": "liga-2x2-presencial-s1-e01-1", "league": "presencial2x2", "format": "2x2" }
]
```

- `league` pode ser `presencial`, `online`, `presencial2x2` ou `online2x2`.
- Se `league` estiver ausente, o padrão é `presencial`.

### Evento que não ficou na TopDeck (`manual_events/`)
Crie `manual_events/<tid>.json` no mesmo formato da resposta da API da TopDeck e coloque o `tid`
no `events.json` normalmente. Se esse arquivo existir, o sync usa ele no lugar da API e do RAW
(em qualquer modo, inclusive `-Offline`). Exemplo: `manual_events/liga-mesao-online-s4-e5.json`.

- `standings`: `name`, `id`, `standing`, `points`, `winRate`, `opponentWinRate` e `decklist`
  (link Moxfield do `Deck_map.csv`).
- `rounds[].tables[]`: `table`, `status`, `winner`/`winner_id` (ou `"Draw"` para empate da mesa toda)
  e `players`.
- Empate parcial: deixe `winner` vazio e dê um `status` para cada jogador (`"Draw"` para quem
  empatou, `"Completed"` para quem perdeu). O status do jogador vale no lugar do da mesa.

## Como rodar o sync
Execute:

```powershell
.\run_sync.ps1           # baixa tudo da TopDeck e regenera os dados
.\run_sync.ps1 -Offline  # so reprocessa usando os RAW locais (rapido, sem API)
.\run_sync.ps1 -Eventos liga-2x2-presencial-s4-e7   # baixa so esse evento (e os sem RAW); resto do cache
```

Usa o Python do sistema (sem venv). Dependencias: `python -m pip install pandas requests`.

Antes disso, a chave da TopDeck deve ficar fora do versionamento:

- opcao 1: definir `TOPDECK_API_KEY` no terminal
- opcao 2: criar `topdeck_key.local.txt` na raiz do projeto

Nao suba `topdeck_key.local.txt`, `.env` ou qualquer segredo para o GitHub.

O script `scripts/sync_topdeck.py` vai:
- Ler `events.json`.
- Baixar dados do TopDeck.
- Salvar raw em `data/raw/<league>/<tid>.json`.
- Gerar CSVs e `site.json` por liga.

## Saídas por liga
Os arquivos ficam separados por liga:

- `data/presencial/`
- `data/online/`
- `data/presencial2x2/`
- `data/online2x2/`

Arquivos gerados em cada pasta:
- `standings.csv`
- `tables.csv`
- `matches.csv`
- `event_summary.csv`
- `player.csv`
- `monthly_best.csv`
- `league_table.csv`
- `deck_stats.csv`
- `unmapped_decks.csv`
- `site.json`

Nas ligas 2x2, tambem sao gerados:
- `team_standings.csv`
- `team_matches.csv`
- `team_event_summary.csv`
- `team_league_table.csv`
- `team_player_map.csv`
- `player_event_summary.csv`
- `player_league_table.csv`
- `unmapped_teams.csv`

## Regras de pontuação (evento)
A pontuação por evento segue o tamanho do torneio:

1. Até 12 jogadores (TOP4)
   - 1º: 3 pontos
   - 2º ao 4º: 2 pontos
   - Demais: 1 ponto
2. 13 a 24 jogadores (TOP8)
   - 1º: 3 pontos
   - 2º ao 8º: 2 pontos
   - Demais: 1 ponto
3. 25 a 36 jogadores (TOP12)
   - 1º: 3 pontos
   - 2º ao 12º: 2 pontos
   - Demais: 1 ponto
4. 37+ jogadores (TOP16)
   - 1º: 3 pontos
   - 2º ao 16º: 2 pontos
   - Demais: 1 ponto

## Pontuação da liga (trimestral)
A liga é calculada por trimestre:

- Q1: Jan–Mar
- Q2: Abr–Jun
- Q3: Jul–Set
- Q4: Out–Dez

Regras:
- Se o jogador tiver **menos de 4 eventos no trimestre**, **não descarta** nenhum resultado.
- Caso contrário:
  - **Preserva o melhor resultado de cada mês** do trimestre.
  - Liga online: **descarta os 2 piores** do trimestre.
  - Liga presencial: **descarta os 3 piores** do trimestre.
- A pontuação final do trimestre é a soma dos pontos dos eventos mantidos.

Nas ligas 2x2, a regra segue a quantidade de etapas do formato:

- Online 2x2: 5 etapas por trimestre, descarta os 2 piores resultados.
- Presencial 2x2: 9 etapas por trimestre, descarta os 3 piores resultados.

### Critérios de desempate (evento e liga)
1. Pontos (match points)
2. Winrate
3. Opp Winrate
4. Game Win Rate (GW%) — só ligas 2x2 (Standard)
5. Opp Game Win Rate (OGW%) — só ligas 2x2 (Standard)

> A colocação vem da TopDeck. O "empate técnico no 1º lugar" (todos os empatados recebem 3 pontos)
> só é aplicado se **todos** os critérios disponíveis forem iguais.
> Nas ligas EDH (Mesão) a TopDeck não envia GW%/OGW%, então valem os critérios 1–3.

## Banimento de decks
Regras de banimento por performance:

- Online: 12+ jogos e 33,33%+ WR.
- Presencial: 24+ jogos e 33,33%+ WR.
- Online 2x2: 12+ jogos e 48,75%+ WR.
- Presencial 2x2: 24+ jogos e 48,75%+ WR.

### Sistema de segurança: banido continua banido
Calculado no site (`banTimeline` em `site/assets/js/core.js`), **separado por liga**: cada uma
(Presencial, Online, 2x2 Presencial, 2x2 Online) usa os próprios jogos e o próprio limite.

- Os eventos da temporada são percorridos em ordem de data. O deck é banido no evento em que
  atinge o limite e **continua banido até o fim da temporada**.
- Jogos com ele em eventos **depois** do banimento não contam para o deck (não conseguem
  "desbani-lo"); para o jogador, o resultado vale normalmente.
- Quem jogou com deck já banido **não aparece no site**. A lista fica só no relatório privado
  `relatorios/jogos_com_deck_banido.csv`, gerado pelo `build_netlify.py` fora da pasta `Netlify/`
  (abre no Excel: liga, data, evento, jogador, dupla, deck, banido desde e resultado das mesas).
  A pasta `relatorios/` está no `.gitignore` para não ir para o GitHub.
- A lista de banidos mostra **desde quando** cada deck está banido e com quantos jogos/win rate.

### Desconsiderar jogos manualmente (`ban_exclusions.json`)
Para casos que a regra automática não cobre (ex.: um jogo antes do banimento que a organização
anulou), liste os jogos em `ban_exclusions.json` na raiz:

```json
[
  {
    "league": "presencial",
    "tid": "liga-mesao-presencial-s4-e6",
    "player": "Nome do Jogador",
    "deck": "Avengers Assemble",
    "motivo": "Jogo anulado pela organizacao."
  }
]
```

- Os jogos listados **não contam para o deck** (win rate, banimento, confrontos entre decks).
- Para o **jogador**, o resultado vale normalmente (pontos, vitórias, confrontos diretos).
- `player` e `deck` usam os nomes como aparecem no site (sem diferença de maiúsculas).
- O `build_netlify.py` avisa se alguma linha não achar nenhum jogo (nome ou tid errado).

## Encerrar a temporada e lançar as finais (`finais.json`)
O arquivo é organizado por ano (`"2026": { ... }`) e guarda o histórico das temporadas.

- `closed: true` encerra a temporada: os quatro trimestres aparecem como definidos e o site mostra o aviso.
- `leagues.<liga>`: `null` enquanto não houver resultado, ou:
  - `champion`: jogador (Mesão) ou dupla (2x2), com o nome igual ao do site;
  - `winners`: quem venceu cada jogo, em ordem (`null` = jogo que não aconteceu);
  - `decks`: para cada finalista, os decks de cada jogo (nome em português do `Deck_map.csv`).
- A final não vale pontos e não entra em win rate nem banimento.
- O `build_netlify.py` confere nomes, decks e placar e para com uma mensagem se algo não bater.
- Na temporada seguinte, acrescente o novo ano e mantenha os anteriores: `final.html?league=online&ano=2026` continua abrindo a final antiga.

## Site
Site estático em HTML + JavaScript puro (módulos ES, sem build de front e sem React).
Todas as páginas usam `?league=presencial|online|presencial2x2|online2x2`.

- `site/index.html`: home com as 4 ligas e os finalistas de cada uma
- `site/liga.html`: classificação (líder, ranking, em forma, decks mais fortes, corrida pelos pontos)
- `site/player.html?name=...`: jogador (pontos por evento, descartes, confrontos, decks)
- `site/duplas.html`: ranking de duplas (só ligas 2x2)
- `site/decks.html`: metagame, banidos e decks em risco
- `site/deck.html?deck=...`: deck (confrontos, pilotos, uso por mês)
- `site/final.html`: final da temporada (Mesão) ou semifinais (2x2)
- `site/regras.html`, `site/privacidade.html`, `site/404.html`
- `players.html` e `decks-banidos.html` continuam existindo para links antigos.

Código:
- `site/assets/js/core.js`: carregamento dos dados e todos os cálculos (pontos trimestrais, descarte, banimento, finalistas).
- `site/assets/js/ui.js`: peças de interface (topo, filtros, tabelas, gráfico, arte dos comandantes, efeito foil).
- `site/assets/js/pages/*.js`: uma página por arquivo.
- `site/assets/css/style.css`: estilo único, tema claro/escuro.

Ao mudar CSS ou JS, troque o `?v=14` (em todos os HTML e imports) por um número novo para os
navegadores baixarem a versão nova.

## Publicação na Netlify
`run_sync.ps1` já gera tudo no final. Para gerar só o site (sem baixar dados):

```powershell
python scripts/build_netlify.py
```

Isso cria a pasta `Netlify/` com:
- uma cópia de `site/`;
- `data/<liga>/site.json` enxuto: sem decklists completas, standings, tables e IDs da TopDeck,
  com `is_draw`, o comandante de cada deck (`commanders`, para a arte do Scryfall) e o total
  de precons do `Deck_map.csv` (`deck_catalog`).

Para testar localmente (ex.: Live Server na raiz do projeto), abra `Netlify/index.html` ou
`site/index.html`. O `site/` não tem dados próprios: ele usa os de `Netlify/data/`, então rode o
`build_netlify.py` antes se os dados mudaram.

Depois é só arrastar a pasta `Netlify/` em app.netlify.com > seu site > Deploys.
A pasta é gerada e não vai para o Git; rode o script de novo sempre que precisar.

## Publicacao no GitHub Pages
O workflow em `.github/workflows/deploy-pages.yml` roda o mesmo `build_netlify.py --out dist`
e publica só o resultado. Isso evita publicar a chave da API e o cache bruto em `data/raw/`.

## Observações
- `Deck_map.csv`, `player_aliases.json` e `Team_map_2x2.csv` ficam na raiz e são globais.
- `unmapped_decks.csv` inclui: `tid`, `tournament_name`, `start_date`, `player_name`, `deck_url`.
- `Team_map_2x2.csv` normaliza duplas e decks em eventos 2x2.
- Para importar planilha manual 2x2: `python scripts/import_team_map_2x2.py "C:\caminho\planilha.xlsx"`.
- `deck_aliases.json` permite mapear apelidos de deck/comandante para o nome oficial do `Deck_map.csv`.

## Handoff para outra IA
- `docs/AI_HANDOFF.md`: mapeamento completo de estrutura, fluxo e regras.
- `docs/site_data_contract.json`: contrato de dados machine-readable.
- `docs/PROMPT_OUTRA_IA.md`: prompt pronto para copiar/colar em outra IA.
