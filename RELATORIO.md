# Relatório — datalake de tracking da DadosPro

**Aluno:** Bernardo Weber da Silva
**Repositório:** https://github.com/Webersz/Trabalho-final-Raposo
**Dados:** landing gerada com `gerador/gerar_eventos.py` (seed 42, 6.000 visitantes, 01/09/2026 a 14/09/2026).
**Pipeline:** [`pipeline/`](pipeline/) — Bronze, Silver, 5 Golds e exportação. Evidências (prints e CSVs do Athena) nos [ZIPs](zips/).

## Visão geral dos números

| Camada | Número |
| --- | --- |
| Landing → Bronze | 64.372 linhas (1.381 arquivos) |
| Duplicatas descartadas (R5) | 656 |
| Eventos únicos | 63.716 |
| Rejeitados (R7) | 1.903 |
| Válidos na Silver | 61.813 |
| Sessões (R8) | 8.793 |
| Linhas em `silver/itens` (R10) | 24.427 |
| Receita bruta / reembolsada / líquida | R$ 338.523,10 / R$ 28.608,50 / R$ 309.914,60 |
| Pedidos / ticket médio | 573 / R$ 590,79 |

---

## 1. Funil — em que etapa se perde mais gente?

Fonte: `gold.funil_compra` (linhas `plano = (todos)` e `canal = (todos)`).

| Etapa | Sessões | Conv. etapa anterior | Conv. sobre o topo |
| --- | ---: | ---: | ---: |
| view_item_list | 5.258 | — | 100% |
| select_item | 1.719 | **32,7%** | 32,7% |
| add_to_cart | 1.291 | 75,1% | 24,6% |
| view_cart | 1.255 | 97,2% | 23,9% |
| begin_checkout | 912 | 72,7% | 17,3% |
| add_payment_info | 684 | 75,0% | 13,0% |
| purchase | 573 | 83,8% | **10,9%** |

**A maior perda está logo no início: de cada 100 sessões que viram a tabela de planos, só 33 escolhem um plano.** Depois disso o funil é relativamente saudável (de 4 sessões que escolhem um plano, 3 põem no carrinho). A segunda perda é entre `view_cart` e `begin_checkout` (27%), e a terceira entre `begin_checkout` e `add_payment_info` (25%). O detalhe do plano (`view_item`) é opcional: 57,3% das sessões que escolheram um plano abriram o detalhe.

**Por canal** (soma dos planos): conversão `view_item_list → purchase`

| Canal | Viram planos | Compraram | Conversão |
| --- | ---: | ---: | ---: |
| newsletter / email | 335 | 74 | **22,1%** |
| google / cpc | 1.554 | 221 | 14,2% |
| direct / (none) | 1.008 | 112 | 11,1% |
| google / organic | 1.090 | 101 | 9,3% |
| instagram / paid_social | 1.271 | 65 | **5,1%** |

No Instagram pago o abandono acontece na escolha do plano: só 17,5% das sessões que viram os planos escolhem um (223 de 1.271), contra 57% na newsletter (192 de 335).

**Por plano** (plano do primeiro `select_item` da sessão): Pro 803 escolhas → 264 compras (32,9%); Básico 595 → 195 (32,8%); Premium 321 → 103 (32,1%). A conversão é parecida entre planos: o problema não é preço de um plano específico, é a decisão de escolher.

**Funil de lead** (`gold.funil_lead`, total): 8.382 sessões com `page_view` da landing → 5.892 com scroll ≥ 50% (70,3%) → 522 leads (8,9% de quem rolou; 6,2% do topo). A newsletter converte pior em lead (3,8%), o que é coerente: quem vem de e-mail já é lead.

**Recomendação:** (1) atacar a etapa de escolha do plano: tornar a tabela de planos mais comparativa, destacar o Pro (que concentra 47% das escolhas) e testar um CTA mais visível dentro da tabela; (2) revisar o orçamento de Instagram pago, que traz 24% das sessões que viram planos mas só 11% das compras; (3) investir em newsletter, que converte 4 vezes mais.

---

## 2. Engajamento — o vídeo é visto até o fim? O que se procura no FAQ e não se acha?

Fonte: `gold.retencao_video`, `gold.buscas_faq`, `gold.mapa_calor_rolagem`, `gold.saidas_downloads`.

**Vídeo (VSL):** 2.890 sessões deram play.

| Marco | Sessões | % |
| --- | ---: | ---: |
| 10% | 2.626 | 90,9% |
| 25% | 2.138 | 74,0% |
| 50% | 1.474 | 51,0% |
| 75% | 1.105 | 38,2% |
| 100% | 877 | **30,4%** |

Só 30,4% chegam ao fim. A queda mais forte está entre 10% e 25% (−17 p.p.) e entre 50% e 75% (−13 p.p.): a abertura retém bem, mas metade vai embora no meio do vídeo. Só 34,5% das sessões da landing clicam no play (`btn-play`, 2.890 de 8.382).

**FAQ:** 10 termos buscados. Cinco **nunca têm resposta** (100% sem resultado): `estagio` (44 buscas), `presencial` (33), `bolsa` (32), `power bi` (28) e `linux` (24), 161 buscas ao todo, 53% das 303 buscas. Os demais (`acesso`, `parcelar`, `certificado`, `reembolso`, `apostila`) têm resposta.

**Rolagem da landing:** 87,8% passam de 25%, 69,5% de 50%, 50,3% de 75% e 26,0% chegam a 90%.

**Saídas e downloads:** 335 downloads da ementa (4,0% das sessões da landing) e 366 saídas para redes sociais: Instagram 102, LinkedIn 92, WhatsApp 87, YouTube 85.

**Recomendação:** (1) encurtar ou reeditar o vídeo e colocar um CTA de planos por volta dos 50%, onde metade do público sai; (2) criar respostas no FAQ para estágio, presencial, bolsa, Power BI e Linux: são dúvidas de elegibilidade e conteúdo que podem estar barrando a decisão de compra; (3) o WhatsApp tem 87 saídas, o que sugere demanda por atendimento humano.

---

## 3. Receita e aquisição — quanto entrou de fato e qual canal traz cliente que não desiste?

Fonte: `gold.receita_diaria`, `gold.taxa_reembolso`, `gold.adesao_order_bump`, `gold.lead_para_compra`.

**Receita:** bruta R$ 338.523,10, reembolsada R$ 28.608,50 (8,4%), **líquida R$ 309.914,60**, em 573 pedidos (ticket médio R$ 590,79). O reembolso é o de 48 pedidos (**taxa de reembolso de 8,4%**).

| Canal | Pedidos | Receita bruta | Reembolsada | **Líquida** | Taxa de reembolso |
| --- | ---: | ---: | ---: | ---: | ---: |
| google / cpc | 221 | 130.366,20 | 10.735,05 | **119.631,15** | 9,1% |
| direct / (none) | 112 | 63.417,20 | 1.273,95 | 62.143,25 | 1,8% |
| google / organic | 101 | 59.877,85 | 5.090,15 | 54.787,70 | 8,9% |
| newsletter / email | 74 | 46.979,80 | 1.564,15 | 45.415,65 | **2,7%** |
| instagram / paid_social | 65 | 37.882,05 | 9.945,20 | **27.936,85** | **23,1%** |

**O Instagram pago é o canal que mais desiste:** 23,1% dos pedidos são reembolsados (26% da receita bruta do canal), contra menos de 3% em direto e newsletter. No Plano Premium vindo do Instagram, 6 de 15 pedidos foram reembolsados (40%). Direto e newsletter são os canais de cliente que fica.

**Por plano (receita líquida):** Pro R$ 145.795,65 (260 pedidos), Premium R$ 108.812,75 (120) e Básico R$ 55.306,20 (193). O Premium é 21% dos pedidos e 35% da receita.

**Order bump:** 15,7% das compras (90 de 573) levaram a Mentoria em grupo; a adesão é parecida nos três planos (15,0% a 16,5%). Cada bump vale R$ 147.

**Lead → compra:** 522 leads, 40 compraram depois (7,7%); mediana de **4,6 dias** entre lead e compra. Por canal do lead: google/cpc 9,7% (mediana 3,5 dias), direct 8,5%, google/organic 6,8% (1,9 dia), newsletter 7,1% (só 14 leads), instagram 5,3% (6,1 dias).

**Recomendação:** o Google cpc é o motor de receita (39% da líquida) e converte bem; o Instagram pago entrega pouco (9% da receita líquida com 24% das sessões que veem os planos) e devolve quase um quarto do que vende. Antes de cortar, vale revisar a promessa do anúncio (a taxa de reembolso alta sugere expectativa errada) e a oferta de Premium para esse público. Como o lead leva em média cerca de 5 dias para comprar, uma sequência de e-mails nesse intervalo, com o bump de mentoria, atacaria os dois pontos (conversão de lead e ticket).

---

## 4. Previsão — quais sessões estão perto de comprar e que perfis de visitante existem?

Fonte: `gold.propensao_sessao`, `gold.metricas_modelo`, `gold.segmentos_visitantes`, `gold.segmentos_perfil`.

**Modelo de propensão:** `RandomForestClassifier` (200 árvores, profundidade 6, classe positiva ponderada), treino/validação/teste de 60/20/20 por hash do `session_id`. O limiar (0,85) foi escolhido no conjunto de **validação** (máximo F1); o teste só mediu.

| Métrica (conjunto de teste: 1.788 sessões, 97 compradoras) | Valor |
| --- | ---: |
| AUC | **0,947** |
| F1 (classe positiva) | 0,486 |
| Precisão | 0,348 |
| Recall | 0,804 |
| Acurácia | 0,908 |

O modelo acha 80% das sessões que vão comprar, mas com precisão de 35%: de cada 3 sessões apontadas, 1 compra. É adequado para priorizar uma ação barata (um pop-up, um cupom), não para uma ação cara.

**Sem vazamento de informação:** as features só usam eventos da landing (`page_location` = `/`) com `event_ts` **anterior** ao primeiro `add_to_cart` da sessão, e excluem explicitamente `add_to_cart`, `remove_from_cart`, `view_cart`, `begin_checkout`, `add_shipping_info`, `add_payment_info`, `purchase`, `refund`, `login` e `sign_up`. As 16 features estão em `metricas_modelo.features` (rolagem, vídeo, planos vistos, plano selecionado, detalhe aberto, buscas, downloads, cliques, lead, duração, canal, dispositivo). O AUC alto vem de o comportamento pré-carrinho já separar bem quem pretende comprar (quem escolhe um plano e abre o detalhe quase sempre compra), não de dado do checkout.

**Segmentos:** K-Means sobre 5.994 visitantes, K = 6 escolhido pela silhueta (0,59; K = 2 deu 0,25).

| Seg. | Visitantes | Sessões/visitante | Scroll máx. | Vídeo máx. | Lead | Compras | Perfil |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 0 | 2.093 (34,9%) | 1,3 | 80 | 6 | 0% | 0 | leem a página, ignoram o vídeo |
| 3 | 1.603 (26,7%) | 1,1 | 23 | 3 | 0% | 0 | **rebote**: rolam pouco, saem |
| 4 | 902 (15,0%) | 1,4 | 68 | 86 | 0% | 0 | assistem ao vídeo quase inteiro, não compram |
| 5 | 571 (9,5%) | 2,0 | 71 | 25 | 7% | **1,0** | **compradores** (12 eventos/sessão) |
| 2 | 482 (8,0%) | 1,7 | 78 | 27 | **100%** | 0 | **leads** que ainda não compraram |
| 1 | 343 (5,7%) | 3,3 | 80 | 44 | 0% | 0,006 | **recorrentes** (3,3 sessões), quase sem compra |

**Recomendação:** (1) o segmento 4 (902 visitantes) assiste ao vídeo e não compra: é o público mais quente fora dos compradores e o melhor alvo de remarketing; (2) o segmento 2 (482 leads sem compra) deve entrar na sequência de e-mails do item 3; (3) o segmento 1 volta 3 vezes sem comprar: oferecer uma condição (cupom Pix, garantia em destaque) no retorno; (4) usar `propensao_sessao` para acionar um incentivo na sessão quando a probabilidade passar de 0,85.

---

## Qualidade do dado

**Duplicatas descartadas:** 656 eventos (64.372 → 63.716), todos reenvios de lote com o mesmo `event_id` (scroll 224, page_view 132, video_progress 81, view_item_list 46 e demais). Ficou a primeira cópia ingerida.

**Rejeitados:** 1.903 eventos (3,0% dos únicos), um motivo por linha, em `silver/eventos_rejeitados`:

| Motivo | Eventos |
| --- | ---: |
| timestamp ausente ou futuro | 948 (272 nulos + 676 com data 10 anos à frente) |
| valor monetário inválido | 349 (272 negativos + 77 em USD) |
| marco fora do padrão | 272 (`scroll` com 33%) |
| evento fora do catálogo | 271 (`add_to_wishlist`) |
| reembolso sem compra | 32 |
| transação sem id | 31 |

Os totais batem com os defeitos injetados pelo gerador (ts_nulo 272 + ts_futuro 676; valor_negativo 272 + moeda_usd 77; scroll_33 272; evento_fora_catalogo 271; purchase_sem_id 31).

**Alguma regra rejeitou dado legítimo?** Sim, de forma indireta. Dos 32 "reembolsos sem compra", 31 são os reembolsos órfãos injetados, mas **1 é um reembolso real** cuja compra foi rejeitada por outra regra (compra sem id, valor negativo ou em USD): o reembolso perdeu a compra a que se referia. Do mesmo modo, parte dos 31 + 349 eventos com defeito de id ou de valor eram compras reais; ao rejeitá-las a receita fica **subestimada** (573 pedidos válidos contra cerca de 604 compras emitidas) e o funil perde algumas sessões de compra. Isso é aceitável porque a regra protege a receita de valores impossíveis, mas o número de receita deve ser lido como piso. Uma melhoria possível é recuperar essas compras por `transaction_id`/itens, o que o enunciado não pede.

**Armadilhas encontradas e como foram tratadas:**

1. **Reenvio de lote (duplicatas):** deduplicação por `event_id` antes de qualquer contagem; sem isso scroll, page_view e outros eventos ficariam inflados em 1%.
2. **`session_hint` não confiável:** muda a cada recarga. As sessões foram recalculadas por `user_pseudo_id` com corte em pausa maior que 30 minutos (window function `lag`): 8.793 sessões.
3. **Timestamps futuros e nulos:** `event_ts` convertido com `try_cast` (o modo ANSI do Spark 4 daria erro com valor ruim) e comparado ao instante de ingestão (`_ingested_at` da Bronze); 948 eventos rejeitados.
4. **Reembolso órfão e `value` sem frete/com desconto Pix:** o reembolso só vale se existir compra válida com o mesmo `transaction_id`, e a receita usa o `value` do `purchase` (sem frete, já com desconto), nunca o `value` de `view_cart`/`add_payment_info`, que é o valor de tabela.
5. **Dia de coleta ≠ dia do evento:** a partição da Bronze/Silver é o dia de coleta (caminho da landing), mas `receita_diaria` usa a data do `event_ts` em UTC, como pede a seção 5.4.
6. **Identity stitching:** 8.605 eventos anônimos ganharam `user_id` por terem o mesmo `user_pseudo_id` de um `login`/`sign_up` (inclusive os anteriores ao login). Nenhum `user_pseudo_id` aparece com mais de um `user_id`.
7. **Vazamento de informação no modelo:** o carrinho em diante, `login`, `sign_up` e `refund` foram excluídos das features, e só entram eventos da landing antes do primeiro `add_to_cart`.
8. **Troca de plano:** o plano da sessão (primeiro `select_item`) pode diferir do plano comprado (item de categoria `plano` do `purchase`). Por isso o funil por plano soma 195 + 264 + 103 compras + 11 sem plano selecionado = 573, enquanto a receita por plano (plano comprado) é 193 / 260 / 120.
9. **Compra em sessão de checkout:** 11 compras aconteceram em sessões sem `select_item` (plano `(nenhum)`): provavelmente o visitante voltou ao checkout depois de mais de 30 minutos, o que abre uma sessão nova sem passar pela escolha do plano.

## Limitações

- O ambiente de execução foi simulado: as telas e os jobs rodaram no explorador local, com `moto` emulando o S3 no lugar do `floci` (não havia Docker). O código do pipeline usa só Spark e `s3a://`.
- O modelo foi avaliado em um único corte treino/teste (97 compradoras no teste); o AUC tem margem de erro de alguns pontos percentuais.
- O script de sequência `executar_tudo.py --recomecar` foi testado de ponta a ponta: apagou bronze, silver e gold e rodou os 8 jobs com sucesso em 689 s (Bronze 134 s, Silver 277 s, Golds 45–80 s, exportação 11 s). Os números ficaram idênticos aos desta análise (64.372 na Bronze, 61.813 válidos, 1.903 rejeitados, 8.793 sessões, receita bruta R$ 338.523,10, AUC 0,947).
