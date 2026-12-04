# Roteiro da apresentação: Desmatamento e fogo na Amazônia e no Cerrado (Partes 1 e 2)

Tempo total: **15 minutos**, 15 slides. Slides em [`apresentacao.pdf`](apresentacao.pdf).

Cada slide tem quatro partes:

- **No slide:** o que aparece na tela.
- **Explicando de um jeito simples:** a ideia por trás, como se fosse para uma criança. Serve para você entender, não para ler em voz alta.
- **Sugestão de fala:** o que dizer, em tom de conversa. Não precisa decorar: fale com suas palavras.
- **Se perguntarem:** respostas curtas para dúvidas prováveis.

| # | Slide | Tempo | Acumulado |
|---|---|---|---|
| 1 | Capa | 0:30 | 0:30 |
| 2 | O problema e a base | 1:00 | 1:30 |
| 3 | Parte 1 revisada | 0:45 | 2:15 |
| 4 | Regras de limpeza: focos de calor | 1:00 | 3:15 |
| 5 | Regras de limpeza: PRODES, DETER e IBGE | 1:00 | 4:15 |
| 6 | Arquitetura em quatro camadas | 1:15 | 5:30 |
| 7 | Modelo dimensional | 1:00 | 6:30 |
| 8 | Desmatamento caiu 59% | 0:45 | 7:15 |
| 9 | Focos de calor em 2024 | 0:45 | 8:00 |
| 10 | Fogo acompanha o desmatamento | 1:00 | 9:00 |
| 11 | Camada de serviço (nuvem) | 1:15 | 10:15 |
| 12 | Parquet e executores | 1:15 | 11:30 |
| 13 | Nuvem: rede × servidor | 1:00 | 12:30 |
| 14 | Painel ao vivo | 2:00 | 14:30 |
| 15 | Obrigado | 0:15 | 14:45 |

Se o tempo apertar, encurte os slides 4 e 5: mostre a tabela, fale só da linha destacada (−999 e FID) e siga em frente.

---

## 1. Capa (0:30)

**No slide:** título do trabalho, "60,6 milhões de registros do INPE e do IBGE, do HDFS ao painel", seu nome e a data.

**Explicando de um jeito simples:** é a capa do livro. Diz do que vamos falar: as florestas da Amazônia e do Cerrado estão sendo cortadas e queimadas, e usamos muitos dados do governo para entender isso.

**Sugestão de fala:**
> "Bom dia. Vou apresentar o projeto das Partes 1 e 2 sobre desmatamento e fogo na Amazônia e no Cerrado. A pergunta é: onde e quando se perde vegetação nativa nesses dois biomas, e se o fogo acompanha essa perda. Na Parte 2, levei essa base, de mais de 60 milhões de registros, para um ambiente de Big Data: guardei no HDFS, processei com Spark, montei um data warehouse, publiquei em dois bancos na nuvem e fiz um painel."

---

## 2. O problema e a base (1:00)

**No slide:** quatro cartões com as fontes (PRODES 1,1 mi, DETER 0,56 mi, Focos de calor 58,9 mi, IBGE 67 mil) e o total da Bronze: 60.608.604 registros, 4,1 GB, 139 arquivos.

**Explicando de um jeito simples:** usamos quatro "cadernos" diferentes do governo:
- **PRODES:** a "prova final" do ano. Mede, com cuidado, quanto de floresta foi derrubada de agosto a julho. É o número oficial.
- **DETER:** o "alarme". Avisa quase todo dia quando um satélite vê floresta sendo derrubada ou estragada, para os fiscais agirem rápido.
- **Focos de calor:** cada vez que um satélite vê um ponto muito quente no chão, anota. É o caderno mais grosso, com quase 59 milhões de linhas.
- **IBGE:** a "lista de chamada" dos municípios: nome, código, tamanho e quantas pessoas moram lá. Serve para fazer contas justas, como "focos por habitante".

**Sugestão de fala:**
> "Uso quatro fontes públicas. O PRODES é o número oficial anual de desmatamento. O DETER são alertas quase diários, usados na fiscalização. Os focos de calor são detecções de fogo por satélite: é a maior tabela, com quase 59 milhões de linhas, e é ela que leva a base acima dos 50 milhões exigidos. O IBGE dá códigos, áreas e população dos municípios, que usei para calcular taxas. Juntando tudo, a camada Bronze tem 60,6 milhões de registros e 4,1 GB."

**Se perguntarem:**
- *Por que focos de calor, se queimadas é tema de outro aluno?* "O fogo entra só como fonte complementar, para responder se ele acompanha o desmatamento. O foco do trabalho é o desmatamento."
- *Os números das fontes se somam?* "Não. Cada uma mede uma coisa diferente: área oficial anual, alerta rápido e ponto de fogo."

---

## 3. Parte 1 revisada (0:45)

**No slide:** três números: 60,6 mi registros limpos, 21 regras, 0 de diferença entre pandas e Spark. Exemplo: o −999 virou vazio.

**Explicando de um jeito simples:** antes de usar os dados, eles precisam de um "banho". Escrevi uma lista de 21 regras de limpeza. Usei a mesma lista em duas ferramentas diferentes: o **pandas**, que trabalha num computador só, e o **Spark**, que divide o trabalho entre vários "ajudantes". No fim, as duas chegaram exatamente ao mesmo resultado, como dois alunos que fazem a mesma conta de jeitos diferentes e chegam à mesma resposta. Isso prova que a limpeza está certa.

**Sugestão de fala:**
> "Na Parte 1 eu só tinha contado os dados. Na revisão, baixei, explorei e limpei. Escrevi 21 regras de limpeza num único arquivo, usado tanto pelo pandas quanto pelo Spark. Depois comparei os dois resultados: contagens e áreas bateram, com diferença zero. Um exemplo: nos dados de fogo, o valor −999 significa 'sem informação'. Se eu deixasse, ele entraria nas médias e as distorceria, então troquei por vazio. As regras estão nos próximos dois slides."

---

## 4. Regras de limpeza: focos de calor (1:00)

**No slide:** tabela com as regras R01 a R10 (Regra | Problema | O que foi feito). A linha R02 (−999) está destacada.

**Explicando de um jeito simples:** são os "defeitos" que encontrei no caderno de focos e o que fiz com cada um:
- Números com espaço sobrando: o computador acha que é texto, então tirei o espaço.
- −999 e valores impossíveis (chuva negativa, por exemplo): troquei por "não sei", que é o vazio.
- Ponto fora do Brasil ou sem data: joguei fora, porque não dá para usar.
- O mesmo foco anotado duas vezes: deixei só uma.
- Vários satélites veem o mesmo fogo: mantive todos, mas marquei um satélite "oficial" (o AQUA). Para comparar um ano com outro, uso só ele, porque o número de satélites mudou com o tempo. É como medir a altura de uma criança sempre com a mesma régua.
- Foco em fábrica: mantive, mas marquei, porque pode ser calor de forno e não incêndio.

**Sugestão de fala:**
> "Nos focos de calor são 10 regras, a maioria para valores inválidos. A principal é a R02: o −999 é o código do INPE para 'sem informação', e virou vazio. Pontos fora do Brasil e focos sem data saem, porque não entram em nenhuma análise. Liguei cada foco ao código do município do IBGE, corrigindo 12 nomes de municípios que mudaram. E como vários satélites veem o mesmo fogo, marquei o satélite de referência, o AQUA: é o único que permite comparar anos diferentes."

**Se perguntarem:**
- *Por que não apagar os focos repetidos de satélites diferentes?* "Porque cada satélite é uma observação válida. Mantive todos e uso o de referência quando preciso comparar anos."

---

## 5. Regras de limpeza: PRODES, DETER e IBGE (1:00)

**No slide:** tabela com as regras P01 a P05, D01 a D05 e I01. A linha D01 (FID não é único) está destacada.

**Explicando de um jeito simples:**
- No PRODES e no DETER, deixei os nomes iguais (tudo minúsculo, estado sempre em sigla), tirei áreas zeradas e repetições, e guardei o "desenho" das áreas (a geometria) só na camada bruta, porque ocupava 90% do arquivo e não era usado nas contas.
- **O achado mais importante (D01):** o DETER tem um "número de identidade" para cada alerta, o FID. Mas esse número se repete: o mesmo alerta aparece uma vez para cada município que ele toca. Se eu apagasse os repetidos olhando só o FID, jogaria fora 55% dos alertas, mais da metade! Então só considerei repetida a linha em que cinco informações são iguais. É como achar que dois alunos são a mesma pessoa só porque têm o mesmo primeiro nome.
- Os sete tipos de alerta viraram dois grupos: **desmatamento** (a floresta sumiu toda) e **degradação** (a floresta ficou machucada).
- No IBGE faltava a população de 2022 e 2023: usei o Censo para 2022, e para 2023 fiz a média entre 2022 e 2024.

**Sugestão de fala:**
> "No PRODES e no DETER, as regras padronizam nomes, removem áreas zeradas e repetições, e tiram a geometria da Silver, porque ela ocupa 90% do arquivo e as análises são por município ou estado. A geometria continua guardada na Bronze. O destaque é a D01: o FID do DETER não é único. Se eu removesse repetidos por ele, apagaria 55% dos alertas. Por isso uma linha só é considerada repetida se cinco campos forem iguais. No IBGE, completei a população de 2022 com o Censo e a de 2023 por interpolação."

**Se perguntarem:**
- *O que é interpolação?* "É estimar um valor no meio de dois conhecidos. Para 2023, usei o ponto entre 2022 e 2024."

---

## 6. Arquitetura em quatro camadas (1:15)

**No slide:** quatro caixas com setas: Bronze (dados brutos, 4,1 GB) → Silver (dados limpos, 1,2 GB) → Gold (tabelas prontas para análise, 40 MB) → Serviço (Supabase e MongoDB). Embaixo: "Tudo roda num cluster Hadoop + Spark, montado com Docker no meu computador".

**Explicando de um jeito simples:** pense em fazer uma salada de frutas:
- **Bronze:** as frutas como chegaram da feira, ainda sujas. Nunca mexemos nelas, para poder recomeçar se der errado.
- **Silver:** as frutas lavadas, descascadas e separadas. São os dados limpos.
- **Gold:** a salada pronta, cortada do jeito certo para comer. São tabelas já resumidas e organizadas para responder perguntas. Repare que fica bem menor: de 1,2 GB para 40 MB.
- **Serviço:** a salada servida na mesa: copiada para bancos na internet, de onde o painel lê.

E quem faz o trabalho? O **Hadoop (HDFS)** é um "armário" que guarda os arquivos divididos em pedaços, em mais de uma gaveta, com cópia de segurança. O **Spark** é uma equipe de ajudantes que processa os pedaços ao mesmo tempo. O **Docker** é o jeito de montar várias "máquinas de mentira" dentro do meu computador, como se fossem um cluster de verdade.

**Sugestão de fala:**
> "A arquitetura segue o modelo medalhão. Na Bronze ficam os arquivos originais, sem alteração: 4,1 GB. A Silver é o resultado da limpeza, em Parquet, particionado por ano: 1,2 GB. A Gold é o data warehouse, com as tabelas prontas para análise, e tem só 40 MB. É essa Gold que vai para a camada de serviço, nos bancos em nuvem. Tudo roda num cluster Hadoop com Spark montado em Docker Compose: um NameNode, dois workers com DataNode e NodeManager, e o Spark rodando no YARN."

**Se perguntarem:**
- *Quantos nós e qual configuração?* "Dois workers, cada um com 6 vcores e 8 GiB no YARN, replicação 2 no HDFS, Hadoop 3.4.2 e Spark 3.5.10."
- *Por que o data warehouse na Gold e não sobre a Silver?* "Porque a Gold é 30 vezes menor e já está no formato das consultas. É isso que permite caber nos planos gratuitos da nuvem."
- *Teve algum problema?* "Sim: com o disco do computador em 93%, o YARN marcou os nós como 'unhealthy' e parou de aceitar jobs. Ajustei o limite do health checker."

---

## 7. Modelo dimensional (1:00)

**No slide:** três cartões com as tabelas de fatos (Focos de calor, Alertas DETER, Desmatamento PRODES) e, embaixo, as dimensões em comum: tempo, município, estado, bioma, satélite, classe do alerta, faixa de área.

**Explicando de um jeito simples:** imagine um diário de ocorrências.
- As **tabelas de fatos** são as anotações do que aconteceu, com números: "tantos focos", "tantos km² de alerta", "tantos km² desmatados".
- As **dimensões** são as perguntas que descrevem cada anotação: **quando** (tempo), **onde** (município, estado, bioma) e **como** (satélite, tipo de alerta, tamanho da área).

Como as três tabelas de fatos usam as mesmas dimensões, dá para colocar fogo e desmatamento lado a lado, no mesmo lugar e no mesmo mês. Esse desenho, com várias tabelas de fatos dividindo as dimensões, se chama **constelação de fatos** (várias "estrelas" juntas).

**Sugestão de fala:**
> "A Gold é organizada em modelo dimensional. Tenho três tabelas de fatos: focos de calor, alertas do DETER e desmatamento do PRODES. Elas compartilham as mesmas dimensões, como tempo, município, estado e bioma, e isso permite cruzar fogo com desmatamento. Como são três estrelas que dividem dimensões, o modelo é uma constelação de fatos. O PRODES é o único que fica por estado e por ano, porque esse dado não vem por município. Em cima desse modelo escrevi 10 consultas SQL que respondem às perguntas do projeto."

**Se perguntarem:**
- *O que é chave substituta?* "Um número de identificação criado por mim para cada linha da dimensão, em vez de usar o código original. Deixa as junções mais simples e estáveis."
- *O que é grão (granularidade)?* "É o nível de detalhe de cada linha. Nos focos, por exemplo, uma linha é um mês, num município, num bioma, para um satélite."
- *E os focos sem município identificado?* "Vão para um município especial, o −1, para os totais continuarem fechando."

---

## 8. Na Amazônia, o desmatamento caiu 59% desde o pico de 2022 (0:45)

**No slide:** gráfico de linhas com a área desmatada por ano (PRODES), de 2016 a 2025. Amazônia em azul, Cerrado em laranja.

**Explicando de um jeito simples:** a linha azul mostra quanto de floresta foi derrubada na Amazônia a cada ano. Ela sobe até 2022 (o pior ano) e depois desce bastante. Em 2025, foi menos da metade de 2022. No Cerrado, em laranja, o pior ano foi 2023, e depois também caiu, mas menos.

**Sugestão de fala:**
> "Primeiro resultado. Na Amazônia, a área desmatada subiu até 12.471 km² em 2022 e caiu para 5.110 em 2025: uma queda de 59%. No Cerrado, o pico veio um ano depois, 11 mil km² em 2023, e a queda até 2025 foi de 34%. O desmatamento também tem estação: 62% da área de alertas do DETER acontece entre maio e setembro, na época seca."

---

## 9. 2024 teve o maior número de focos na Amazônia desde 2007 (0:45)

**No slide:** gráfico com os focos de calor por ano, de 1998 a 2025, só com o satélite de referência.

**Explicando de um jeito simples:** contamos quantos pontos de fogo o satélite "oficial" viu a cada ano. No começo dos anos 2000 eram muitos. Depois baixou. Mas em 2024, ano de uma seca muito forte, subiu de novo e chegou ao maior valor desde 2007. Em 2025 caiu bastante.

**Sugestão de fala:**
> "Nesta série, uso só o satélite de referência, porque o número de satélites mudou com os anos e a soma de todos não é comparável. Na Amazônia, entre 2002 e 2007 eram de 144 a 219 mil focos por ano. Na década de 2010, ficou entre 58 e 135 mil. Em 2024, com a seca extrema, voltou a 140 mil, o maior valor desde 2007. Em 2025 caiu para 43 mil."

---

## 10. O fogo acompanha o desmatamento onde a fronteira agrícola avança (1:00)

**No slide:** mapa em grade dos estados com focos por 100 mil habitantes em 2024 e, ao lado, a correlação entre focos e alertas de desmatamento por região (0,77 no Norte, chegando a 0,01 no Sul).

**Explicando de um jeito simples:**
- **O mapa:** cada quadradinho é um estado. Quanto mais escuro, mais fogo por pessoa. Usei quadradinhos do mesmo tamanho para os estados pequenos não sumirem. Mato Grosso, Tocantins e Acre são os mais escuros.
- **A correlação** é um número que diz se duas coisas "andam juntas". Vai de 0 (nada a ver) a 1 (andam sempre juntas). No Norte deu 0,77: onde tem muito desmatamento, quase sempre tem muito fogo também. No Sul deu 0,01: não tem relação nenhuma.
- **Cuidado:** andar junto não quer dizer que uma coisa causa a outra. Quando chove, as pessoas abrem guarda-chuva, mas o guarda-chuva não causa a chuva. Parte do fogo é limpeza de pasto que já existia.

**Sugestão de fala:**
> "Aqui cruzo fogo e desmatamento. O mapa mostra focos por 100 mil habitantes em 2024, num cartograma em grade, para os estados pequenos não sumirem. Mato Grosso, Tocantins e Acre passam de 980 focos por 100 mil habitantes. Ao lado, a correlação entre focos e área de alertas de desmatamento, no mesmo município e no mesmo ano: é forte no Norte, 0,77, e praticamente zero no Sul. Ou seja, o fogo acompanha o desmatamento onde a fronteira agrícola avança. Mas correlação não é causa: parte do fogo é manejo de pasto que já estava aberto."

---

## 11. A Gold foi copiada para dois bancos na nuvem, e os resultados bateram (1:15)

**No slide:** três cartões (Spark SQL, Supabase, MongoDB Atlas) com o que cada um é, tamanho, tempo de carga e problema principal. Embaixo: "10 de 10 consultas deram o mesmo resultado nos três. Para servir estes dados, o Supabase foi a melhor escolha".

**Explicando de um jeito simples:** a salada pronta (a Gold) foi copiada para dois "restaurantes" na internet, para o painel poder pegar os dados sem precisar do meu computador ligado com o cluster.
- **Spark SQL:** é a "cozinha" onde a Gold nasce. Serve como gabarito para conferir os outros.
- **Supabase (PostgreSQL):** guarda os dados em **tabelas**, como planilhas ligadas entre si. Como a Gold já é feita de tabelas, foi só copiar, e as 10 perguntas em SQL funcionaram quase sem mudança.
- **MongoDB Atlas:** guarda os dados em **documentos**, como fichas, em que cada ficha já tem tudo dentro (quando, onde, quanto). Precisei reescrever as 10 perguntas na "língua" dele. Na primeira tentativa, os dados não couberam no espaço grátis (512 MB) e tive que enxugar as fichas.
- **O mais importante:** as 10 perguntas deram exatamente a mesma resposta nos três. Isso mostra que a cópia está certa.

**Sugestão de fala:**
> "Depois de pronta, a Gold foi copiada para dois bancos na nuvem. Pelo limite dos planos gratuitos, copiei um recorte de 2016 a 2025, só Amazônia e Cerrado, o mesmo nos dois bancos. O Supabase é um PostgreSQL: recebeu as mesmas tabelas da Gold, e as 10 consultas SQL rodaram quase sem mudança; a maior tabela carregou em 3,3 segundos. O MongoDB guarda documentos: cada registro já leva junto o tempo, o município e o bioma. Por isso precisei reescrever as 10 consultas como pipelines de agregação, e a carga levou 68 segundos. Na primeira carga passei do limite de 512 MB do plano gratuito e o Atlas bloqueou as escritas; enxuguei os documentos e registrei essa falha como resultado. O principal: as 10 consultas deram o mesmo resultado nos três. Como os dados são tabelas e o modelo é em estrela, o PostgreSQL foi o mais simples e rápido para servir."

**Se perguntarem:**
- *O que você embutiu no MongoDB?* "As dimensões, porque são pequenas e sempre lidas junto com o fato."
- *Quando o MongoDB seria melhor?* "Para dados sem formato fixo, como os polígonos com geometria."
- *E as funções que o MongoDB não tem?* "O LAG virou `$setWindowFields`, e a correlação (CORR) virou a fórmula de Pearson com somas."
- *Como o painel acessa os bancos?* "Com um usuário somente leitura, e as credenciais ficam em `st.secrets`, fora do repositório."

---

## 12. Parquet particionado lê 28× mais rápido; 6 executores dão 4,8× (1:15)

**No slide:** dois gráficos. À esquerda, tamanho e tempo de leitura em CSV, Parquet e Parquet particionado. À direita, o ganho de velocidade com 1, 2, 4 e 6 executores.

**Explicando de um jeito simples:**
- **CSV × Parquet:** o CSV é como um caderno escrito à mão, linha por linha. O Parquet é como um fichário organizado por coluna e "espremido" (comprimido). Ocupa quase 5 vezes menos espaço.
- **Particionado por ano:** é guardar cada ano numa gaveta separada. Se eu quero só 2024, abro só a gaveta de 2024 e não as 28 gavetas. Por isso fica 28 vezes mais rápido.
- **Executores:** são os ajudantes do Spark. Com 6 ajudantes, o trabalho ficou 4,8 vezes mais rápido, e não 6 vezes, porque todos dividem a mesma "cozinha" (o meu computador) e uma parte do trabalho só pode ser feita por um de cada vez.

**Sugestão de fala:**
> "Nos testes de desempenho, sigo o protocolo: uma execução de aquecimento e cinco medições, reportando a mediana. No experimento E3, o Parquet ocupa 4,8 vezes menos que o CSV e, particionado por ano, a consulta lê só a pasta do ano pedido e pula as outras 27: ficou 28 vezes mais rápida. No E2, aumentando os executores, o ganho é quase linear até 4 e chega a 4,8 vezes com 6. Não chega a 6 porque os executores dividem a mesma máquina e uma parte do trabalho é sequencial, como prevê a lei de Amdahl."

**Se perguntarem:**
- *Que outros testes você fez?* "O broadcast join foi 4,3 vezes mais rápido que o sort-merge, e o Spark foi 2,6 vezes mais rápido que o pandas com 11,6 milhões de linhas."
- *O que é broadcast join?* "Quando uma tabela é pequena, o Spark manda uma cópia dela para cada ajudante, em vez de embaralhar as duas tabelas. É mais rápido."
- *Fez todos os experimentos E1 a E12?* "Executei sete e declarei no relatório como interpretei cada um; os outros ficaram como trabalho futuro."

---

## 13. Na nuvem, o tempo é dominado pela rede; no servidor, o PostgreSQL é 2,5× mais rápido (1:00)

**No slide:** gráfico com o tempo das 10 consultas nos três motores e, ao lado, três números: 157 ms de latência de rede até os EUA, 20 × 51 ms de tempo de servidor (PostgreSQL × MongoDB) e 3,3 × 68 s de carga.

**Explicando de um jeito simples:** quando o painel pergunta algo ao banco na nuvem, a pergunta viaja até os Estados Unidos e a resposta volta. Essa viagem leva cerca de 157 milésimos de segundo, e é a maior parte do tempo. O banco "pensando" leva bem menos. Medindo só o tempo de pensar, o PostgreSQL foi mais rápido que o MongoDB: 20 contra 51 milésimos de segundo. É como pedir uma pizza: quase todo o tempo é a entrega, não o forno.

**Sugestão de fala:**
> "Medido no meu computador, tudo fica entre 0,1 e 0,6 segundo, e nas consultas leves quase todo esse tempo é rede: a latência até os servidores nos Estados Unidos é de 157 milissegundos. Para comparar só o processamento, usei o tempo do servidor, com EXPLAIN ANALYZE no PostgreSQL e executionStats no MongoDB. A mediana foi 20 milissegundos contra 51, ou seja, o PostgreSQL foi cerca de 2,5 vezes mais rápido. E na carga, o COPY do PostgreSQL foi 20 vezes mais rápido que o insert_many do MongoDB."

---

## 14. Painel Streamlit: demonstração ao vivo (2:00)

**No slide:** duas capturas do painel (visão geral e análises), que servem de reserva se a internet ou o Ngrok falharem.

**Explicando de um jeito simples:** o painel é um site onde qualquer pessoa pode "brincar" com os dados: escolher anos, biomas e estados e ver os gráficos mudarem. Dá para escolher de qual banco os dados vêm (Supabase ou MongoDB), e os números são iguais nos dois. O painel também mostra quanto tempo cada pergunta levou.

**Roteiro da demonstração (nesta ordem):**
1. Abrir o link do Ngrok. Mostrar a **Visão geral**, com os indicadores e os gráficos.
2. Na barra lateral, trocar a **Fonte dos dados** de Supabase para MongoDB e mostrar que os números continuam iguais.
3. Mudar um **filtro** (por exemplo, o período, ou deixar só o bioma Amazônia) e mostrar que os números mudam.
4. Mostrar no rodapé o **tempo de resposta** e a fonte usada.
5. Abrir a página **Análises** (mapa e ranking de municípios) e, se sobrar tempo, a página **Desempenho**.

**Sugestão de fala:**
> "Agora o painel, ao vivo. Na barra lateral escolho a fonte dos dados: Supabase ou MongoDB. Vou trocar... e os números continuam os mesmos. Os filtros de período, bioma e estado são aplicados dentro do banco, no WHERE do PostgreSQL e no $match do MongoDB, e não depois de trazer tudo. No rodapé aparece o tempo de resposta de cada consulta e a fonte usada. Os resultados ficam em cache por 10 minutos, e o painel acessa os bancos com um usuário somente leitura."

**Se der problema:** fale "Vou mostrar pelas capturas" e explique usando as imagens do slide. Não perca mais de 30 segundos tentando consertar.

---

## 15. Obrigado (0:15)

**No slide:** "Obrigado! Perguntas?".

**Sugestão de fala:**
> "Para resumir: processar com Spark no HDFS e servir com PostgreSQL foi a melhor combinação para esta base. Obrigado pela atenção, fico à disposição para perguntas."

---

## Perguntas prováveis da banca

| Pergunta | Resposta curta |
|---|---|
| Para esta base, vale a pena usar processamento distribuído? | Vale. Com 58,9 milhões de linhas de focos, o pandas não dá conta, e mesmo numa máquina só o Spark usa todos os núcleos. O custo é operacional: memória, disco e manter o cluster funcionando. |
| Relacional ou documentos? | Relacional. Os dados são tabelas e o modelo é em estrela: o PostgreSQL rodou o SQL quase sem mudança, carregou 20 vezes mais rápido e coube no plano gratuito. |
| Por que um recorte na nuvem? | Os planos gratuitos têm limite (512 MB no MongoDB, 500 MB no Supabase). Usei 2016–2025, só Amazônia e Cerrado, o mesmo recorte nos dois bancos. |
| Quais as limitações? | O cluster roda numa máquina só (a replicação não protege de falha física e o speedup tem teto), os planos gratuitos limitaram o MongoDB, o painel depende do meu computador (Ngrok) e alguns experimentos ficaram de fora. |
| Próximos passos? | Cluster em várias máquinas, usar as geometrias (GeoParquet, PostGIS), carga incremental do DETER e publicar o painel no Streamlit Community Cloud. |
| Como garantiu que os números estão certos? | Em duas conferências: a Silver do Spark bateu com a referência em pandas (diferença zero), e as 10 consultas deram o mesmo resultado no Spark, no Supabase e no MongoDB. |

## Glossário rápido

| Termo | Em uma frase |
|---|---|
| HDFS | O "armário" do Hadoop: guarda arquivos grandes divididos em blocos, com cópias em mais de um nó. |
| YARN | O "gerente" do cluster: decide quanta memória e CPU cada tarefa recebe. |
| Spark | Ferramenta que processa dados em paralelo, dividindo o trabalho entre executores. |
| Executor | Um "ajudante" do Spark que processa uma parte dos dados. |
| Parquet | Formato de arquivo organizado por colunas e comprimido: menor e mais rápido de ler que CSV. |
| Partição | Separar os dados em pastas (aqui, por ano) para ler só o que precisa. |
| Medalhão | Organização em camadas: Bronze (bruto), Silver (limpo), Gold (pronto para análise). |
| Data warehouse | Banco organizado para responder perguntas de análise, com fatos e dimensões. |
| Fato / dimensão | Fato é o número que aconteceu; dimensão é o quando, onde e como. |
| Speedup | Quantas vezes ficou mais rápido em comparação com 1 executor. |
| Latência | O tempo de "viagem" de uma pergunta pela internet, ida e volta. |
| Pipeline de agregação | A forma do MongoDB de fazer o que o SQL faz com GROUP BY, WHERE etc. |
| Ngrok | Ferramenta que cria um link público para um site que está rodando no meu computador. |

## Preparação

**Na véspera (feito em 03/12):**
- [x] Supabase e MongoDB testados e respondendo (o Supabase gratuito pausa após 7 dias sem uso).
- [x] Slides finais em `apresentacao/apresentacao.pdf`, com capturas do painel como reserva.

**No dia, antes de apresentar:**
- [ ] No computador de casa (é ele que roda o painel), subir o painel: `streamlit run app/streamlit_app.py --server.headless true --server.port 8501`
- [ ] Em outro terminal: `ngrok http 8501`. O link é sempre o mesmo (domínio fixo da conta gratuita do ngrok).
- [ ] Na primeira visita pelo navegador, o ngrok mostra uma página de aviso: clique em **Visit Site**. Faça isso antes de começar, não na frente da banca.
- [ ] Abrir o painel uma vez, trocar a fonte para MongoDB e voltar para Supabase, para "aquecer" o cache.
- [ ] Deixar abertos: os slides (link ou PDF) e o painel em outra aba.
- [ ] Ter o PDF dos slides num pendrive ou e-mail, caso o computador da sala seja outro.
