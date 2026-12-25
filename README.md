# Session Window Event Aggregator

Agrupa eventos de um fluxo em sessoes por chave (ex: usuario), onde uma
sessao e uma sequencia de eventos sem um intervalo de inatividade maior
que o configurado entre eventos consecutivos — a tecnica de janela de
sessao usada em processamento de stream (Spark, Flink) para analisar
comportamento de usuario sem depender de janelas de tamanho fixo que
cortariam uma sessao real ao meio.

## Funcionalidades

- `add_event(key, timestamp)`: processa um evento, estendendo a sessao
  aberta da chave ou fechando-a e abrindo uma nova se o intervalo de
  inatividade (`gap_seconds`) foi excedido; retorna a sessao fechada,
  se houve alguma, ou `None`.
- `flush_all()`: fecha todas as sessoes ainda abertas (ex: ao final do
  processamento de um lote) e as retorna.
- `open_session_for(key)`: consulta a sessao atualmente aberta de uma
  chave, sem fecha-la.

## Problema resolvido

Analisar comportamento real de usuario (ex: duracao media de uma visita
ao site, numero de paginas vistas por sessao) com janelas de tempo FIXAS
(ex: "todo evento entre 10h00 e 10h05") corta sessoes reais ao meio de
forma arbitraria: um usuario navegando continuamente das 10h03 as 10h07
teria sua visita dividida em duas janelas artificiais, distorcendo
metricas como "numero de sessoes" e "duracao media de sessao". Janelas
de sessao resolvem isso definindo o limite da janela pelo COMPORTAMENTO
real: a sessao se estende enquanto os eventos continuarem chegando
dentro do intervalo de inatividade tolerado, e so se fecha quando esse
intervalo e de fato excedido, refletindo o limite real da atividade do
usuario em vez de um corte de relogio arbitrario.

## Arquitetura

- `src/session_aggregator/aggregator.py` —
  `SessionWindowEventAggregator`: mantem um `_open_sessions`
  (dicionario de chave para sessao aberta); `add_event()` compara o
  gap entre o novo evento e o fim da sessao aberta contra
  `gap_seconds` para decidir entre estender ou fechar-e-reabrir.
  Assume eventos de uma mesma chave em ordem cronologica.

## Instalacao

```powershell
pip install -r requirements.txt
```

## Uso

```python
from session_aggregator.aggregator import SessionWindowEventAggregator

aggregator = SessionWindowEventAggregator(gap_seconds=1800)  # 30 minutos de inatividade

for evento in fluxo_de_eventos_ordenado_por_usuario_e_tempo():
    sessao_fechada = aggregator.add_event(evento.usuario_id, evento.timestamp)
    if sessao_fechada:
        registrar_metricas_de_sessao(sessao_fechada)

# ao final do processamento, fecha as sessoes que ainda estavam ativas
for sessao in aggregator.flush_all():
    registrar_metricas_de_sessao(sessao)
```

## Testes

```powershell
pytest -v
```

12 testes cobrindo abertura da primeira sessao, extensao dentro do gap,
fechamento e reabertura ao exceder o gap, limite exato do gap (estende,
nao fecha), isolamento entre chaves, duracao da sessao, `flush_all` com
e sem sessoes abertas, chave desconhecida, multiplas sessoes sequenciais
para a mesma chave e validacao do parametro do construtor.

## Limitacoes conhecidas

- Assume que eventos de uma mesma chave chegam em ordem cronologica;
  um evento fora de ordem (timestamp anterior ao fim da sessao aberta)
  nao e tratado especialmente e pode produzir um resultado incorreto.
- Nao implementa fechamento automatico por tempo decorrido (watermark);
  uma sessao so e fechada quando um NOVO evento da mesma chave chega
  excedendo o gap, ou quando `flush_all()` e chamado explicitamente.

## Licenca

MIT
