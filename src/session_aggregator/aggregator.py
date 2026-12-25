from dataclasses import dataclass
from typing import Dict, List, Optional


@dataclass
class Session:
    key: str
    start: float
    end: float
    event_count: int

    @property
    def duration(self) -> float:
        return self.end - self.start


class SessionWindowEventAggregator:
    """Agrupa eventos de um fluxo em SESSOES por chave (ex: usuario),
    onde uma sessao e uma sequencia de eventos sem um intervalo de
    inatividade maior que `gap_seconds` entre eventos consecutivos --
    a tecnica de janela de sessao usada em processamento de stream (ex:
    Spark Structured Streaming, Apache Flink) para analisar
    comportamento de usuario sem depender de janelas de tamanho fixo
    (que cortariam uma sessao real ao meio em um limite arbitrario de
    tempo).

    Diferente de uma janela deslizante ou tumbling de tamanho fixo, o
    limite de uma janela de sessao e dinamico: ela se estende enquanto
    os eventos continuarem chegando dentro do intervalo de inatividade
    tolerado, e so se fecha quando esse intervalo e excedido -- um
    usuario que navega continuamente por 45 minutos com cliques a cada
    poucos segundos forma UMA sessao de 45 minutos, nao multiplas
    janelas artificiais de 5 minutos cada.

    Esta implementacao assume que eventos de uma MESMA chave chegam em
    ordem cronologica (o caso comum quando o fluxo por chave e
    ordenado, ex: particionado por chave em um topico Kafka).
    """

    def __init__(self, gap_seconds: float):
        if gap_seconds <= 0:
            raise ValueError("gap_seconds deve ser positivo")
        self._gap_seconds = gap_seconds
        self._open_sessions: Dict[str, Session] = {}

    def add_event(self, key: str, timestamp: float) -> Optional[Session]:
        """Processa um evento, estendendo a sessao aberta da chave ou
        fechando-a e abrindo uma nova se o intervalo de inatividade foi
        excedido. Retorna a sessao FECHADA, se alguma foi fechada por
        este evento, ou `None` se o evento apenas estendeu (ou iniciou)
        uma sessao."""
        open_session = self._open_sessions.get(key)

        if open_session is None:
            self._open_sessions[key] = Session(key=key, start=timestamp, end=timestamp, event_count=1)
            return None

        if timestamp - open_session.end <= self._gap_seconds:
            open_session.end = timestamp
            open_session.event_count += 1
            return None

        closed_session = open_session
        self._open_sessions[key] = Session(key=key, start=timestamp, end=timestamp, event_count=1)
        return closed_session

    def flush_all(self) -> List[Session]:
        """Fecha todas as sessoes ainda abertas (ex: ao final do
        processamento de um lote) e as retorna."""
        closed = list(self._open_sessions.values())
        self._open_sessions.clear()
        return closed

    def open_session_for(self, key: str) -> Optional[Session]:
        return self._open_sessions.get(key)
