# Simulador DES de redes de filas

Simulador generico de redes de filas `G/G/c/K` em Python, orientado a eventos,
com topologia carregada via YAML e Future Event List implementada com `heapq`.

## Requisitos

- Python 3.10+
- PyYAML

Instalacao:

```bash
python3 -m pip install -r requirements.txt
```

## Execucao

Executar com o modelo de validacao:

```bash
python3 simulator.py validation_model.yml
```

Executar informando outro modelo:

```bash
python3 simulator.py caminho/do/modelo.yml
```

Sobrescrever parametros pela linha de comando:

```bash
python3 simulator.py validation_model.yml --seed 7 --limit 100000 --first-arrival fila_1=2.0
```

## Formato do YAML

```yaml
simulation:
  random_limit: 100000
  seed: 1

queues:
  fila_1:
    servers: 1
    capacity: infinite
    arrival: [2.0, 4.0]
    first_arrival: 2.0
    service: [1.0, 2.0]
    routing:
      - target: fila_2
        probability: 0.8
      - target: exit
        probability: 0.2
```

Campos principais:

- `servers`: quantidade de servidores da fila.
- `capacity`: capacidade total no sistema, incluindo atendimento e espera.
  Use `infinite`, `null` ou omita para capacidade infinita.
- `arrival`: distribuicao uniforme de chegadas externas `U(a,b)`.
- `first_arrival`: instante exato da primeira chegada externa.
- `service`: distribuicao uniforme de servico `U(a,b)`.
- `routing`: lista de destinos probabilisticos apos fim de servico.
  Use `target: exit` para saida do sistema. Se as probabilidades somarem menos
  que 1, a probabilidade restante tambem representa saida.

Cada geracao de tempo uniforme e cada decisao de roteamento consome exatamente
um numero aleatorio. A primeira chegada externa fixa nao consome numero
aleatorio.

## Saida

O relatorio impresso mostra:

- tempo global da simulacao;
- quantidade de numeros aleatorios utilizados;
- eventos pendentes na Future Event List;
- para cada fila, os tempos acumulados por estado, as probabilidades dos
  estados e o numero de perdas.

O estado de uma fila e sempre o numero total de clientes dentro dela:
clientes em atendimento mais clientes aguardando.
