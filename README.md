# Local Prefect DAG Playground

Мини-стенд для локального тестирования Prefect flow с разными формами DAG:

- `deep` - глубокая цепочка зависимых задач.
- `wide` - много независимых параллельных веток.
- `combined` - несколько широких слоев, связанных между собой.
- `fan_in` - несколько upstream-веток сходятся в одну aggregate/write операцию.

Примеры запускаются из `src/prefect_flow_examples/flows.py`, а структура DAG хранится отдельно
в YAML-спецификациях:

- `src/prefect_flow_examples/dag_specs/deep.yaml`
- `src/prefect_flow_examples/dag_specs/wide.yaml`
- `src/prefect_flow_examples/dag_specs/combined.yaml`
- `src/prefect_flow_examples/dag_specs/fan_in.yaml`

Модуль `src/prefect_flow_examples/dag_spec.py` читает эти спецификации, разворачивает шаблоны
под параметры запуска и строит `networkx.DiGraph`. Prefect flow используют тот же объект графа
для исполнения задач в топологическом порядке.

Модуль `src/prefect_flow_examples/graph_scheduler.py` анализирует граф, считает структурные
веса вершин и управляет ready-очередью перед отправкой задач в Prefect.

## 1. Установка

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -e .
```

Если `pip` старый и ругается на editable install, после добавления `setup.py` эта команда тоже
должна работать. Альтернатива без editable-режима:

```bash
python -m pip install .
```

Опционально, если нужен Dask-режим:

```bash
python -m pip install -e ".[dask]"
```

## 2. Запуск локального Prefect UI/API

В отдельном терминале:

```bash
source .venv/bin/activate
prefect server start
```

UI обычно будет доступен на `http://127.0.0.1:4200`.

Во втором терминале укажите локальный API:

```bash
source .venv/bin/activate
prefect config set PREFECT_API_URL=http://127.0.0.1:4200/api
```

## 3. Прямой запуск flow без deployment

Это самый быстрый режим для отладки графа из терминала:

```bash
python -m prefect_flow_examples.run_one deep --execution-mode sequential --depth 8
python -m prefect_flow_examples.run_one wide --execution-mode threaded --width 12
python -m prefect_flow_examples.run_one combined --execution-mode threaded --layers 4 --width 5
python -m prefect_flow_examples.run_one fan_in --execution-mode threaded --width 8
```

Доступные режимы:

- `sequential` - задачи вызываются синхронно, удобно для проверки логики и порядка.
- `threaded` - задачи отправляются через `.submit()` и выполняются в `ThreadPoolTaskRunner`.
- `process` - задачи выполняются в `ProcessPoolTaskRunner`; полезно для CPU-bound тестов.
- `dask` - задачи выполняются через `DaskTaskRunner`; требует установки `.[dask]`.

Параметры длительности и нагрузки:

- `--delay-seconds` - базовая задержка в каждой task.
- `--jitter-seconds` - дополнительная детерминированная задержка, чтобы ветки завершались не одновременно.
- `--cpu-rounds` - количество итераций CPU-цикла внутри task.
- `--payload-size` - размер небольшого in-memory payload, который участвует в расчете checksum.
- `--max-workers` - количество worker-потоков/процессов/Dask workers для concurrent режимов.

Примеры более долгих запусков:

```bash
python -m prefect_flow_examples.run_one deep \
  --execution-mode sequential \
  --depth 20 \
  --delay-seconds 0.4 \
  --jitter-seconds 0.2 \
  --cpu-rounds 80000 \
  --payload-size 1000

python -m prefect_flow_examples.run_one wide \
  --execution-mode threaded \
  --width 40 \
  --max-workers 8 \
  --delay-seconds 0.5 \
  --jitter-seconds 0.3 \
  --cpu-rounds 60000 \
  --payload-size 1000

python -m prefect_flow_examples.run_one combined \
  --execution-mode threaded \
  --layers 8 \
  --width 8 \
  --max-workers 8 \
  --delay-seconds 0.35 \
  --jitter-seconds 0.25 \
  --cpu-rounds 70000 \
  --payload-size 1200

python -m prefect_flow_examples.run_one fan_in \
  --execution-mode threaded \
  --width 30 \
  --max-workers 8 \
  --delay-seconds 0.45 \
  --jitter-seconds 0.25 \
  --cpu-rounds 70000 \
  --payload-size 1200
```

## 4. Запуск deployments через `serve`

`serve` создает deployments и держит локальный процесс, который слушает запуски из Prefect UI/API.

```bash
source .venv/bin/activate
python -m prefect_flow_examples.serve
```

После этого в UI появятся deployments:

- `dag-deep`
- `dag-wide`
- `dag-combined`
- `dag-fan-in`

Их можно запускать из UI вручную, меняя параметры вроде `execution_mode`, `depth`, `width`,
`layers`, `delay_seconds`, `jitter_seconds`, `cpu_rounds` и `payload_size`.

Пример запуска из CLI:

```bash
prefect deployment run 'deep-flow/dag-deep' \
  --param execution_mode=threaded \
  --param depth=10
```

## 5. Что смотреть при тестировании

Для каждого запуска в UI проверьте:

- `Graph` - форма DAG должна соответствовать типу примера.
- `Logs` - видно порядок старта и завершения задач.
- `Task Runs` - удобно сравнивать sequential/threaded/process/dask.
- длительность flow run - широкие графы должны заметно выигрывать на concurrent runner при ненулевом `delay_seconds`.

## 6. Benchmark всех flow

Утилита `benchmark_flows` запускает каждый flow несколько раз, читает `FlowRun`/`TaskRun` из
Prefect API, строит DAG зависимостей через NetworkX и выводит усредненную статистику:

- общее время выполнения flow;
- среднее ожидание task в очереди;
- среднее ожидание task на критическом пути;
- доля простоя исполнителей.

Перед запуском должен быть доступен Prefect API:

```bash
prefect server start
prefect config set PREFECT_API_URL=http://127.0.0.1:4200/api
```

Запуск по умолчанию: все flow по 30 раз.

```bash
python -m prefect_flow_examples.benchmark_flows
```

Короткий smoke-test:

```bash
python -m prefect_flow_examples.benchmark_flows \
  --runs 2 \
  --width 3 \
  --depth 3 \
  --layers 2 \
  --delay-seconds 0.02 \
  --jitter-seconds 0.01 \
  --cpu-rounds 100 \
  --payload-size 10
```

Более тяжелый benchmark:

```bash
python -m prefect_flow_examples.benchmark_flows \
  --runs 30 \
  --execution-mode threaded \
  --max-workers 8 \
  --width 30 \
  --depth 20 \
  --layers 6 \
  --delay-seconds 0.35 \
  --jitter-seconds 0.2 \
  --cpu-rounds 60000 \
  --payload-size 1000
```

Можно прогнать только часть flow:

```bash
python -m prefect_flow_examples.benchmark_flows --flows wide fan_in --runs 30
```

По умолчанию утилита приглушает локальные Prefect-логи, чтобы вывод не превращался в поток
сообщений по каждой task. Для подробного вывода добавьте:

```bash
python -m prefect_flow_examples.benchmark_flows --show-prefect-logs
```

## 7. DAG spec и NetworkX

Один и тот же YAML spec используется для исполнения и анализа:

```python
from prefect_flow_examples.dag_spec import build_graph, instantiate_spec

spec = instantiate_spec("combined", {"layers": 4, "width": 5})
graph = build_graph(spec)

print(graph.nodes(data=True))
print(graph.edges())
```

`instantiate_spec(...)` разворачивает параметризованный шаблон в конкретный DAG. Например,
`wide.yaml` хранит шаблон fan-out/fan-in, а `{"width": 12}` превращает его в 12 branch-узлов
и один reducer.

## 8. Управление ready-очередью

Перед запуском flow модуль `graph_scheduler.py`:

- валидирует, что граф ориентированный и ациклический;
- проверяет mapping вершин на исполняемые задачи;
- считает для каждой вершины downstream count, высоту до terminal-узлов, принадлежность
  критическому пути и betweenness centrality;
- нормализует метрики и рассчитывает итоговый вес;
- выбирает следующую ready-задачу по весу.

Tie-break при одинаковом весе:

1. больше downstream-задач;
2. больше высота до terminal-узла;
3. раньше попала в ready-очередь.

Текущая реализация использует окно параллелизма `scheduler_parallelism`, равное `--max-workers`
для `threaded`, `process` и `dask`, и равное `1` для `sequential`. Это позволяет не отправлять
в Prefect весь DAG заранее, а пересчитывать ready-очередь после завершения задач.

Важно: для очень коротких synthetic tasks overhead управляемой очереди может быть заметен.
Сравнивать эффект планирования лучше на задачах с ненулевым `--delay-seconds` и достаточной
работой внутри task.

## 9. Подбор коэффициентов

Утилита `tune_coefficients` прогоняет наборы коэффициентов весовой формулы для всех типов DAG
и выводит отдельную таблицу по каждому типу графа.

Сценарии:

- `equal`: alpha=0.25, beta=0.25, gamma=0.25, delta=0.25.
- `downstream_focus`: alpha=0.45, beta=0.20, gamma=0.20, delta=0.15.
- `depth_focus`: alpha=0.20, beta=0.45, gamma=0.25, delta=0.10.
- `critical_path_focus`: alpha=0.20, beta=0.25, gamma=0.45, delta=0.10.
- `betweenness_focus`: alpha=0.20, beta=0.20, gamma=0.15, delta=0.45.

Запуск по ТЗ: все 4 типа DAG, все 5 сценариев, по 30 повторов, 4 исполнителя,
параллелизм 4.

```bash
python -m prefect_flow_examples.tune_coefficients
```

Короткий smoke-test:

```bash
python -m prefect_flow_examples.tune_coefficients \
  --runs 1 \
  --flows wide \
  --scenarios equal downstream_focus \
  --width 3 \
  --delay-seconds 0.02 \
  --jitter-seconds 0.01 \
  --cpu-rounds 100 \
  --payload-size 10
```

Можно запускать только часть графов или сценариев:

```bash
python -m prefect_flow_examples.tune_coefficients \
  --flows combined fan_in \
  --scenarios critical_path_focus betweenness_focus \
  --runs 30
```

## 10. Сравнение методов планирования

Утилита `benchmark_schedulers` сравнивает три метода выбора задач из ready-очереди:

- `fifo` - порядок попадания в ready-очередь.
- `downstream` - максимум downstream-задач.
- `weighted` - графовая формула с downstream-focused коэффициентами:
  alpha=0.45, beta=0.20, gamma=0.20, delta=0.15.

Запуск по ТЗ: все DAG, все методы, по 30 запусков, 4 исполнителя, параллелизм 4.

```bash
python -m prefect_flow_examples.benchmark_schedulers
```

Короткий smoke-test:

```bash
python -m prefect_flow_examples.benchmark_schedulers \
  --runs 1 \
  --flows wide \
  --methods fifo downstream weighted \
  --width 3 \
  --workers 2 \
  --parallelism 2 \
  --delay-seconds 0.02 \
  --jitter-seconds 0.01 \
  --cpu-rounds 100 \
  --payload-size 10
```

Для каждого запуска утилита держит в памяти:

- время старта/завершения DAG по task timestamps;
- порядок фактического старта task;
- расчетный `ready_time` каждой task;
- фактические `start_time`/`end_time`;
- метрики `T_total`, `T_wait`, `T_crit`, `IdleRate`.

## 11. Быстрая шпаргалка по графам

Глубокий DAG:

```text
seed -> step_1 -> step_2 -> ... -> step_N -> summarize
```

Широкий DAG:

```text
branch_1 --\
branch_2 ----> reduce
branch_N --/
```

Комбинированный DAG:

```text
seed -> layer_1[wide] -> join_1 -> layer_2[wide] -> join_2 -> ... -> summarize
```

Fan-in DAG:

```text
extract_1 -> transform_1 --\
extract_2 -> transform_2 ----> aggregate -> write_report
extract_N -> transform_N --/
```

## 12. Примечания

- Prefect 3 поддерживает локальный запуск deployments через `flow.serve()`/`serve(...)`: процесс должен
  продолжать работать, пока вы запускаете flow из UI/API.
- Для `threaded`, `process` и `dask` в коде используется `.submit()`. Для `sequential` задачи вызываются
  напрямую, чтобы поведение было строго последовательным.
