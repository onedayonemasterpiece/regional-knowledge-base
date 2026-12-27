# Рабочая память: авария PG Dataset checkpoint и recovery journal

**Последнее обновление:** 2026-12-27 12:08 UTC
**Состояние:** OPEN / NOT RESOLVED  
**Основной инцидент:** inc_03be1a0ac1836f94e28e6aac  
**Рабочая ветка:** chatgpt/fix-dataset-checkpoint-oom-20261227

## 0. Обязательное восстановление контекста

## 0.1 Обязательные инструменты исполнения этой аварии

**Не использовать Codex и OpenCode для решения этой проблемы.** Не запускать через них исследование, реализацию, ревью или исполнение задач по этому инциденту. Для работы доступны прямые инструменты DevCoveer; использовать именно их.

Разрешённый рабочий контур:
- `project_probe` — чтение файлов, Git/worktree, diff, CI и фактов проекта;
- `host_probe` — сервисы, журналы, runtime, ресурсы и состояние хоста;
- `direct_ops_v2` — основной cache-resistant интерфейс для детерминированных операций проекта и хоста; перед неизвестной операцией использовать `describe`;
- типизированные `project_action` / `host_action` — зарегистрированные команды, тесты, durable jobs, Git и host actions;
- официальный Kaggle CLI/SDK через утверждённые DevCoveer-профили и команды — для Kaggle status, Dataset и Kernel;
- durable `job_start` / `job_status` / `job_wait` — для длительных команд, с сохранением того же job/request key при восстановлении.

Не обходить эти инструменты через агента. Не создавать Codex/OpenCode task как замену прямой работе. Не запускать новый конкурирующий job, если можно продолжить или проверить уже зарегистрированный job. Перед следующей записью или side effect сверять Git state, ожидаемый HEAD и workspace digest.

Это правило относится ко всей аварии `inc_03be1a0ac1836f94e28e6aac` и действует до её закрытия. В каждом новом окне сначала читать incident-файл и эту память, затем продолжать работу напрямую через DevCoveer.


Это единственный документ рабочей памяти для этой задачи. Не создавать новые handoff/restore-context/worklog-файлы и не начинать анализ с нуля.

В каждом новом окне до любых проверок и действий:
1. Полностью прочитать docs/incidents/rkb-pg-checkpoint-journal-coupling-20261227.md.
2. Полностью прочитать этот файл.
3. Сверить указанные здесь UNKNOWN и последнюю фактическую точку продолжения с текущими receipt-ами. Повторно не выполнять уже подтверждённые проверки без изменения входов или новых доказательств.
4. После каждого существенного шага дописывать сюда: что проверено, конкретный результат/receipt/время, гипотезу, почему она принята или отброшена, решение и следующий шаг. В incident-файл добавлять краткую запись в хронологию.
5. Если окно оборвалось, следующее окно продолжает тот же work/task/worktree. Не создавать конкурирующие задачи и не просить владельца повторять уже сохранённые детали.

**Не путать документ инцидента с общей историей BGE/OOM/Launcher.** Файл docs/incidents/rkb-pg-checkpoint-journal-coupling-20261227.md — единственная каноническая техническая история этой аварии.

## 1. Цель владельца

Вернуть надёжное сохранение рабочего PostgreSQL в существующий Kaggle Dataset так, чтобы публикация PG snapshot **не зависела от повторной упаковки и передачи всей исторической recovery journal**.

Ограничения и целевой дизайн:
- Существующая инфраструктура: PostgreSQL в Kaggle, текущий PG checkpoint Dataset, существующая SQLite на DevCoveer. Не вводить новые сервисы, серверы БД, очереди или отдельную инфраструктуру.
- PostgreSQL rkb_v4.applied_ops — каноническая неизменяемая история применённых операций. Не удалять и не ослаблять её.
- DevCoveer SQLite сохраняет полную локальную append-only recovery history.
- Полный локальный журнал можно периодически архивировать отдельно (например, в отдельный Kaggle Dataset) как независимую холодную копию. Сбой этого архива не должен блокировать PG checkpoint.
- Операционный PG Dataset публикует PG archive, manifest/source-control и только минимальный recovery anchor/tail, необходимый для восстановления относительно точного PG snapshot. Он не должен заново передавать историю, уже находящуюся в этом PG snapshot.
- Если для полной recovery readiness нужна независимая удалённая копия журнала, её version/head/hash и связь с PG anchor проверяются отдельно. Нельзя объявлять всё восстановление готовым только потому, что PG archive опубликован.

## 2. Что считать результатом — и что им НЕ считать

**Инцидент не закрыт**, пока не доказаны:
1. Новый PG checkpoint опубликован без передачи гигантского полного журнала.
2. Выполнены readback и точная проверка SHA/размеров manifest, PG archive и необходимого tail/anchor.
3. Проверено восстановление в чистом control context с проверкой database generation, writer generation, applied sequence/prefix hash, journal anchor/tail continuity и отсутствия повторного применения.
4. Только после этого безопасно продвинут recovery pointer; старая версия и локальная SQLite сохранены для rollback.
5. Проверено, что production runtime реально использует исправленный путь.

Не засчитывать как решение:
- APPLIED в работающем PG без опубликованного snapshot;
- accepted ACK, provider RUNNING, snapshot_status=complete или появление файла в Kaggle без точного readback/restore;
- локальный unit test, CI, merge или факт наличия кода в ветке без production rollout;
- checkpoint v1189 как результат работы текущего агента. Владелец прямо указал, что он появился «вопреки», за счёт уже работающих ресурсов; не присваивать эту публикацию выполненной работе агента.

**Последний известный частичный результат:** seed operation dataset-checkpoint:972d9a1951906af9fe8dda4b06e3724e09e59cc0e6764baf32944fbbba09800d локально отображалась как verified, Dataset version 1189, previous_version 1188, base_sequence 70039. Но v1189 по-прежнему содержит полный journal-control.json размером **1,871,842,809 B**. Это факт существования/локальной верификации той версии, а не устранение зависимости и не доказательство чистого восстановления.

## 3. Архитектурные факты, уже доказанные в исходниках и данных

### 3.1 Текущая проблема

Текущий PG capture не обязан передавать PG archive через MCP: native Kaggle worker загружает PG blob напрямую в Kaggle storage. Но текущая реализация пакета Dataset требует control file journal-control.json, который отдельно передаётся с DevCoveer в Kaggle storage. Поэтому Dataset version publication связана с этой загрузкой на уровне приложения/контракта, а не из-за обязательного notebook transport.

На fresh control host v1 reader скачивает полный journal, вызывает json.loads, декодирует base64 и создаёт map объектов в памяти. read_control(), _import() и promote() также материализуют полный файл. Исправление только export writer не исправляет reader/import/promote и не устраняет повторную публикацию истории.

### 3.2 Подтверждённая размерность

- Старый опубликованный v1 журнал: 1,769,038,278 B (~1.65 GiB).
- Новый v1189 journal-control.json: 1,871,842,809 B (~1.74 GiB).
- PG archive v1189: 8,899,655,680 B.
- v1189 base-manifest SHA256: acc012dcbec9549e4495b6240622b3ed7a5d5e73c4117d5cec958bb8d3b74152.
- v1189 PG archive SHA256: 192bdafe621901b56f13cffb26fb49bc279b5b567b33286662c0de1172a0f5a5.
- v1189 source-control SHA256: 6bf38f862c5ce923aeda5b50131adc12aefe4af07f871fbf462b5a8142deaa5.
- v1189 journal SHA256: 6a40cda2b71e021c25e5e0c71122e01353ffe5d6ca43db8d2d90880a0855411b.
- В пакете v1189 не было journal-delta.json.

Измеренный до v1189 uncovered tail относительно v1188:
- 19,394 объектов, ровно 74,559,239 B (71.1 MiB);
- 3,174 operation bundles: segments 31,294,071 B; commands 29,872,119 B; outcomes 7,846,021 B; manifests 2,105,363 B; accepted/sequences 1,840,920 B; accepted/manifests 1,234,686 B;
- дополнительно 349 recovery-intent snapshots 365,582 B и один head pointer 477 B;
- uncovered accepted sequence range 66866–70039, непрерывный.

Это измеренный hot/uncovered object payload, но не окончательное доказательство, что каждый объект необходим или что этот набор уже является готовым v2 restore contract.

### 3.3 Точный смысл двух срезов и covered_version

В текущем v1 capture:
- короткий prefix guard фиксирует PG cut N, где accepted/applied/source-covered sequence совпадают, и manifest записывает PG base journal head;
- после освобождения guard выполняется физический PG backup;
- затем recovery journal отдельно срезается в более поздней точке M;
- поэтому опубликованный v1 Dataset может содержать PG base N и journal tail N+1..M.

covered_version означает, что точные байты объекта вошли в успешно прочитанный и promoted journal snapshot данной версии. Это **не** означает, что операция физически находится в PG archive. Не использовать covered_version как замену applied-prefix proof.

Для v1188: PG base N=66843, journal snapshot head M=66865; операции 66844–66865 сохранены в journal snapshot, но не входят в PG base. Следующий uncovered tail начинается с 66866.

### 3.4 Restore authority

Текущий RecoveryJournal и NativeSourceHistoryVerifier ожидают историю manifest/segment/index chain вплоть до genesis. Нельзя просто удалить v1 journal или выгрузить только строки covered_version IS NULL: fresh-host restore перестанет доказывать принятие исторических операций.

Настоящий tail-only v2 потребует явного base-anchor protocol:
- PG anchor: stream, base_ref, base_sequence=N, database_generation, writer_generation, applied_prefix_sha256, base journal head;
- проверка PG applied_ops до N по точным command bytes/hash, accepted-manifest SHA, sequence, outcome и prefix fingerprint;
- восстановление/проверка только tail после base_ref;
- tail сохраняет обычные сегменты/indexes и head до M;
- старые v1 Dataset остаются восстанавливаемыми прежним reader.

## 4. Рабочие варианты и статус решений

### Предпочтительная целевая схема

Развести независимые обязанности:
1. **PG checkpoint:** сохранять физический PostgreSQL и точный PG anchor; не ждать загрузки полной recovery SQLite.
2. **Full journal archive:** полная SQLite DevCoveer архивируется независимо и периодически в отдельный Dataset или immutable segments. Собственные version/head/hash/readback/pointer. Этот архив не блокирует PG save.
3. **Operational recovery tail:** минимальная дельта/anchor для восстановления между точным PG snapshot и независимо сохранённым журналом. Для whole-system RECOVERY_READY должно быть доказано согласованное соединение артефактов. PG может быть DB_SAVED раньше, но нельзя называть весь recovery готовым, если нет нужной journal copy/anchor.

### Временный совместимый путь, исследовавшийся в §41 incident-файла

Сохранить старый v1 journal-control.json v1188 как неизменяемый baseline token и в следующих версиях добавлять только cumulative journal-delta.json с объектами новее/не покрытыми baseline. Это позволяет не перезагружать те же 1.77GB на каждом checkpoint и сохраняет старую genesis-to-head цепочку. Но это **временная миграционная стратегия**, не конечная архитектура: старый полный baseline остаётся в PG Dataset и fresh-host reader должен корректно импортировать baseline + delta.

Она допустима как узкая аварийная мера только если:
- Kaggle token reuse реально доказан на изолированном кандидате;
- delta построена из корректной точки;
- readback и fresh-host restore доказаны;
- PG pointer не продвигается раньше проверок.

Не называть эту схему полным устранением journal coupling.

## 5. Production и код: последняя известная точка

### Production

- Owner сообщил, что v1189 опубликован; локальный seed row был verified, Dataset version 1189, base_sequence 70039.
- v1189 всё ещё включает 1.87GB journal, следовательно поставленная задача не решена.
- Чистое восстановление v1189 в fresh control context в этой истории не доказано.
- Нельзя приписывать v1189 данной агентной работе.
- Не делать вывод о текущем kernel/run статусе по старым receipt-ам: перед каждым production action перечитать свежие status/phase receipts. Не останавливать/перезапускать kernel и не создавать конкурирующий run, пока владелец/writer/unknown operation state не согласованы.
- Не удалять старые Dataset versions, full journal или local SQLite. Не продвигать pointer без readback + restore proof.

### Код/worktree

На 2026-12-27 11:53 UTC:
- текущий локальный worktree: /home/dev/projects/rkb-native-cause-stack-safe-wt;
- project hint: rkb-native-cause-stack-safe-wt;
- branch: chatgpt/fix-dataset-checkpoint-oom-20261227;
- local HEAD: 648e0cc4e32b6cb20606b6a13aa144fad338c9e3;
- remote branch HEAD наблюдался как 692a832142a2151d4368635d102e74ed2c9206ac, то есть remote впереди на 3 commits, без отставания относительно этого local HEAD;
- local worktree dirty: изменения в dataset_recovery_store.py, kaggle_dataset_base.py, kaggle_dataset_checkpoint.py, kaggle_dataset_publisher.py, kaggle_dataset_seed.py, тестах test_dataset_recovery_store.py, test_kaggle_dataset_base.py, test_kaggle_dataset_checkpoint.py;
- множество временных tmp_*.py untracked; не очищать и не удалять без проверки владельца/ссылок.
- Remote commits after local HEAD затрагивают dataset_recovery_store.py, kaggle_dataset_checkpoint.py, tests/test_kaggle_dataset_checkpoint.py. Перед следующей записью кода требуется безопасно reconcile remote + локальный dirty diff. Не делать reset/stash/clean и не пытаться push из устаревшей ветки вслепую.

Существующая задача продолжения: work_e0d805d30ecdd868dfabce68. Она была найдена и привязана к потоковому export; не создавать дубликат. Сначала проверить её реальное состояние и сохранённый результат, затем продолжать тот же work binding либо его существующий worktree. Не объявлять исходный streaming patch решением: он ограничивал RAM export writer, но исходно не устранял 1.77GB full journal, reader/import/promote materialization и PG coupling.

## 6. Проверки, уже имеющие receipts

Не повторять без причины; использовать как baseline:
- Writer/checkpoint focused suite: PYTHONPATH=src pytest tests/test_kaggle_dataset_checkpoint.py -q под /usr/bin/python3: 40 passed (2026-12-27 ~10:36 UTC).
- Recovery journal/source history baseline: PYTHONPATH=src pytest tests/test_recovery_journal.py tests/test_source_history_verifier.py -q: 79 passed (2026-12-27 ~10:37 UTC).
- Existing focused checkpoint job job_f038297d92b71871de63559d: 11 passed in 4.04s (2026-12-27 11:41–11:43 UTC), including baseline token reuse/rebase and delta retry/guard cases.
- Это только локальные focused unit tests. Не доказаны full suite/CI, real Kaggle token reuse end-to-end, fresh-host restore v1 baseline + delta, production rollout.

Не засчитывать ранний job job_03dcae82492f0b34128eb7ea как acceptance без exact argv/scope: он завершился 71 tests passed, но команда/охват не surfaced. Job job_cfdc4bd6dc069fd197de9691 — failed collection из-за неверного Python import path, не code regression.

## 7. Незакрытые UNKNOWN и side-effect safety

Перед следующим production или Git mutation:
- обновить current run/kernel/phase status и точный writer ownership;
- выяснить, не остались ли unresolved operations/unknown outcomes и существующие job handles;
- согласовать фактический PG cursor, accepted cursor, database/writer generations, prefix SHA и точный package/version.
- Не ретраить operation с timeout/lost response до reconciliation по её исходному operation/job/provider ref. В incident timeline отдельно перечислены неизвестные/зависшие op_a8905b3237e55dcdc7c718e2, op_e02b5af8d3932922dd9ec9c4, op_b49..., op_853446951784c0be0bebfefd и job d86068cf-2b5c-43ef-a20e-b8aeded8a176; сверить их фактическое состояние перед любым повтором. Не делать новых side effects на основании этой памяти без свежей проверки.
- Kaggle CLI / официальные profile identity — основной путь проверки Kaggle. Не считать отказ не относящегося connector endpoint доказательством недоступности Kaggle CLI.
- Не передавать секреты в документы, логи или prompt.

## 8. Следующий минимальный рабочий маршрут

1. Прочитать эту пару документов; получить свежий status существующего work/job и reconcile branch state, не меняя production.
2. Возобновить один существующий work binding в выбранном worktree. Проверить текущие remote commits и локальный dirty diff и аккуратно сохранить оба.
3. Довести совместимый baseline+delta candidate код на уровне всего цикла: package build → publication/token reuse → exact readback → fresh-host import/promote → restore verification. Тестировать на изолированном candidate Dataset.
4. Если временный путь работает, использовать его только для восстановления PG save без повторной передачи 1.87GB. После этого отдельно довести независимый full-journal archive и anchored tail v2, сохраняя v1 reader и старые версии.
5. Production handoff/deploy — только после exact acceptance evidence. После rollout подтвердить, что новый PG checkpoint больше не требует полной исторической journal upload. До этого статус NOT RESOLVED.

## 9. Коммуникационные правила

- Всегда различать: **анализ**, **изменение кода**, **локальный тест**, **CI**, **публикация Kaggle**, **readback/restore**, **production deployment**. Не объединять их словом «готово».
- Не выдавать v1189 за свою заслугу или доказательство исправления.
- Не пересказывать все данные пользователю при каждом новом окне: кратко сообщать статус/вывод/следующий конкретный шаг, а детали сохранять здесь.
- При обнаружении неверной привязки incident registry не переключаться молча на соседний инцидент. Сохранить discrepancy и проверить её отдельно.

## 10. История итераций

| UTC | Finding / action | Evidence / result | Decision / next |
|---|---|---|---|
| 2026-12-27 11:53–11:54 | Повторно открыл правильный worktree, прочитал incident doc до §44 и запросил incident registry | File SHA256 bfddf0a36836f17936fec90b1bb4df51fee71a2a2ab9858257b4b79015003169; file 61,316 B / 377 lines. Registry top-level title/summary are legacy Herrmann/SEM/BGE, but timeline has checkpoint observations. Local HEAD 648e0cc; remote branch 692a832 is 3 commits ahead. | Зафиксировать единый memory file, продолжать в этой ветке после безопасного reconcile; не трогать production. |
| 2026-12-27 11:54 | Зафиксировал owner correction по v1189 | Owner прямо указал, что публикация возникла за счёт существующих ресурсов, а не благодаря работе агента; v1189 contains 1.87GB journal. | Не заявлять результатом агента; checkpoint/journal decoupling остаётся NOT RESOLVED. |

**Обязательное правило:** каждую следующую итерацию добавлять в эту таблицу и обновлять разделы 5–8 по мере изменения фактов. Не создавать ещё один документ памяти.


| 2026-12-27 11:55 | Опубликована и проверена каноническая пара документов | Incident: dbd32ee7286c4371759f96b8ccf889530ef6d784; memory: первоначальный commit d3027130fd52ca09f5938458eecee49cf102a8d3. Оба файла повторно прочитаны через GitHub fetch_file; ссылки на ветке chatgpt/fix-dataset-checkpoint-oom-20261227 подтверждены. | Использовать только эти два файла; на каждом окне сначала читать incident, затем memory. Локальный dirty worktree пока не reconcile-нут; production не менялся. |

| 2026-12-27 12:08 | Уточнено требование владельца к инструментам | Владелец имел в виду именно файл памяти проекта. Зафиксирован прямой запрет на Codex/OpenCode как исполнителей; разрешённый контур — project_probe, host_probe, direct_ops_v2, typed project/host actions, официальный Kaggle CLI через DevCoveer и durable jobs. | Для всей аварии работать только прямыми инструментами DevCoveer; этот проектный memory-файл — источник правила для следующих окон. |


## 11. Фактическая рабочая сессия 2026-12-27 12:06–12:23 UTC

Этот раздел — не обзор цели, а точка продолжения по реальным действиям и их receipts. Сначала используй эти факты; не повторяй чтение/тесты без изменения кандидата или новых доказательств.

### 11.1 Документы и ветка

- Каноническая пара в GitHub branch chatgpt/fix-dataset-checkpoint-oom-20261227.
- Текущие проверенные remote blob SHAs на момент записи: incident 4f8b35150504d08467af85a9542874c7a6b96e30; memory b994d01a10ba351b293c99d6d2ada683e7c0d665.
- После Direct Ops fetch op_4bdf9a208902df21b82047ec remote branch HEAD = ca43c489d2cf1a427be8f04208b60112d390d37d; fetch не менял checkout.
- Физический checkout: project hint rkb-native-cause-stack-safe-wt; cwd /home/dev/projects/rkb-native-cause-stack-safe-wt; local branch chatgpt/fix-dataset-checkpoint-oom-20261227; local HEAD 648e0cc4e32b6cb20606b6a13aa144fad338c9e3.
- Последний известный локальный tracked workspace digest на 12:21:33Z: a5b848600ba88b5794d87675596158846b8bddef11da6aca3802ec0591772b55.
- В рабочем дереве staged=[]; unstaged ровно 8 файлов: src/regional_knowledge/dataset_recovery_store.py, src/regional_knowledge/kaggle_dataset_base.py, src/regional_knowledge/kaggle_dataset_checkpoint.py, src/regional_knowledge/kaggle_dataset_publisher.py, src/regional_knowledge/kaggle_dataset_seed.py, tests/test_dataset_recovery_store.py, tests/test_kaggle_dataset_base.py, tests/test_kaggle_dataset_checkpoint.py.
- Untracked содержит docs/incidents/rkb-pg-checkpoint-journal-coupling-20261227.md (локальный stale copy, 61,316 B) и множество tmp_*.py diagnostic/test probes. Локальный docs/restore-context/rkb-pg-checkpoint-journal-20261227.md отсутствует. Это критично: не принимать local docs за remote canonical и не перезаписывать remote этими stale файлами.
- Запрещены reset/clean/stash, слепой checkout/merge и push из HEAD 648e0cc. Надо сохранить 8 dirty tracked файлов и probes, затем безопасно совместить remote ca43c48 с рабочими изменениями.
- Прямые DevCoveer операции, уже выполненные: project_probe(git_state/remote_head/worktree_list/recent_direct_ops); direct_ops_v2(git_fetch); direct_ops_v2(job_list); direct_ops_v2(job_status). Первый read_text(source="remote_commit", remote="origin") был denied (remote is not bound to GitHub); корректный путь в этом checkout — после git_fetch читать через project_probe.read_text(source="local_commit", ref="origin/chatgpt/fix-dataset-checkpoint-oom-20261227").
- read_task(work_e0...) вернул not_found и list_tasks(...search="dataset checkpoint") count=0: это не Codex task. work_e0d805d30ecdd868dfabce68 — Direct Ops work binding, который виден в job_list(work_id=...). Не пытаться возобновлять его через Codex/OpenCode.

### 11.2 Жёсткая политика инструментов

По прямому требованию владельца, до закрытия инцидента не использовать Codex или OpenCode как агента, исполнителя, диагноста или автора изменений. Продолжать через прямые DevCoveer инструменты: project_probe, host_probe, direct_ops_v2, typed project_action/host_action, официальные Kaggle CLI/profile operations и durable jobs. Никаких новых Codex/OpenCode задач для этой аварии. Work binding и тесты продолжать через прямые Direct Ops.

### 11.3 Direct Ops receipts и результаты jobs

Существующий binding: work_e0d805d30ecdd868dfabce68. job_list(limit=100) вернул 25 jobs; при передаче одновременно incident_id=inc_03be1a0ac1836f94e28e6aac сервер ответил incident_conflict. Поэтому для job/work запросов пока передавать только work_id, не навязывать incident_id до подтверждения привязки.

**PASS с точными receipts:**

| Job | Фактическое выполнение | Результат |
|---|---|---|
| job_f038297d92b71871de63559d | tmp_run_checkpoint_focus.py, /usr/bin/python3, PYTHONPATH=src | 11 passed, 4.04 s; baseline grant reuse/rebase, retry/ACK/CAS/writer guards |
| job_1803e013f18ef55ab49eace4 | 5 focused tests | 5 passed, 7.26 s; export uncovered-only, fresh v1 baseline+delta restore в двух режимах, cumulative-delta promotion, workcycle grant reuse |
| job_a7d81ea8805508ba2779d7b8 | fresh Dataset import baseline+delta | 2 passed, 5.40 s |
| job_c288a55e5786da5d4cbf8fbc | v2 promotion baseline reuse | 1 passed, 5.05 s |
| job_47ce040276660743a119705e | workcycle baseline grant reuse/rebase | 1 passed, 3.24 s |
| job_1608e5e58cfdd067cc9ce417 | export-delta test | exit 0 |
| job_c3066ad364a169c4f78d4bd8 | tmp_run_recovery_store_tests.py | exit 0; точный count не surfaced |
| job_c78a8bf11bbd3cbfe5a5d3d0 | tmp_run_dataset_base_tests.py | exit 0; точный count не surfaced |

Ранее подтверждённые в §6 baseline: tests/test_kaggle_dataset_checkpoint.py — 40 passed; tests/test_recovery_journal.py tests/test_source_history_verifier.py — 79 passed. Job job_03dcae82492f0b34128eb7ea (71 passed) не принимать как acceptance, поскольку argv/scope не известны.

**FAIL — обязательно устранить/классифицировать, не замалчивать:**

- job_49e81869b66426bc68d56885: pytest failure в test_work_cycle_serializes_dataset_journal_to_bounded_disk_spool: actual PreparedControlFile.size=11203648, expected len(expected)=11204148; difference 500 bytes. Actual SHA256 a6a95946b9a2f217c8b7f468cf6094bcef714b0dcdc1beacc9bbea8d1718e3cc, object_count=128, spool реально rolled to disk. Exit 1.
- job_b1d6830466e7007921f691f9: повтор той же проверки в combined runner, такой же mismatch 500 bytes; не новая независимая причина.
- job_bc71cd70de6836c95ff9583b: pytest collection failure, ModuleNotFoundError: No module named 'regional_knowledge', /usr/bin/python3.14, exit 4. Запуск был без PYTHONPATH=src; это ошибка invocation/environment. Повторять только с корректным import path.
- Имеется несколько более ранних failed/cancelled jobs в job_list; не переигрывать их вслепую. Проверять только если их конкретный сценарий снова нужен.

### 11.4 Текущая гипотеза, что доказано и что нет

- Принятый локальный путь v1-baseline + cumulative journal-delta имеет unit evidence по export, fresh-host fixture import, promotion и работе checkpoint loop. Это существенный технический прогресс, а не только план.
- Текущий короткий blocker — 500-byte mismatch между ожидаемой fixture serialization и подготовленным spool output. Пока нельзя утверждать, что это defect production serializer или только тестового expected builder: требуется byte-level diff до любых правок.
- Ошибка ModuleNotFoundError объясняется отсутствующим PYTHONPATH=src, а не сломанным модулем.
- Не доказаны: реальный Kaggle upload-token reuse на provider, полный publication/readback/fresh-control-host restore через Kaggle Dataset, production rollout. Unit fixtures не являются provider acceptance.
- v1189 не результат этой работы и по-прежнему включает полный 1.87GB journal; incident остаётся OPEN / NOT RESOLVED.

### 11.5 Следующая точка продолжения — конкретный порядок

1. Не начинать с общего анализа. Использовать текущий сохранённый результат и текущую ветку.
2. Через direct DevCoveer project_probe перечитать git_state/remote_head после fetch; помнить, что checkout остался local 648e0cc, remote ca43c48.
3. Сравнить ожидаемый builder в tests/test_kaggle_dataset_checkpoint.py около failing assertion с реальной сериализацией DatasetRecoveryStore.prepare_control() в src/regional_knowledge/dataset_recovery_store.py. Найти, какие ровно 500 bytes отличаются (whitespace, omitted field, key/token encoding или другая детерминированная разница — это пока варианты, не вывод). Не менять expected просто ради green.
4. После byte-level finding выполнить локальную правку одним прямым text_edit с exact expected SHA/digest; затем focused pytest через Direct Ops с PYTHONPATH=src. Повторно использовать прошлые PASS как baseline.
5. Сохранить/reconcile все 8 modified tracked files + untracked probes при fast-forward до remote ca43c48; без reset/clean/stash. Не push-ить из устаревшего HEAD.
6. Затем проверить end-to-end изолированный Kaggle candidate: reuse exact v1188 baseline token без 1.77GB retransmission, publish cumulative delta, exact package readback, fresh-control-host baseline+delta restore, pointer CAS only after proof. До этих этапов production untouched.

### 11.6 Side effects за сессию 12:06–12:23

- Были read-only project/worktree/job inspections и два git_fetch обновления remote tracking ref. Checkout не обновлялся.
- Тексты source/docs в локальном worktree в этой сессии не менялись. В локальной истории Direct Ops виден отдельный text_edit в tests/test_kaggle_dataset_checkpoint.py с operation id op_fa1bd5f6f54687ce5e82d6d7 (12:19 UTC); не приписывать эту правку себе, provenance/автор неизвестен.
- Не было Kaggle CLI run/push, Dataset publish/prune, PG query/write, service/kernel restart, recovery-row mutation или pointer promotion.
- Следовательно текущая сессия улучшила достоверность continuity и выявила красный тест; production problem не решена.


## 12. Финальная точка после публикации текущего контекста — 2026-12-27 12:24 UTC

- Текущий remote branch HEAD после двух doc commits: 13be9e9b83e57263a09d48f07e5c2abb8dcecaf5.
- Проверенные текущие blob SHAs: incident 85831a8944ce055358584927b4a7a202b36ebd52; memory b57795951e75527370f48cc62abd4f0291e1a4da. Readback: incident 70,770 chars / 433 lines, memory 28,053 chars / 283 lines.
- Direct Ops remote_head после публикации сообщил local tracking ref SHA ca43c489d2cf1a427be8f04208b60112d390d37d, то есть tracking ref отстаёт от фактического remote HEAD 13be9e9. Local branch HEAD при этом остаётся 648e0cc4e32b6cb20606b6a13aa144fad338c9e3.
- Первый шаг следующего окна: git_fetch exact feature branch через Direct Ops, потом project_probe git_state/remote_head/worktree_list. Checkout не обновлялся; dirty tracked files и untracked probes сохранять.
- Эта запись — последний факт. Не использовать ca43c48 как current remote head после doc updates.


## 13. Важное уточнение об актуальности branch SHA

Раздел 12 содержит SHA, который был актуален при его проверке, но сама публикация следующих continuity-записей создала новые коммиты и передвинула tip. Поэтому не использовать зафиксированный там SHA как текущий branch HEAD. Это moving branch. В новом окне первым Git-действием сделать Direct Ops git_fetch exact branch, затем заново снять remote_head и git_state. Локальная tracking ref уже была замечена отстающей; checkout local 648e0cc... и dirty workspace нельзя fast-forward-ить без безопасного сохранения изменений. Содержимое этой памяти и exact path важнее закэшированного branch SHA.


## 14. Реальная правка reader и результаты после неё — 2026-12-27 12:53–13:01 UTC

### Что фактически исправлено

- В DatasetRecoveryStore._journal_objects() compatibility path для bytes передавал весь файл одним chunk: iter((source,)). После декодирования >64 MiB JSON parser делал строковый срез остатка для каждого из 10,001 объектов; это объясняет, почему полный recovery-store suite зависал ровно на stress test. Native provider path передавал поток chunks и этой деградации не имел.
- Direct Ops edit op_8d2e1f78c40ae866cbcb82f5 в src/regional_knowledge/dataset_recovery_store.py: legacy bytes input теперь подаётся генератором 65,536-byte chunks. Old SHA 8f192f06507de5c06f5587cda578aeabfccab13d59a3c21880cd034271752570; new SHA d4e4831e19770c4387920e069d27ada769991383e72e851d511c48abb5c0aaec.
- Before: job_43efd15016da3ef35c04d0e0 timed out at 240s, same test; isolated job_5d6b64f35c75bb7755b9ac48 timed out at 120s at test_control_journal_over_64_mib_and_10000_objects_restores_byte_for_byte.
- After: same 64 MiB/10,001 objects regression passed in 29.99 s, job_6f6eea675edc0753a7da92a0, exit 0.

### Полные тестовые результаты после fix

| Job ID | Команда/набор | Результат |
|---|---|---|
| job_1da3734a037d26791f7dacae | pytest -vv tests/test_dataset_recovery_store.py | **28 passed**, 32.10 s |
| job_b628797f45b0dfb7b07b25b0 | pytest -vv tests/test_kaggle_dataset_base.py | **20 passed**, 2.61 s |
| job_fb3fcd25442da722d28a03bd | pytest -vv tests/test_kaggle_dataset_checkpoint.py | **41 passed**, 12.20 s |
| job_6a5717b14ca467bdb5717dcf | seed + publisher + RecoveryJournal + SourceHistoryVerifier suites | **101 passed**, 33.73 s |

Итого **190 PASS**, все с /usr/bin/python3, PYTHONPATH=src, exit 0. Большой stress test входит в recovery-store 28, а не плюсуется второй раз.

Дополнительный диагностический edit op_dcdcb14cfa34e043a3e8dbde усилил test_work_cycle_serializes_dataset_journal_to_bounded_disk_spool: теперь проверяется actual bytes equality, затем size/SHA по actual stream и memory peak. Ранее наблюдавшийся mismatch 500 байт в текущем rerun не воспроизвёлся (job_b90e02371caa9791486f5293 PASS). Нельзя утверждать, что исходная 500-byte разница окончательно объяснена; не ослаблять exact bytes assertion.

### Реальный Kaggle runtime — только read-only

Официальный DevCoveer kaggle_cli, профиль zigomaro, примерно 12:57 UTC:
- текущий zigomaro/rkb-pg-checkpoints содержит journal-control.json 1,871,842,809 B, pg-d12b1716...blob 8,899,655,680 B, manifest 2,769 B, source-control 19,238 B; journal-delta.json отсутствует;
- Dataset status=ready;
- zigomaro/rkb-bge-m3-cpu = KernelWorkerStatus.RUNNING;
- установлен Kaggle CLI 2.2.4; upgrade не делался.
Никаких provider upload/create version/prune, PG changes, kernel/service controls, recovery rows или pointer CAS не выполнялось. Production всё ещё на v1189/full journal, это не наш candidate и не наша заслуга.

### Следующее действие, конкретно

1. Provider-backed old grant reuse: проверить возможность безопасно использовать existing opaque DatasetUpload v1188 token как один файл нового version вместе с delta. Unit fixtures это покрывают, но Kaggle provider ещё нет. Live v1189 Dataset нельзя использовать как disposable test и нельзя рисковать текущей production version; найти controlled isolated path/candidate или точное read-only/provider capability evidence.
2. Fresh-host restore через provider: после isolated candidate publication выполнить exact file listing/readback/hash и реальный новый control-host baseline+delta import + promote/restore. Пока это UNKNOWN.
3. Git delivery: local feature worktree HEAD 648e0cc remains dirty, current tracked digest 75f50816f71402514c52574375a7af8797da87689ce79b5e30a429f6fdc122a2; eight tracked files modified and tmp probes untracked. Remote branch 2ac0b4cda7ec176b8f0a1198118075521f3ba8a8. Preserve all; no reset/clean/stash. The advanced local baseline+delta implementation is not present on remote.
4. Production remains untouched until above proof. Do not equate 190 unit passes with a production fix.



## 15. Продолжение после CI и production readback — 2026-12-27 13:56–15:35 UTC

### Код и receipts

- PR #983 (baseline + cumulative journal-delta.json, streaming import/promote, 64 KiB bytes-parser fallback) был объединён в incident branch. Основной candidate commit a3a48045fd74f664af12594d10d576aa05886969.
- Обнаружен второй production-scale blocker: prepare_control(base_version=1190) на реальной SQLite 4,284,284,928 B timeout'ился, потому что planner выбирал полный проход основного recovery object index; нельзя было исправлять это повышением timeout.
- Добавлена таблица rkb_dataset_recovery_delta_coverage(storage,key,covered_version) в существующую SQLite. В неё попадают только ключи, реально включённые в cumulative delta при import/promotion. Export теперь использует partial index rkb_dataset_recovery_pending для NULL covered rows и compact delta coverage table с exact PK lookups для старых delta rows. CAS переписывание исключает stale key по текущему covered_version.
- EXPLAIN QUERY PLAN job_9a8bee47c21dbb6b05dab698 подтвердил два индексных пути, без исторического scan. Реальный read-only export job_8574587eba94a7a1dbfea92e на v1190 завершился за 3.8s: 349 uncovered объектов / 365,582 B оказались все snapshots (исключены действующим v1 экспортным контрактом); non-snapshot uncovered = 0; delta envelope = 47 B, 0 объектов, SHA256 933d129d80942031972e22c13ce55d398c680db9d808277b644f5bd595060c54.
- Новые unit tests: 10,000 saved baseline objects, delta import/promotion, CAS после публикации не воскрешает stale object. Локальный полный тестовый прогон job_1b69d15c817719c6c50df2c8: **196 passed in 85.99s**, exit 0.
- PR #984, head cf0ff1804e77edb6e98854ebc1117fc334483f9c, GitHub CI green: Python 3.12 success (14:18:36Z), Python 3.13 success (14:18:11Z), actual-metadata success, first-book launch-envelope success. PR #984 merged at 15:28:44Z, merge commit 7a4405462aca109b393b3fc89c5aaf6259fef4d6 into incident branch.
- Оба PR (983, 984) merged в incident branch; это не production rollout и пока не merge в main.

### Точная production recovery граница

- Run v486 6243deb7-a0d0-4940-86cf-e15f5ef0f347, DB generation rkb-v4-587309a3-a972-4084-89c3-f0f7ef54fe50, writer generation v486.
- Из последних 2,000 phase jobs: 729 apply (664 applied, 65 rejected_precondition), последняя успешная apply sequence 70039. Control spool sequence=70040, accepted_sequence=70039.
- Finish job 352b302c-896a-4c58-9e3e-30d1558bec05 привязал final_head sequence=70039, SHA da187ad57aca0ded3130e15aaa18655668dab4a626accc165840b7e8d26ae08b.
- Verify jobs 07b27021-c40e-4904-a780-a5c2012f6728, 6fdc29bc-add4-4c8c-91e1-962b40274215, de811c62-317d-4ede-b179-cc7962e78e46 явно вернули VERIFIED_INITIALIZED, applied_sequence=70039, schema=49, те же DB/writer generations.
- Snapshot status 13bd6f74-4551-4e09-8ad5-b12e393083d1 = complete, Dataset version 1190, base_sequence 70039. При этом capture_upload 0b72f9d4-0913-42e3-82aa-2dd1bfd3d41a receipt только started; два dataset_verify receipt (v1189/v1190) всё ещё pending. Точное состояние этих upload/verify boundaries не переписывать как success.
- Production run по API логам продолжает SOURCE_READ traffic, Kaggle kernel RUNNING. Не перезапускать и не делать capture поверх живого run.
- Kaggle Dataset status ready; file list остаётся v1189/v1190 тем же набором: full journal-control 1,871,842,809 B, PG archive 8,899,655,680 B, manifest 2,769 B, source-control 19,238 B; journal-delta отсутствует.
- Provider reuse старого токена доказан только на prune/version path v1190 с теми же pin files. Нет доказательства нового PG checkpoint + delta и свежего реального control-host restore.
- v1189 не приписывать выполненной работе. Инцидент OPEN.

### Следующий шаг Git

- Incident branch current remote HEAD после PR #984 = 7a4405462aca109b393b3fc89c5aaf6259fef4d; local tracking ref был stale на bd6352 до следующего exact fetch.
- Main current at latest fetch = 75c338875eedc31f844425a76420b99258a37ca5, diverged from incident branch; merge-base ec8bb825211a0d644b8a4ee90bbbc2ce7b1ec041.
- Main-only commits:
  - b2fad8dc0ae90043463631a7a281c2c9ddb9a73e: важный streaming writer для journal-control, disk-backed SQLite sort index, streaming HTTPS upload exact SHA/size; сохранить его.
  - 75c338875eedc31f844425a76420b99258a37ca5: обновлённый AGENTS.md с обязательным маршрутом Kaggle CLI через project="regional-knowledge-base" и profile zigomaro.
- Не создавать PR всей incident ветки в main: она включает 25 unrelated commits/docs and main has 2 unique commits. Подготовить отдельную branch from current main, graft/cherry-pick only baseline+delta/parser/coverage code + tests, carefully reconcile source seed to preserve main streaming writer. Run all affected suites and CI, then narrow PR to main.
- Следующие официальные Kaggle CLI reads/actions выполнять через project="regional-knowledge-base"; не использовать events-bot* route.



## 16. Mainline PR and latest production readback — 2026-12-27 15:38–15:49 UTC

- Created clean mainline branch from exact current main 75c338875eedc31f844425a76420b99258a37ca5. Transplanted only the direct file diff (nine intended source/test files) from tested integration branch; retained main's disk-backed sorted listing / streamed upload writer and AGENTS.md route instructions. No incident docs were carried into this PR.
- Guarded git apply --3way --index: 66,601-byte patch, preflight and apply both exit 0, no unmerged paths, git diff --cached --check exit 0.
- Local full affected regression on mainline candidate: job_b6da6996bd6fe238f02ebb20, **196 passed in 75.80 s**, exit 0.
- Commit b95cc9d2c6747acdf6d2c6c31ccc657d43303987, branch chatgpt/pg-checkpoint-baseline-delta-main-20261227. PR #986 opened to main: https://github.com/onedayonemasterpiece/regional-knowledge-base/pull/986. Exactly 9 source/test files changed.
- PR #986 CI as of 15:49 UTC: actual-metadata success; first-book launch-envelope success; Python 3.12 and Python 3.13 full pytest still in_progress. Do not merge before both succeed.
- Read AGENTS.md and applicable Kaggle warm-debugging skill/references. Guarded installer job_23c5bacdb903aad830740fec verified already_installed_exact for skill pin 2102f08478e532b44f2b0e0dfcba8fb11565ac63 at /home/dev/.codex/skills/kaggle-warm-debugging; all six files match current repository sources. Current RKB profile is a project-specific updated version from the immutable pin, not a missing file.
- Official Kaggle CLI route is project=regional-knowledge-base, profile/user zigomaro, cwd /home/dev/projects/regional-knowledge-base. Dataset ready, kernel RUNNING; file listing unchanged, full journal-control 1,871,842,809 B, PG archive 8,899,655,680 B, no journal-delta.json.
- API journal at 15:43 UTC still shows SOURCE_READ traffic from run v486 6243deb7-a0d0-4940-86cf-e15f5ef0f347, incarnation CE6CNN9KPdgY6XbJksa-oW-pe5mofAab, connection generation 1. Phase summary through 15:45:16 UTC continues source_history work, last applied seq=70039, capture_upload only started, dataset_verify pending, prior v1190 snapshot_status complete but still full journal pins. No terminal handoff/Stop proof.
- No production mutation. Next required gate: wait for safe owner drain/handoff, then real delta Dataset publication/readback and a fresh control-host baseline+delta restore; pointer promotion only after exact verification.



## 17. Mainline merge receipt — 2026-12-27 15:58 UTC

- PR #986 merged to main, merge commit 4028e800efa54b36790b2199f4767a9d9160b6b9; candidate head b95cc9d2c6747acdf6d2c6c31ccc657d43303987.
- CI green: Python 3.12 161200381997, Python 3.13 161200381577, actual-metadata 161200381482, first-book launch-envelope workflow 52131866381, CI workflow 52131866412.
- Main now contains the baseline+delta contract, streaming reader/import/verify/promote, 64KiB parser fallback, delta coverage side table/indexed query and tests, while retaining the mainline streaming upload writer and current Kaggle route instructions.
- This is code merged, not deployed. Production Dataset still contains full journal-control 1,871,842,809 B, no journal-delta; v486 run 6243deb7-a0d0-4940-86cf-e15f5ef0f347 continues SOURCE_READ connection_generation=1; Dataset ready and kernel RUNNING. No production mutation occurred.
- Next operational work: inspect exact Dev API loaded build hash and notebook source/version hash via existing guarded DevCoveer process. Apply only safe stateless Dev API patch in place if exact generation and rollback remain available. Stateful restore/promotion logic must not be changed under active v486. Notebook update must retain stable slug and warm runtime identity; do not push/start a competing run. Wait for old runtime's safe drain/handoff before first real baseline+delta checkpoint, then exact provider readback, clean-control-host restore and pointer promotion.


## 18. Точка продолжения после failed mainline rotation — 2026-12-27 16:15–16:34 UTC

### Фактическое состояние

- Mainline code merged: `4028e800efa54b36790b2199f4767a9d9160b6b9`; affected tests 196 PASS / 75.80 s; required PR CI green. Production API/controller всё ещё не на этом release.
- v486 `6243deb7-a0d0-4940-86cf-e15f5ef0f347` terminal COMPLETE подтверждён controller provider log в 16:16:03 UTC после guarded idle drain. Successor v487 run `98ee150b-0b45-47c4-b649-d1bc2161a907`, provider version 487, пока QUEUED. Official Kaggle CLI на 16:33:06 UTC: `KernelWorkerStatus.QUEUED`; controller logs несколько раз `phase=QUEUED / bge_provider_session_unknown`. Не утверждать, что v487 запущен или завершён.
- Controller PID 1391, release `9f879963396b2f069ecbda1695d3c42351283f26`; API PID 1068818, release `b2fad8dc0ae90043463631a7a281c2c9ddb9a73e`. API start timestamp 16:17:12 UTC, NRestarts=2; controller NRestarts=0.
- Kaggle Dataset exact files после 15:58 ещё не перечитывались в этом окне; последний известный readback — full 1.87GB `journal-control.json`, no `journal-delta.json`. Не экстраполировать его на свежий provider version.

### Root cause для rotation — доказан

- Controller release `9f879...` helper `scripts/production/deploy_story_registry.py::refresh_main_for_rotation()`, lines 440–492, выбирает фиксированные файлы:
  - API: `~/.config/systemd/user/regional-knowledge-base.service.d/zzzzzzzzzzzzzzz-kaggle-source-acceptance.conf`;
  - controller: `~/.config/systemd/user/regional-knowledge-bge-controller.service.d/90-kaggle-bootstrap.conf`.
- Внутри этих файлов указаны не текущие release paths: API `311880b895cd...`, controller `44296f964692...`. Но `systemctl show DropInPaths` + service state доказали, что фактические runtime paths задают более поздние `zzzz...runtime959-allocated-first.conf`: API `b2fad8dc...`, controller `9f879963...`; effective EnvironmentFiles тоже относятся к runtime959. На API слое много исторических overrides — не чистить.
- Reproduction точного preflight с XDG env: Git fetch и обе ancestry проверки прошли; mainline release 4028 materialized; compiler checkpoint fingerprint совпал `a7e16d59ec4503047669ab68a0c9d68cc08803ef73fa0b00a60214febe9e2792`; service process paths resolved; snapshots и release_environment passed. Затем точный replacement guard получил `api_replaced=false` и `controller_replaced=false`; code raises `RuntimeError("installed release pins do not match running services")`. Следовательно причина `main_rotation deferred` — helper mutates/checks stale, no-longer-effective drop-ins, not ancestry or materializer.
- Не редактировать выбранные helper stale файлы: они неэффективны, а helper берёт неактуальный API EnvironmentFile. Не добавлять следующий случайный override и не перезапускать services. Сначала найти managed owner/deploy contract для runtime959 active files либо расширить helper до exact effective DropInPaths с atomic validation/rollback.
- D-Bus note: controller `/proc/1391/environ` не показывает XDG/DBUS. Direct job `systemctl --user` без XDG failed, with `XDG_RUNTIME_DIR=/run/user/1001` passed. Но exact helper reproduction с XDG всё равно остановился на stale pin guard; считать XDG отдельным robustness issue, не root cause данного RuntimeError.

### Дополнительный blocker

- API logs 16:31–16:33 UTC: repeated `target_source_routing state=closed reason=SnapshotError code=restore_current_attachment_unavailable` during import activity polling. Это отдельное observed issue, root cause/связь с PG checkpoint UNKNOWN. Не смешивать с main rotation blocker; сохранить evidence для отдельной диагностики.

### Jobs и side effects

- `job_f0240b5512fc965c302bd759`: safely read controller PID 1391 initial env; no XDG/DBUS.
- `job_307b0a8c8d93516f76c98cc2`: systemctl environment matrix; inherited env fails, XDG-only and XDG+DBUS read-only command both pass.
- `job_57a93f35506324511dcd3fef`: exact rotation helper trace, with XDG; confirms all stages through `release_environment()`.
- `job_2c42b18f91fa780c136d521a`: exact helper pin substitution reproduction; both fixed drop-in replacements false.
- `job_6bb1abfc73fec26079a4f714`: full systemd DropInPaths and sanitized directive audit; effective files runtime959.
- `job_307b0a8c8d93516f76c98cc2` includes the systemctl readback PID; no writes.
- Side effects only: Direct Ops project checkout fetched origin/main; immutable candidate release 4028 materialized; diagnostic scripts written under untracked `.devcoveer/runtime-tmp/`. No drop-ins/EnvironmentFiles/services/Kaggle kernel/Dataset/PG/recovery rows/pointer modified.
- Exact file refs: incident §55 records full evidence. This file remains the single canonical restore-memory document; continue appending here, not a new handoff.

### Next action order

1. Read exact definitions of `configuration_plan()`, host deployment action/profile registry and the ownership metadata for effective runtime959 unit drop-ins/EnvironmentFiles. Identify the existing managed route rather than inventing a new deploy process.
2. Before any mutation, capture file SHA/size, effective systemd DropInPaths/order, current PID/release, and rollback path for the exact owner-controlled drop-in(s) and EnvironmentFiles.
3. Determine whether v487 has left QUEUED; never cancel or drain on QUEUED alone. No parallel Kaggle kernel.
4. After a safe rollout route, deploy baseline+delta mainline changes without destroying current importer availability. Notebook source/version delivery is a separate gate.
5. Then perform provider-backed PG Dataset publication with cumulative `journal-delta.json`, exact listing/readback/hash, fresh-host restore and pointer CAS only after proof. Incident remains OPEN.


## 19. Продолжение: effective-pin rotation fix PR #987 и живой v487 — 2026-12-27 16:55–17:00 UTC

### v487 / live state

- Last official Kaggle CLI at 16:58:42 UTC (profile zigomaro) reports kernel `RUNNING`, not QUEUED. Run `98ee150b-0b45-47c4-b649-d1bc2161a907`, provider version 487; API sees runtime incarnation `_AKtPwvmnubAn4SQ3kxC4uYdTg2qvY3b`.
- Controller PID 1391 release `9f879963396b2f069ecbda1695d3c42351283f26`, NRestarts=0; API PID 1068818 release `b2fad8dc0ae90043463631a7a281c2c9ddb9a73e`, NRestarts=2. Both unchanged. Do NOT restart while v487 is active.
- Fresh API evidence: SOURCE_READ and RESULT_ACK frames continue; adapter terminal event `status=ok`; recovery original_caption phase receipt `2dc2aa60-e2ce-4763-a28e-1407151981f3` accepted. This is productive traffic, not terminal checkpoint evidence.

### PR #987 code state

- PR https://github.com/onedayonemasterpiece/regional-knowledge-base/pull/987; branch `chatgpt/rkb-runtime959-rotation-fix-20261227`; base `4028e800efa54b36790b2199f4767a9d9160b6b9`; head `4b07d094f8963daef598cde3d90556186a2f6d21`; 2 files, +156/−52, mergeable=true, still open.
- Current latest CI `52141515251` on head `4b07d0...` was still installing test dependencies at last observation. Earlier runs `52141058643`, `52141208840`, `52141499031` are earlier per-commit workflow runs; don't treat their results as current head checks. Wait for the latest run's Python 3.12 and 3.13 tests and require green before merge.
- Source modifications: optional `with_bge_controller` in planner/deploy; fixed BGE controller base override signature check (`RKB_BGE_TRANSPORT`), retarget of direct `Environment=PYTHONPATH`, controller absolute `ExecStart` under the immutable release root, update of active runtime pin plus active EnvironmentFile via existing helpers; fail closed if active pin/envfile absent.
- Rotation helper sets user-bus context, verifies API and controller ancestry, uses exact same effective-pin config plan and atomic CAS/rollback, systemd daemon reload, then checks both effective WorkingDirectories and controller ExecStart before self-exec.
- Existing deploy `run()` uses the BGE flag to include controller in its normal backup/configure/daemon-reload/restart/health/verify/rollback transaction. It now checks the effective BGE ExecStart before the first restart. New test verifies same-release API+BGE deployment, in addition to the rotation/rollback/missing-env tests.
- Important test fixture safety fix: `BGE_CONTROLLER_OVERRIDE` is patched to the isolated temp path in the test setup. It must not be left unpatched in future tests, because the module constant is computed before UNIT_DIR is patched.
- Branch commits are GitHub API source edits; root checkout remains untouched/dirty. No prod drop-ins, service, Kaggle kernel, Dataset version, PG state or pointer were modified by this PR.

### Next action

1. Poll current run 52141515251 jobs for both Python versions; don't merge while tests are running or failed.
2. Read current Kaggle status and controller/API queue receipts. Keep v487 running; wait until provider terminal and queue pending=0/claimed=0 before drain.
3. After CI green, merge #987 and fetch the resulting main commit into root as objects only (no checkout/reset/clean).
4. Invoke exact new immutable release's deploy_story_registry.py dry-run with `with_bge_controller=True`; verify full config plan and SQLite backup headroom before apply.
5. At a proven safe boundary, execute existing run(apply=True, with_bge_controller=True) transaction, inspect backup receipt, both service PIDs/release SHA, effective ExecStart/cwd and health.
6. Then execute actual PG checkpoint publication with cumulative `journal-delta.json`, exact Dataset listing and SHA/readback; restore from a fresh host; only then compare-and-swap/promote pointer. Never claim §54 v1190 capture was new delta.
7. Keep API warning `restore_current_attachment_unavailable` separate for fresh investigation. Incident remains OPEN.


## 20. Текущий CI head и idle queue при RUNNING v487 — 2026-12-27 17:00–17:05 UTC

### PR #987 / source

- Latest head: `4e01932d9b9a816320155ea27eb70b8968053032`; base main `4028e800efa54b36790b2199f4767a9d9160b6b9`; PR #987 open/mergeable; 2 files, GitHub +158/−54.
- Latest exact-head CI run `52141822156` (run 3540). Python 3.12 and 3.13 are both still inside `pytest`, no conclusion at 17:05 UTC. The prior 3536–3539 workflows are earlier commits and do not prove current head.
- Last fixture fix commit `4e01932d...` moved all synthetic installed API/controller release source roots under test's patched `deploy.RUNTIME`; this respects the production check that any existing `ExecStart` target must point under immutable release root and keeps temp fixture isolated.
- No service/drop-in, Kaggle or PG changes by code/CI work.

### Latest v487 state (read-only)

- Official Kaggle CLI at ~17:04 UTC: kernel RUNNING. Current run `98ee150b-0b45-47c4-b649-d1bc2161a907`, version 487, runtime incarnation `_AKtPwvmnubAn4SQ3kxC4uYdTg2qvY3b`.
- Queue DB script `pg_checkpoint_current_run_summary_20261227.py`, job `job_5fd2acc2518f797acb489de4`, completed read-only: run status ready, launch_state dispatched, successor null, 136 jobs done, no pending/claimed or other unfinished rows in selected query; spool sequence 70040 / accepted_sequence 70039.
- This is not a provider terminal receipt. Do not equate ready or empty queue to terminal, and don't drain/restart until deploy is ready and the provider phase is rechecked. The kernel is RUNNING even though the local queue is empty at this sample.
- Services unchanged: controller PID 1391 / release `9f879963...`; API PID 1068818 / release `b2fad8dc...`.

### Next exact sequence

1. Poll workflow run `52141822156`; current head only counts green if both 3.12/3.13 pass.
2. Keep v487 intact while tests run; no old-code snapshot publication and no speculative drain.
3. When PR merges, fetch main objects only (never checkout/reset/clean the dirty project root), materialize exact commit, run its exact deploy helper with `run(sha, False, with_bge_controller=True)`. Inspect eight-file plan, current/planned bytes/SHA/modes, systemd effective paths/ExecStart, local SQLite backup size and free disk.
4. Wait for provider terminal and queue idle preconditions; then use the same helper's `apply=True` transaction for coordinated API+BGE deploy with backup, CAS, daemon reload, restarts, health and PID/env/ExecStart verification.
5. Next execute real PG delta Dataset publication/readback SHA proof and fresh-host restore before pointer promotion. Incident remains OPEN.


## 21. CI regression corrected: canonical quoted EnvironmentFile — 2026-12-27 17:12–17:14 UTC

- Old head `4e01932d...`, workflow `52141822156`, failed only one assertion: `1 failed, 4616 passed, 42 skipped`; 3.13 matrix was cancelled via fail-fast. GitHub log says the test expected unquoted `PYTHONPATH=/tmp/...` but the existing helper intentionally renders `PYTHONPATH="/tmp/..."` and `RKB_RELEASE_SHA="<sha>"`.
- Source implementation was not wrong. Updated the two assertions to canonical quoted assignments in current PR head `34e331c1788cb5956364f1ae10b09c585b1ce256`.
- Current exact files: source blob `727005d0b2fa0504aad366a12c93e5eb62fd9af7` unchanged; test blob `0368d559c064f8709da5deb6284791207d263480`.
- Current head targeted local tests were copied to untracked `.devcoveer/runtime-tmp/rotation-pr987-localtest/` and run with project `.venv`: **15/15 passed, exit 0, 2.83 s**. This verifies 3.12 local targeted tests; full cross-version matrix remains gated by GitHub.
- Exact current-head CI run `52143194817`, both Python 3.12 and 3.13 jobs actively running pytest at last read. Prior workflow failure is not a failure of this head. No merge until both latest-head jobs are successful.
- No production drop-in, service, Kaggle kernel, Dataset version, PG checkpoint or pointer writes.

### Resume

1. Poll Actions run `52143194817`, require 3.12 and 3.13 success.
2. Merge #987 only after both are green.
3. Fetch main ref only (do not checkout/clean dirty root checkout), materialize release, run guarded `run(sha, False, with_bge_controller=True)`, inspect all eight effective systemd/EnvironmentFile targets and SQLite backup headroom.
4. Keep v487 active unless exact provider terminal and guarded idle drain is satisfied. Deploy with the existing atomic backup/CAS/restart/health/rollback path only at safe boundary.
5. Produce real cumulative journal delta on the existing Kaggle Dataset, exact readback/hash, fresh-host restore, then pointer CAS. Incident stays OPEN.


## 22. Live восьмифайловый planner rehearsal и backup headroom — 2026-12-27 17:17–17:22 UTC

### План без записи

- Вызван точный planner из temp-копии текущего PR #987 head `34e331c1788cb5956364f1ae10b09c585b1ce256` непосредственно против живых systemd drop-ins / EnvironmentFiles: `configuration_plan(source, sha, with_bge_controller=True)`.
- Только rehearsal формы плана: source был существующий mainline release `4028e800efa54b36790b2199f4767a9d9160b6b9`, а не финальный rollout target. PR #987 ещё не merged; после merge обязательно повторить planner с новым merge SHA и его immutable release path.
- Planner вернул 8 changed paths: shared story-registry-release.env; API 90-story-registry.conf; API local-archive late pin; active API runtime959 pin + env; BGE 90-kaggle-bootstrap.conf; active BGE runtime959 pin + env. Старые bytes/SHA/modes и planned SHA сохранены полностью в incident §59. У всех 8 размеров old=new; modes preserved (API base/late 0644; active/runtime-env and BGE all 0600). Устаревший API acceptance file в plan не попал.
- Controller base options (transport/queue) retained, active controller ExecStart moved with release. Job `job_dfb99c9c8153055c67c2a697` success 1.30 s. Только read-only планирование; no write/reload/backup/restart.
- Atomic configure на apply повторно проверит exact old bytes/snapshots (CAS); любой drift от этого rehearsal означает полный новый dry-run, не overwrite.

### Backup disk guard

- Existing `offline_backup()` uses `RKB_SQLITE_CORPUS_PATH` = `/home/dev/.local/state/regional-knowledge-base/corpus.sqlite3`, requires available disk >= file size +128MiB.
- Read-only job `job_103466be8ecb4a162977c0ca`: DB 114,794,496 B; state filesystem free 18,428,628,992 B; required 249,012,224 B; margin 18,179,616,768 B; pass. No backup file created. This is corpus SQLite, not BGE queue sqlite 4.28GB.
- System load at 17:17:19 UTC 9.18/7.65/7.13; MemAvailable 1,491,890,176 B; SwapFree 1,751,916,544 B. Don't overload host.

### Status and sequence

- PR #987 head `34e331c...`; workflow run `52143194817` both py3.12/3.13 still running pytest at last read. Current exact-head local target tests are 15/15 pass. Prior run failed only canonical quote assertion, fixed.
- v487 kernel still RUNNING. Local queue: 136 done/no unfinished states, run ready/dispatched, successor null; no terminal. Controller/api unchanged.
- Next: current-head CI green → merge PR #987 → fetch main objects only → materialize exact merge SHA → repeat 8-file plan and old SHA checks → safe v487 terminal/guarded idle drain → apply with SQLite backup/CAS/daemon-reload/restart API+BGE/health/verification/rollback → produce delta Dataset and fresh-host restore → pointer CAS.
- No live deployment or checkpoint publication yet; incident OPEN.


## 23. PR #987 merged — точка продолжения после merge — 2026-12-27 17:26 UTC

### Mainline / CI

- Merged PR #987 using expected-head SHA `34e331c1788cb5956364f1ae10b09c585b1ce256`. Merge SHA exact: `f9376803ded112e9537c9c6dc399b53a2255d2d4`.
- Pre-merge metadata: state open, mergeable true, exact head matched expected; CI run `52143194817` both jobs success.
- Python 3.12 job ID `161236695934`: `4617 passed, 42 skipped, 5 warnings in 527.90s`.
- Python 3.13 job ID `161236696259`: success.
- Local exact PR test file/source suite 15/15 pass in 2.83s.
- Main now contains planner-based effective pin deploy/rotation fix. Only two product files changed in #987: `scripts/production/deploy_story_registry.py`, `tests/test_deploy_story_registry.py`.

### Root cause and repair

- Root cause exact: old `refresh_main_for_rotation()` hard-coded two superseded systemd drop-in paths rather than the effective runtime959 pin files. It also left the BGE controller's absolute `ExecStart` pointing to old release.
- New helper selects effective API+BGE pins and EnvironmentFiles by existing `configuration_plan()`, rewrites controller ExecStart and uses the existing CAS/rollback helper. It verifies both effective WorkingDirectories and BGE ExecStart. Normal guarded deploy has `with_bge_controller=True` to backup, CAS, daemon reload, restart/health/PID verify API and BGE as one release.
- Exact live planner rehearsal against old main candidate 4028 was 8/8 changed files and selected the correct current paths; values recorded in incident §59. It was not applied and not final SHA.

### Production state — not yet deployed

- Last live check 17:24:20 UTC:
  - API PID 1068818, release `b2fad8dc0ae90043463631a7a281c2c9ddb9a73e`, NRestarts=2.
  - Controller PID 1391, release `9f879963396b2f069ecbda1695d3c42351283f26`, NRestarts=0.
  - Kaggle kernel `zigomaro/rkb-bge-m3-cpu`: RUNNING; v487 run `98ee150b-0b45-47c4-b649-d1bc2161a907`, incarnation `_AKtPwvmnubAn4SQ3kxC4uYdTg2qvY3b`.
  - Queue sample count 309 done, no pending/claimed, run status ready/launch_state dispatched, successor null; yet API kept sending SOURCE_READ and received recovery phase source_history job `d8c4615d-a7ce-4e57-ba37-df0fa8b908f5` as accepted with RESULT_ACK. Not terminal.
- No service/drop-in, Kaggle notebook, Dataset, PG state or checkpoint pointer has changed by PR merge.
- Backup preflight prior to merge: corpus DB 114,794,496 B, free state disk 18,428,628,992 B; required 249,012,224 B; margin 18,179,616,768 B. No backup file made.

### Next exact action

1. Root repo `/home/dev/projects/regional-knowledge-base` dirty tracked worktree is stale, expected HEAD `2fe836d741b45c821fbc4ebca245c6e269e0855f`, expected digest `446cd704e138a692d284d63d9fc57d990e6246806c4642986858fe4141a27e4a`. Preserve it; do not checkout/reset/clean/pull.
2. Fetch `origin main` object/ref only; assert `origin/main == f9376803ded112e9537c9c6dc399b53a2255d2d4`.
3. Materialize immutable release from exact merge SHA via its existing `materialize()`. Confirm marker and file hashes.
4. Run merged release `run(merge_sha, False, with_bge_controller=True)`; inspect exact 8-file plan and old SHA/modes against §59. This is preflight only; it performs no backup or systemd write. Stop on any drift or compiler/import preflight failure.
5. Poll current Kaggle v487 phase and BGE queue. Only when provider positively terminal + guarded idle drain accepted can apply proceed. Do not equate empty local queue or run ready with provider terminal.
6. Apply existing guarded `run(merge_sha, True, with_bge_controller=True)`: online backup of 115MB corpus SQLite, exact CAS files, daemon reload, two service restarts, health/PID/effective path/ExecStart proof and rollback if failure.
7. Launch next Kaggle notebook version only after service source is deployed; verify its source version has merge SHA and updated baseline/delta source.
8. Execute actual cumulative journal delta publication/readback/hash/fresh-host restore; only then pointer promotion. Incident OPEN until completed.


## 24. Merge release materialized and apply=False preflight passed — v487 still active — 2026-12-27 17:31–17:33 UTC

### Mainline

- PR #987 merged at `f9376803ded112e9537c9c6dc399b53a2255d2d4`.
- `git fetch origin main` updated refs/objects only; `origin/main` equals exact merge SHA. Root tracked worktree preserved at HEAD `2fe836d741b45c821fbc4ebca245c6e269e0855f`, dirty status 3 tracked entries and status SHA256 `f68785cafa11275cbb0d6e879dbfd174ffa19e5b1f206f1285c7271364129f8a`. Never checkout/reset/clean/pull it.
- Exact release path `/home/dev/.local/share/regional-knowledge-base/releases/f9376803ded112e9537c9c6dc399b53a2255d2d4/source`; marker exact merge SHA; helper SHA256 `63ac97ffd19402ebbc2b59d12518519f18c9e6f78dcab1fb290b5ac289cce7df`.
- Exact `run(merge_sha,False,with_bge_controller=True)` passed in job `job_98b9ec8a8618817099072510`, 22.05 s. preflight pass, SQLite runtime 3.46.1; services intended: API then BGE. No writes/backups/daemon reload/restarts.
- Final plan 8/8 changed; all current old SHA/modes/sizes still matched §59 rehearsal. New planned SHA of each file is fully in Incident §61. Old SHA prefix matches retained. Stale API acceptance file absent from plan. Do not apply a different SHA/plan; repeat if any file drifts.

### Live Kaggle run v487

- Official Kaggle status at 17:32 UTC RUNNING. Run `98ee150b-0b45-47c4-b649-d1bc2161a907`, version 487, incarnation `_AKtPwvmnubAn4SQ3kxC4uYdTg2qvY3b`.
- At 17:31:46 UTC queue has 338 done, no pending/claimed, status ready/launch_state dispatched, successor null, spool 70040/accepted 70039. This is not a terminal receipt.
- API logs at 17:31:29–17:31:34 show live SOURCE_READ; adapter read status ok; emitted 8396, dropped 32, failed 0. Keep run intact. Do not restart the currently serving old API/controller yet.
- Services remain API PID 1068818 / release `b2fad8...`; controller PID 1391 / release `9f879...`.

### Current Dataset

- Exact CLI `datasets files zigomaro/rkb-pg-checkpoints` at 17:33 UTC: base-manifest 2,769 B; full journal-control 1,871,842,809 B; PG blob 8,899,655,680 B; source-control 19,238 B; no journal-delta. No new capture has been completed.

### Backup / deploy and next

- Offline backup disk preflight (read-only) still has 18.43GB free; requires 249,012,224 B for 115MB corpus DB +128MiB. Actual backup absent.
- Wait for actual provider terminal COMPLETE + exact guarded idle-drain success. Only then call the final merged immutable script `run(merge_sha,True,with_bge_controller=True)`, verify backup hash/receipt; CAS all eight files; daemon-reload; restart API+BGE; health/PID/paths/ExecStart proof.
- Recheck notebook source revision and then publish actual cumulative `journal-delta.json`, verify exact Dataset readback/hash, restore fresh host with matching generations/sequence/prefix/head, finally pointer CAS.
- Incident remains OPEN.


## 25. Production rollout live; PG ledger unchanged after v1190 — 2026-12-27 20:05 UTC

### Где продолжать

- Никакой новый worktree не создан. Рабочие пространства прежние:
  - root ops checkout `/home/dev/projects/regional-knowledge-base`, HEAD `2fe836d741b45c821fbc4ebca245c6e269e0855f`, dirty tracked files сохранить; не checkout/reset/clean/pull;
  - основной исследовательский worktree `/home/dev/projects/rkb-native-cause-stack-safe-wt`, branch `chatgpt/pg-checkpoint-baseline-delta-main-20261227`, HEAD `b95cc9d2c6747acdf6d2c6c31ccc657d43303987`, active Work ID `work_e0d805d30ecdd868dfabce68`. Продолжать в нём, новые worktree не создавать.
- Канонические файлы прочитаны перед продолжением и обновлены этим этапом: Incident §62 и Restore Context §25 на branch `chatgpt/fix-dataset-checkpoint-oom-20261227`.
- PR #986 и PR #987 уже merged. Main merge `f9376803ded112e9537c9c6dc399b53a2255d2d4` теперь реально deployed, это уже не dry-run.

### Production deployment и attach

- Выполнен guarded `deploy_story_registry.py: run(f9376803..., apply=True, with_bge_controller=True)`, job `job_6d87d340188e105d57576799`, exit 0.
- Backup: `pre-story-20261227T195031Z-1435741.sqlite3`, 114,794,496 B, integrity + FK checks ok; disk guard pass.
- Live API PID 1436890 + BGE controller PID 1436897 работают из immutable release f9376803...; exact marker и `RKB_RELEASE_SHA` match; public health ok.
- v488 НЕ был drain/cancelled. Provider `zigomaro/rkb-bge-m3-cpu` остаётся RUNNING; run `40de845b-5c7b-47cb-9e3c-6139ef68d6f4`, provider version 488, unchanged runtime incarnation; `connection_generation=2`, channel active, attachment conflict=0. Post-restart WELCOME/RESOURCE_PROBE/READY_ACK and SOURCE_READ prove same run reattached. Новый provider run не запускать без штатной границы.

### Production state and save semantics

- Latest verified Dataset: v1190 (dataset-prune) over actual PG checkpoint v1189; both base_sequence 70039. Files still: journal-control.json 1,871,842,809 B, PG archive 8,899,655,680 B, no journal-delta.json.
- v1190 is not a new PG dump; v1189 was last actual PG checkpoint. Do not call this new delta publication.
- Current spool: sequence 70040, accepted_sequence 70039. Current writer control is active on run v488 and database generation `rkb-v4-587309a3-a972-4084-89c3-f0f7ef54fe50`.
- Ledger at/below base: 65,410 APPLIED + 4,629 REJECTED_PRECONDITION; all accepted outcomes DURABLE; unsettled accepted operations=0. One row at sequence70040 is NOT_SENT/NOT_SENT, so there is no post-base accepted PG write. Uncovered control=0, outcomes=0, snapshots=351 only.
- Read-only `prepare_control(base_version=1190)` from the actual deployed f937 source against production SQLite: 351 uncovered records all snapshots (367,678 B), 0 uncovered non-snapshot; prepared delta is empty 47-byte envelope SHA256 `933d129d80942031972e22c13ce55d398c680db9d808277b644f5bd595060c54`. No writes.
- Deployed `DatasetCheckpointManager._refresh` deliberately skips a capture when applied_sequence equals base_sequence and there are no pending control/outcomes. Therefore no new Dataset version is correct here; do not force a pointless 8.9-GB archive upload or stop v488 just to create a version number.
- Next real accepted PG write should dirty the checkpoint; at the next drained/quiet work-cycle boundary or planned stop, new code should create a Dataset version based on v1190 with `journal_base_version=1190` and `journal-delta.json`. Then verify provider file list/readback SHA, native restore on fresh host, matching database/writer generations, applied_sequence, prefix SHA and journal head, and only then promote pointer.

### Useful current diagnostics in existing checkouts

- Root: `.devcoveer/runtime-tmp/pg_checkpoint_final_release_apply_20261227.py`; apply job above; `.devcoveer/runtime-tmp/pg_checkpoint_postdeploy_audit_v2_20261227.py` is the direct live systemd/proc/SQLite audit. Do NOT use older `pg_checkpoint_live_release_audit_20261227.py`; it is hard-coded to b2/9f old releases. `pg_checkpoint_postdeploy_audit_20261227.py` had a syntax error; use v2.
- Existing worktree: `tmp_prepare_v1190_delta_from_deployed_release.py` (imports exact deployed f937 source; read-only 47-byte delta preparation), `tmp_checkpoint_dirty_tail_probe.py` (ledger cleanliness query), `tmp_recovery_pending_stats.py` (snapshot-object index stats). All are untracked diagnostics under the already-existing worktree; preserve them.
- No new files should be added to repo tracked paths just for validation; no forced writes to PG, no artificial outcomes. The actual delta will not be published until a real accepted PG change appears.
- Incident remains OPEN pending first genuine post-base checkpoint/delta publication + exact provider readback + fresh-host restore + pointer promotion.

- Seed residue guard: 1,241 `pending` rows all have `package_json=NULL` and `version=NULL`; they are not actual provider versions. Indexed exact-key lookup for baseline1190 + sequences70039/70040/70041 returned no row (candidate keys: `b6b057a6…`, `2e38d78a…`, `676ec55d…`). Bulk job-idempotency crosswalk timed out; provenance per placeholder remains UNKNOWN. Do not bulk scan/retry or delete these rows; they do not block the next eligible checkpoint key.


## 26. Dataset v1191 published; delta control readback matched; verification/pointer still pending — 2026-12-27 21:31 UTC

### Continue from existing checkout only

- Root ops checkout: `/home/dev/projects/regional-knowledge-base`, HEAD `2fe836d741b45c821fbc4ebca245c6e269e0855f`; keep dirty tracked files. No reset/clean/pull and no new worktree.
- Existing code worktree: `/home/dev/projects/rkb-native-cause-stack-safe-wt`, branch `chatgpt/pg-checkpoint-baseline-delta-main-20261227`, HEAD `b95cc9d2c6747acdf6d2c6c31ccc657d43303987`, Work ID `work_e0d805d30ecdd868dfabce68`. Preserve its untracked diagnostics.

### Production and checkpoint receipts

- Main release `f9376803ded112e9537c9c6dc399b53a2255d2d4` remains deployed on API PID 1436890 and BGE controller PID 1436897.
- Current Kaggle run v488 stays RUNNING; same run `40de845b-5c7b-47cb-9e3c-6139ef68d6f4`, same incarnation, connection_generation2, no duplicate run.
- Recovered exact source.stage orphan for `ce108ad0-ba50-460c-ab7d-ce092daa0105`, batch10 pages15–18, key `source-stage:ce108ad0-ba50-460c-ab7d-ce092daa0105:10:0`; exact frozen payload replayed through existing `book_ingest(stage)`. Sequence70040 became ACCEPTED/APPLIED. Production later advanced to at least sequence/accepted 70244.
- Dataset v1191 is visible from Kaggle CLI. Seed `state='published'`, base_sequence70086, `journal_base_version=1190`, database generation `rkb-v4-587309a3-a972-4084-89c3-f0f7ef54fe50`.
- PG archive 8,903,096,320 B SHA256 `abfa72e844ef3abb90430163b86c3c0a26bdbb2b71b3861e3cda5377dfbe33a7`.
- Delta 4,899,679 B, 779 objects, SHA256 `2651755260220a284dbdbb93224dc3b2d0704281221878a80366a6d9b08b8e58`.
- Baseline journal-control reused from v1190 unchanged: 1,871,842,809 B, SHA256 `6a40cda2b71e021c25e5e0c71122e01353ffe5d6ca43db8d2d90880a0855411b`.
- Provider downloads of v1191 `journal-delta.json`, `base-manifest.json`, `source-control.json` were performed; compare with local package using `.devcoveer/runtime-tmp/pg_checkpoint_v1191_control_readback_hashes_20261227.py`. Delta also decoded as v1 envelope with 779 objects.
- Current Saved pointer audit still shows v1190/base70039. v1191 seed remains `published`, not `verified`. Native `dataset_verify` for v1191 remains `pending`; do not call it Saved/verified until terminal success + pointer readback.
- One earlier capture at expected sequence70046 produced a different blob and upload reservation but no Dataset version; v1191 came from expected sequence70086. There are many old `reserved` rows in `rkb_dataset_blob_upload`; no bulk cleanup or replay.
- Full fresh-runtime restore of v1191 plus baseline/delta import remains separately unproven; do not close incident after provider file-list/readback alone.

### Immediate next step

- Resume the exact v1191 `dataset_verify` handle/status; do not trigger another checkpoint or new kernel while this verification remains in progress.
- When it succeeds, verify seed row state=verified and local `rkb_dataset_recovery_store.latest_json` points to version1191/base_sequence70086.
- Then validate a fresh Kaggle runtime restore from v1191 and compare database/writer generation, applied sequence, prefix SHA, journal head; only then close incident.
