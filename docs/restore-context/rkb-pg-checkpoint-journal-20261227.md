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
