# Инцидент: BGE WSS repeatedly drops; массовый импорт RKB остаётся заблокированным

**Открыт:** 2026-12-29  
**Статус:** OPEN — производственная деградация, восстановление не подтверждено.  
**Severity:** предварительная оценка SEV2; в реестре incident severity пока `unknown`, impact ещё нужно измерить.  
**Incident ID:** `inc_d5b7e6bded2de7a9f7a37b7b`  
**Kernel:** `zigomaro/rkb-bge-m3-cpu`, версии #500, #501; #502 на момент последней проверки RUNNING.  
**Связанные инциденты:**  
- [BGE startup stall / PG restore](./rkb-bge-startup-stall-20261225.md) — более раннее расследование задержек старта и readiness.
- [PG checkpoint / native restore](https://github.com/onedayonemasterpiece/regional-knowledge-base/blob/chatgpt/fix-dataset-checkpoint-oom-20261227/docs/incidents/rkb-pg-checkpoint-journal-coupling-20261227.md) — отдельная проблема размера и состава recovery journal; не считать автоматически первопричиной текущих отказов.
- Канонический timeline: `inc_d5b7e6bded2de7a9f7a37b7b`.

## 1. Пользовательский impact и цель

Пользователь наблюдает два последовательных Failed запуска ноутбука (#501 и #500), а также продолжавшуюся в тот же период деградацию импорта книг: множество страниц в интерфейсе имели статус/сообщение «импорт заблокирован». Это означает, что возможный ущерб не ограничивается неустойчивым BGE worker: массовый импорт мог уже простаивать или работать крайне неэффективно, а поиск/чтение также могли деградировать.

Цель — восстановить устойчивую работу полного контура RKB:
1. BGE worker подключается и сохраняет работоспособный authenticated WSS control channel.
2. PostgreSQL restore достигает проверенного READY; затем поисковые чтения и команды импорта реально обслуживаются.
3. Заблокированные страницы возвращаются в обработку, а принятые страницы последовательно доходят до applied/Saved по действующим durability правилам.
4. PG checkpoint обновляется при наличии нового применённого/dirty состояния и допустимого завершённого capture; отсутствие нового checkpoint не должно трактоваться как дефект, пока не проверены входящие и принятые страницы.

**Не считать** RUNNING, WELCOME, успешный PG startup, завершившуюся recovery phase или сам факт скачивания snapshot доказательством полного восстановления продукта.

## 2. Источники и качество доказательств

На 2026-12-29 выполнено read-only получение **полных сохранённых логов точных Kaggle versions #500 и #501** официальным RKB CLI маршрутом:
- project: `regional-knowledge-base`;
- profile/username: `zigomaro`;
- cwd: `/home/dev/projects/regional-knowledge-base`;
- executable: `/home/dev/.local/bin/kaggle`;
- команды: `kernels logs zigomaro/rkb-bge-m3-cpu/500` и `.../501`;
- оба вызова завершились `exit_code=0`.

Лог #500: 2,181 output rows, диапазон 1.4–2,624.0 s, run_id `5d4ca565-2969-49e4-af24-0581672ad533`.  
Лог #501: 1,170 output rows, диапазон 1.4–1,543.0 s, run_id `8690c52c-27a4-4812-b735-3a9a03a2047b`.

Это полные provider logs, не только фрагменты, присланные пользователем. Они всё равно не включают независимую серверную сторону ASGI/WSS, controller queue/admission, точные page-level import outcomes и все возможные внешние телеметрические события. Поэтому первопричина пока не установлена.

#502: version-qualified `kernels status .../502` вернул `KernelWorkerStatus.RUNNING`; `kernels logs .../502` пока вернул пустой лог с сообщением CLI, что queued/running session ещё не имеет сохранённого лога. Это не является доказательством исправной сессии.

## 3. Подтверждённая временная шкала — version #501

Run ID: `8690c52c-27a4-4812-b735-3a9a03a2047b`. Kaggle сообщил Failed after 1,544.4 s.

### Bootstrap и PostgreSQL

- WSS connection generation 1 установлен примерно на 2.7 s.
- Stage0 download: 36.0 s; install: 18.3 s; model/tokenizer load: 44.6 s.
- `native_snapshot_download`: HTTP 200, Content-Length 9,315,246,080 bytes, ETag matches, identity encoding; скачано полностью за 128.487 s, `digest_verified=true`.
- `archive_hash`: 29.244 s; `archive_unpack`: 79.003 s; `pg_verifybackup`: 41.903 s.
- PostgreSQL process стартовал; `native_pg_restore_startup state=ready` примерно на 448.5 s.
- После этого видны 343 завершённые `native_recovery_phase apply`.

### Потеря WSS / terminal failure

- Примерно на 921 s первая сессия закрылась с close code 1012.
- Следующие три WSS handshake завершились HTTP 502.
- Соединение восстановилось, WELCOME/новые generations регистрировались, но повторялись close 1011 / `ClientConnectionResetError`; некоторые соединения жили около 40–65 секунд.
- Последний видимый цикл: generation 12 получил WELCOME около 1,490.2 s, сессия упала около 1,530.2 s.
- Worker сообщил `BgeChannelStopped`; причина в traceback: `bounded channel reconnect exhausted`.
- `native_pg_recovery_ready_wait` завершился как failed через 1,361.5 s. В логе нет `finish` и `verify` фаз.

**Вывод по #501:** скачивание и физическая проверка snapshot, а также запуск процесса PostgreSQL прошли. Но recovery protocol не дошёл до подтверждённых finish/verify: worker потерял control channel и прекратил работу. Это не доказательство повреждения PostgreSQL snapshot.

## 4. Подтверждённая временная шкала — version #500

Run ID: `5d4ca565-2969-49e4-af24-0581672ad533`. Kaggle сообщил Failed after 2,625.6 s.

### Bootstrap, restore и recovery

- WSS generation 1 установлен около 3.0 s.
- Stage0 download: 38.0 s; install: 21.4 s; model/tokenizer load: 53.9 s.
- Snapshot: HTTP 200, Content-Length 9,315,246,080 bytes, ETag matches, скачан полностью за 199.785 s, `digest_verified=true`.
- `archive_hash`: 34.842 s; `archive_unpack`: 93.997 s; `pg_verifybackup`: 30.281 s.
- PostgreSQL process стартовал, `native_pg_restore_startup state=ready` около 562.0 s.
- Recovery завершил 836 apply phases, затем `finish` и четыре `verify` операции. `native_pg_recovery_ready_wait` завершился успешно около 1,724.4 s; `native_pg_probe` завершился за 0.006 s.

**Вывод по #500:** в отличие от #501, физический PG restore и видимые recovery finish/verify/probe фазы завершились. Следовательно, нельзя объяснить оба падения единым тезисом «PostgreSQL не смог восстановиться».

### Сигналы деградации чтения/материализации до WSS exhaustion

- Около 1,741.7 s: stderr `native_source_materialization state=rejected route=source.batch.v1 sequence=76627 reason=native_source_packet_input_invalid error_type=ValueError validator=_compile:458,compile_model_stage:301`.
- Около 1,938.1 s: предупреждения psycopg при rollback: `sending query failed: another command is already in progress`.
- В тот же момент `native_read_failed`: `read_type=SOURCE_GRAPH_READ`, `error_class=TimeoutError`, `reason=deadline_exceeded`.

Эти события требуют отдельного расследования: один отклонённый source packet и один timed-out graph read не доказывают массовую неисправность импорта, но показывают, что после PG recovery были проблемы выше уровня «ноутбук загрузился».

### WSS exhaustion после успешного PG recovery

- Первая post-recovery сессия упала примерно на 1,966.1 s с `error_type=ConnectionError`, `failure_type=ValueError`, `failure_line=477`.
- Затем worker повторно подключался; WELCOME был получен для generations 2–14.
- Большинство последующих сессий завершалось `ClientConnectionResetError` или close code 1011 примерно через 40–55 секунд.
- В районе 2,609.8 s последняя сессия оборвалась; затем `worker_transport_failed BgeChannelStopped` и `bounded channel reconnect exhausted`.

**Вывод по #500:** PostgreSQL recovery был подтверждён раньше, но BGE runtime всё равно завершился ошибкой из-за исчерпания reconnect grace. Сессии действительно повторно устанавливали WELCOME; это не выглядит как непрерывная невозможность выполнить handshake. Первое post-recovery исключение — `ValueError` — заслуживает отдельной проверки на детерминированную ошибку application/source command. Однако `failure_line=477` нельзя сопоставлять с текущей строкой checkout без точного deployed source bundle/hash для version #500.

## 5. Checkpoint Dataset: что реально опубликовано

Проверка через официальный CLI `datasets files zigomaro/rkb-pg-checkpoints` (RKB project/profile `zigomaro`) завершилась успешно. Видимая текущая версия содержит пять файлов:

| Файл | Размер | Дата файла (UTC) |
| --- | ---: | --- |
| `base-manifest.json` | 2,769 B | 2026-12-28 19:43:56.878 |
| `source-control.json` | 19,478 B | 2026-12-28 19:43:56.861 |
| `journal-delta.json` | 189,262,373 B | 2026-12-28 19:44:00.026 |
| `journal-control.json` | 1,871,842,809 B | 2026-12-28 19:44:19.597 |
| `pg-3eb13d3d20de2115a8c14f0034abea4d6a3ff592baaf6e7c1abb241bee0f6ada.blob` | 9,315,246,080 B | 2026-12-28 19:46:03.294 |

Пользовательский Kaggle UI показывает “Updated 15 hours ago”. Даты файлов подтверждают, что видимое содержимое опубликовано 28 декабря вечером UTC; это не свежая публикация за последние часы 29 декабря.

Оба падавших запуска скачивали snapshot ровно того же размера — 9,315,246,080 bytes — и каждый сообщал `digest_verified=true`. Размер совпадает с текущим PG blob. **Но по имеющимся логам не выполнено независимое сравнение SHA-256 самого скачанного blob с именем/манифестом Dataset**, поэтому здесь подтверждено совпадение размера и успешная внутренняя проверка digest, а не идентичность blob по внешнему SHA.

### Важная интерпретация: старый checkpoint не равен причине сбоя

Пользователь сообщает, что импорт в этот период уже был сильно затруднён: многие страницы отображались как blocked. Если в это время не было новых принятых/применённых страниц и PG working state не был dirty, штатный checkpoint publisher мог не иметь повода создавать новую версию. Поэтому 15-часовой возраст Dataset может быть следствием остановившегося импорта, а не отдельной поломки сохранения.

Но это пока гипотеза. Чтобы решить, был ли повод для checkpoint, нужно сверить:
- last checkpoint `applied_sequence` и точный PG database/writer generation;
- текущий `accepted_sequence` и `applied_sequence`;
- число принятых, но не применённых, pending и outcome-unknown операций;
- dirty/quiet-cycle state и точный последний capture/publish/readback receipt;
- page-level импортные статусы и счётчики blocked/queued/claimed/accepted.

Blocked page не следует автоматически считать accepted work или dirty PG write. И наоборот, отсутствие свежего checkpoint нельзя оправдывать blocked UI, если имеются принятые/применённые изменения, которые должны были попасть в Saved snapshot.

## 6. Массовый импорт — самостоятельный критичный workstream

**Наблюдение владельца (2026-12-29):** во время указанных запусков импорт книг уже был проблемным; множество страниц показывали, что импорт заблокирован. Это важная часть impact, а не побочный комментарий к проблеме Kaggle.

Пока не получены точные page IDs/reasons и серверные import receipts. Нельзя утверждать, что:
- все книги остановились;
- ни одна страница не была принята;
- blocked означает конкретную причину (capacity, admission, missing worker, source read, invalid packet, SEM, finalization или storage);
- отсутствие checkpoint вызвано отсутствием новых страниц.

Для восстановления импорта измерять не только активные слоты:
- зарегистрированные/незавершённые книги;
- queued, claimed, blocked и terminal errors по страницам;
- число реально принятых и применённых страниц за последние 10 минут;
- причины blocked с точными job/page/operation IDs;
- действительные productive reader streams и распределение по импортным пулам;
- прогресс страниц по каждой книге и время последнего подтверждённого продвижения.

Пользовательская цель массового импорта — около 22 эффективных параллельных потоков (11 Маяк + 11 Фрегат; 20 — нижняя приемлемая граница). Проверять её по page advancement, а не по числу слотов или RUNNING tasks. Пока фактические показатели не измерены, текущее состояние — UNKNOWN/деградация, не восстановление.

## 7. Гипотезы и границы доказанного

### Подтверждено
1. Два последовательных ноутбучных запуска завершились `BgeChannelStopped: bounded channel reconnect exhausted`.
2. В #501 recovery не дошёл до finish/verify; в #500 finish/verify/native_pg_probe завершились до последующего WSS exhaustion.
3. В обоих запусках snapshot был полностью скачан и digest-verified; `pg_verifybackup` завершился; PostgreSQL startup state был ready.
4. В #500 были как минимум один source materialization rejection, один SOURCE_GRAPH_READ timeout и psycopg “another command is already in progress” warnings.
5. Видимая версия checkpoint Dataset содержит 5 файлов, последний из которых датирован 2026-12-28 19:46:03 UTC; UI показывает возраст около 15 часов.
6. Владелец видел blocked import pages в тот же период.

### Не установлено
- Почему сервер/клиент закрывал сессии кодами 1011/1012 и reset'ами; какие серверные исключения соответствуют этим закрытиям.
- Что именно означает `failure_line=477` для source bundle, реально встроенного в notebook versions #500/#501.
- Были ли стабильные HEARTBEAT_ACK в повторных сессиях (именно ACK после 30 s сбрасывает reconnect budget в inspected source).
- Был ли первый #500 ValueError связан с `source_command`, материализатором, dispatch payload или другой обработкой.
- Является ли SOURCE_GRAPH_READ timeout следствием PG pool contention, event-loop blockage, долгого SQL, неверного async ownership или другого дефекта.
- Реальное число blocked/queued/claimed/accepted страниц и точные причины blocked.
- Были ли после checkpoint 28 декабря принятые/применённые изменения, которые должны были запустить следующий checkpoint.
- Почему новый #502 остаётся RUNNING; пока его сохранённого лога нет.

### Проверяемая историческая аналогия, не root cause

В `docs/audits/rkb-simplification-followup-20261025-opus.md` ранее описывался дефект, при котором неожиданная ошибка `source_command` превращалась в `ConnectionError`, провоцировала reconnect/replay того же command и в итоге заканчивалась `BgeChannelStopped`. Эта история делает application-level ValueError в #500 важным кандидатом, но сама по себе не доказывает, что в версиях #500/#501 произошёл тот же дефект. Нужно получить точный deployed source bundle и server-side exception/job receipts.

## 8. План расследования и восстановления

1. **Не дублировать активный запуск.** Сначала reconcile точную version #502 и её run/operation identity. Пока она RUNNING/UNKNOWN, не запускать параллельный worker и не отправлять повторный push.
2. Снять полные version-qualified логи #502 после их появления; сохранить cursor/gaps и разделить stdout/stderr. Сопоставить время каждого WSS close с server-side ASGI/controller журналами.
3. Получить точный generated source bundle/manifest, реально встроенный в #500/#501; сопоставить failure_line и source hash с кодом. Проверить обработку ValueError/source command, heartbeat ACK, ATTACH/WELCOME и reconnect grace.
4. По #500 исследовать sequence 76627 (`native_source_packet_input_invalid`) и SOURCE_GRAPH_READ request_ref `88d8db52566a1df7e8ef85a361bb8a02e7ef7310f5a9419790a199a338dc6184`, включая исходную операцию/claim, SQL timing, async connection ownership и rollback.
5. Отдельно снять live importer counters: blocked reasons + page/job IDs, queued/claimed, accepted/applied progress за 10 минут, productive reader streams и per-book last advancement.
6. Сверить эти import counters с PG accepted/applied sequence, dirty state и last checkpoint base manifest. Ответить на вопрос: не было ли checkpoint, потому что не было новых принятых страниц, или реальные dirty/applied изменения не были опубликованы.
7. Только после точного выяснения состояния #502 и сохранения действующих owner/writer fences выполнять узкую исправляющую работу. После неё проверить устойчивый WSS, реальную search read, разблокировку и продвижение страниц, а также соответствующий checkpoint readback/restore proof.

## 9. Изменения и безопасность данных

Во время этого документирования выполнялись только read-only Kaggle status/log/dataset file-list и чтение репозитория. Создана запись инцидента и документация. Не запускались/не останавливались ноутбуки, не публиковался Dataset, не менялись PostgreSQL, accepted page records, recovery journal, tokens или ACL.

Не удалять/не перезаписывать текущий checkpoint, не менять writer generation и не пересоздавать notebook slug ради диагностики. Потеря WSS или Kaggle UI Failed не доказывает, что provider compute уже остановился; старые и текущие run identities необходимо сверить отдельно.

## 10. Условия закрытия

Инцидент закрывается только после всех пунктов:
- точная причина повторных WSS disconnect/reconnect exhaustion установлена и исправлена;
- один и тот же worker/runtime проходит устойчивый control channel и verified PostgreSQL READY;
- успешный реальный RKB search/read подтверждён;
- массовый импорт снова продвигает страницы, причины blocked устранены, effective throughput измерен;
- принятые изменения имеют корректные applied/Saved receipts;
- checkpoint age объяснён относительно accepted/applied/dirty state, а если checkpoint должен был быть — новая версия прошла точный readback и restore validation;
- независимые receipts показывают, что не произошло потери/дублирования accepted операций.

До тех пор статус остаётся OPEN.
