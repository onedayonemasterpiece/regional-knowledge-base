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


---

## 11. Continuation update — 2026-12-29 18:33 UTC

This section supersedes earlier "current" status statements where the provider version or workspace has since changed. Historical evidence above is retained.

### 11.1 Workspace and release continuity

The previous window's implementation workspace was found and reused; no new checkout was created:

- Existing focused checkout: /home/dev/projects/rkb-materializer-rejection-targeted-wt.
- Project hint: rkb-materializer-rejection-targeted-wt.
- HEAD: 9dfb4e018dd26af247f97439a0b886bf20881016, detached and clean at inspection.
- This is PR #1002's exact implementation HEAD. PR #1002 was merged to main as cbce85663228ed3b03741385e30d6e3d5c960fa7 at 2026-12-29 17:46:01 UTC. Python 3.12, Python 3.13 and actual-metadata checks were green.
- The WSS investigation branch named above is a separate existing branch. Its local ref in the older WSS inspection worktree was stale; the GitHub branch advanced to e898fa01b13447567deaa082498c133431685b7c. Do not treat the earlier local commit 576de7e... as the latest branch head.
- Other existing worktrees contain user/agent diagnostic files. Do not clean, reset, stash, switch, or overwrite them.

PR #1002 changes incompatible previously accepted native source packets from a fatal permission exception into the typed durable rejected_precondition / needs_review path. It intentionally does not restore old materializer fingerprints or weaken accepted-prefix protection. Merge and green CI are not evidence of production deployment.

### 11.2 Current Kaggle/BGE identity (read-only checks)

Official CLI route: zigomaro profile, /home/dev/projects/regional-knowledge-base, executable /home/dev/.local/bin/kaggle.

- #515: KernelWorkerStatus.ERROR; run_id d3ba3b7d-0558-4a1f-ad8c-3039c6e57aee. Controller recorded bge_run_expired, heartbeat age 39.064 s, useful age 32.622 s.
- #516: KernelWorkerStatus.ERROR; run_id 93d3de2c-eb18-4124-956f-b7e7ba0b5540. Controller recorded bge_run_expired, heartbeat age 49.582 s, useful age 31.383 s.
- #517: KernelWorkerStatus.RUNNING at 18:28 UTC. Run_id 7c08ecac-a138-41aa-afe0-c706c658eb84; runtime incarnation lFJx4do6UYFQelMts7jGHZSuZfaDGlUp; WSS generation 1 attached at 18:26:14.099 UTC.
- Existing native recovery prepare job was restored: d01ea819-b639-4f1b-91d2-392713153346. A download ticket was issued for the existing 9,315,246,080-byte snapshot and the prepare phase was dispatched. HEARTBEAT_ACK frames were observed at 18:26:34, 18:26:54, 18:27:14, 18:27:34 and 18:28:14 UTC.
- Startup ref rkb:startup:v1:36b95893-e322-4855-bf66-7a7e89e12f0a remained pending / target_warming; latest captured health at 18:32:03 UTC had provider_version 517, generation 1, heartbeat age 19.894 s, read_ready=false, reason notebook_not_ready. This is progress in attachment/recovery, not PostgreSQL READY.

Four existing ingestion IDs were checked with book_ingest(status): Baltic 9719f91b-1c1f-4f22-a04d-457c410e9ff9, e193a73e-3a2b-423f-bad8-bbd3bd5201e2, ce12c452-c692-4977-a295-f7482f112525, and a4d881b1-72a1-40e5-a595-0d580b20c5f1. All returned processing, Target warming, next_action=wait, no continuation cursor. Baltic and e193 were reconfirmed at 18:32 UTC with the same result. No pages were resent and no new ingestion was created.

### 11.3 Confirmed production release-wiring mismatch

At 18:32:03 UTC, the registered process and systemd configuration probes showed:

| Item | Observed value |
| --- | --- |
| MCP PID | 1631525 |
| MCP process CWD | .../releases/c0978b75f2b8c837d17cf3da6a1f24f7732cee13/source |
| MCP effective configured PYTHONPATH | .../releases/577fd83c7b6d8f97a4b85549079d6de0c2e4516b/source/src |
| MCP EnvironmentFile | .../releases/0e79496a600ceaefead46b58bd73a11401719ab0/runtime-source.env |
| RKB_RELEASE_SHA | absent/null |
| RKB_IMPORT_ACTIVITY_CONFIG | absent/null |
| BGE controller CWD and script release | c0978b75f2b8c837d17cf3da6a1f24f7732cee13 |

The process-tree probe confirms the MCP process CWD is the c0978b75... release. The service configuration still points PYTHONPATH and EnvironmentFile at different releases, and lacks the release identity key required by deploy_story_registry.py::verify_pid. The process module origin itself is not observable in this probe; therefore do not yet assert the exact imported Python package SHA. The registered import_activity_reader.py on disk is under release 62d9700...; its loaded-process state was reported as not_observable, so disk presence is not proof it is loaded.

Controller logs repeatedly contain main_rotation state=deferred error_type=RuntimeError. The incident registry's prior preflight record states the concrete rejection was "compiler changed: wait for the accepted prefix checkpoint before rollout". The release preflight deliberately protects accepted source bytes when the materializer fingerprint changes and the durable checkpoint is behind the accepted sequence. Do not bypass it or re-add legacy fingerprints merely to force a rollout.

Previously reported (not freshly re-read at this continuation) PG frontier was applied_seq=76652, projection_seq=76652, saved_seq=75790. The live values, exact checkpoint capture/readback receipt, accepted frontier and dirty/pending/outcome-unknown counts remain to be collected. The 862-sequence difference is a stale observation until confirmed against one consistent live receipt.

### 11.4 Independent mass-import dispatcher symptom

Task Launcher activity snapshot at 2026-12-29 18:33:30.472 UTC (60-minute window):

- 72 jobs total; book_import=18 (16 sent, 1 blocked, 1 queued).
- Shared book power: target_books 17, active_books 17, productive_books 0 over the last 8 minutes.
- Both devices online with commands enabled and runtime_integrity ok; both on identical revision 90eadd5943cb5a012596c2a46dd844cd922dbf61.
- Mayak: 6 book slots, shared_book_queue_eligible=0.
- Fregat: 11 book slots, idle at observation time, shared_book_queue_eligible=0.
- Shared book queue enabled, outbox_pending 0. Fregat's last reported job was 18:17:37 UTC; the dispatcher still reported zero eligible work.

This proves a concurrent scheduling/eligibility symptom: 17 registered books are marked active but none are productive in the 8-minute window, while neither online device is eligible to claim shared book work. It does not yet prove why eligibility is zero or whether the underlying cause is target readiness, import state, task registry state, or Launcher policy. Investigate it separately from WSS recovery and capture exact eligibility/reason details before changing queue semantics.

### 11.5 Page cache and remaining data-safety checks

The actual book_pages path already uses a lazy worker-local JPEG cache: render on first page request, persist page-{index}.jpg with metadata/hash, serve repeated reads from disk, and remove the temporary directory on worker close. No whole-book pre-render is required. The known residual is no byte-bounded LRU, so many pages/books can grow the temporary cache until worker teardown. This cache observation is historical code inspection, not proof it caused the current PG/import outage.

No checkpoint, PostgreSQL records, accepted source packets, writer generation, notebook version, or import records were modified in this continuation. Reads performed were provider status/log, host service/process/config/log probes, Launcher activity, startup_status, and book_ingest(status). The documentation and incident timeline are the intended writes.

## 12. Current closure criteria and next evidence

Keep this incident OPEN. Before production rollout or import retry:

1. Continue only the existing #517 identity and startup ref. Confirm PostgreSQL recovery read_ready=true, writer/snapshot generation, schema, applied/projection frontier, pending/outcome-unknown, and fresh heartbeat. If #517 fails, reconcile its provider/run and recovery job receipts before any replacement launch.
2. Obtain one same-time PG receipt with accepted_sequence, applied_sequence, projection_sequence, saved_sequence, dirty state, pending operations, outcome-unknown counts, checkpoint ID, capture/publish/readback proof. Explain whether new data was supposed to be checkpointed; do not infer "not saved" from an old UI timestamp alone.
3. Reconcile systemd MCP release CWD, PYTHONPATH, EnvironmentFile, RKB_RELEASE_SHA, loaded module path/hash and controller release. Use the supported release/deploy path only.
4. Keep the compiler checkpoint preflight intact. Establish an evidence-backed accepted-prefix compatibility proof or bring the required checkpoint current before deploying the new materializer. PR #1002 alone does not satisfy this gate.
5. For the 17 active import streams, measure exact per-book last advancement and queued/claimed/blocked reason codes, and establish why both devices report zero shared_book_queue_eligible. The target remains 22 effective streams (11 Mayak + 11 Fregat; at least 20 acceptable); count page advancement, not active slots.
6. Only after target is ready, resume the same existing ingestion IDs and previously rejected operations using their original idempotency identities. Never replay accepted pages or mint duplicate ingestion IDs.
7. Verify real source search/read, page TEXT APPLIED, PG durable state and checkpoint Saved/readback before declaring recovery.

Related documents: [restore context](../restore-context/rkb-bge-wss-import-restore-context-20261229.md) and [incident](./rkb-bge-wss-reconnect-import-degradation-20261229.md).

---

## Production deployment checkpoint — 2026-12-29 19:07 UTC

This section supersedes earlier deployment-state observations above. It records the MCP rollout of PR #1002, but it does **not** close the incident or prove that PostgreSQL/BGE/WSS/book import has recovered.

### PR #1002 and exact deployed source

- PR: https://github.com/onedayonemasterpiece/regional-knowledge-base/pull/1002
- Title: `Reject incompatible accepted packets as durable review outcomes`.
- Head: `9dfb4e018dd26af247f97439a0b886bf20881016`, branch `chatgpt/rkb-legacy-materializer-rejection-20261229`.
- Merged to `main`: `cbce85663228ed3b03741385e30d6e3d5c960fa7` at 2026-12-29 17:46:01 UTC.
- PR checks passed: Python 3.12, Python 3.13, actual-metadata; main CI passed Python 3.12 and 3.13.
- GitHub compare `9dfb4e0... -> cbce856...`: ahead_by=1, behind_by=0, files=[]; the merge commit has the identical source tree, with only merge-history difference.
- The already existing checkout `/home/dev/projects/rkb-materializer-rejection-wt` was reused; branch `chatgpt/rkb-legacy-materializer-rejection-20261229`, HEAD `9dfb4e018dd26af247f97439a0b886bf20881016`, clean and upstream-equal. No new checkout was created.
- `src/regional_knowledge/bge_channel.py` SHA256: `82ec7c43e0713aeb2604fe6f862d4859c841d0603df2af9b1a99c985fea6db3b`; `bge_resource_probe_coalesced` is present.
- Treat this checkout as a **pinned shared production source** while the release symlink references it. Do not edit it, switch its branch, or pull future commits in place. Any later source update needs an independently verified immutable release target.

### Production deployment receipt

- Release root: `/home/dev/.local/share/regional-knowledge-base/releases/cbce85663228ed3b03741385e30d6e3d5c960fa7`.
- Release `source` is a symlink to the existing clean checkout above. Root marker `RKB_RELEASE_SHA` contains `cbce85663228ed3b03741385e30d6e3d5c960fa7`; `runtime-source.env` records the release `PYTHONPATH` and SHA.
- A full archive extraction first failed with `Disk quota exceeded`. No space cleanup was performed. The partial extracted source was preserved as `source.partial` (1,160 entries); it is not used by the running service.
- Added systemd drop-ins `runtime963-merge-cbce856.conf` and `runtime964-release-env-cbce856.conf`. All previous drop-ins and EnvironmentFiles were preserved. Runtime964 explicitly sets `WorkingDirectory`, `PYTHONPATH`, and `RKB_RELEASE_SHA`; this was required because older explicit `Environment=PYTHONPATH=...` took precedence over the new EnvironmentFile.
- MCP user service restarted once after the override correction. PID changed `1763250 -> 1770092`; service active, `NRestarts=0`; WorkingDirectory, PYTHONPATH and RKB_RELEASE_SHA were checked in systemd and `/proc/1770092/environ`, and all resolve to `cbce856...`.
- Imported module origins for `regional_knowledge.server` and `regional_knowledge.bge_channel` resolve under `.../releases/cbce856.../source/src`.
- `GET http://127.0.0.1:8000/fast-tier/health` returned HTTP 200, but body was `{"configured":false,"ready":false,"retrieval_mode":"lexical_only"}`. Process-level MCP deployment is confirmed; BGE/retrieval readiness is **not**.
- BGE controller was not restarted: PID `3325359`, active, `NRestarts=0`.

### Current WSS/provider and import state

- Previously observed run `a03d35c2-75d9-4cec-bdf8-bf651ca79f2c`, provider version 518, was already terminal `ERROR`/expired before the MCP restart (controller journal at 2026-12-29 18:58:03 UTC). Do not use it as post-deploy reconnect evidence.
- The controller later reported new run `816255b5-857a-476e-a097-c930c67e9f02`, provider version 519. Latest observed phase remained `QUEUED` with `bge_provider_session_unknown`; no fresh `HEARTBEAT_ACK` was present in the complete 5-minute controller-journal search. WSS recovery remains **UNKNOWN / not yet confirmed**.
- Health response is not ready, and no new book page TEXT APPLIED / durable PG acceptance was verified. Do not claim import recovery from `/internal/import/activity` GET 200s.
- No exact same-time PostgreSQL accepted/applied/projection/saved/dirty/checkpoint receipt has been obtained in this deployment step. Checkpoint freshness and durable page outcome remain open.

### Workspace and continuity protection

- Primary checkout `/home/dev/projects/regional-knowledge-base` remains untouched. It is dirty on local `main` HEAD `2fe836d741b45c821fbc4ebca245c6e269e0855f`: tracked modifications include `AGENTS.md`, `src/regional_knowledge/server.py`, `tests/test_rkb_contour_import_mcp_contract_20261023.py`; untracked Hippel runtime artifacts are also present. Their owner/relationship is not established here; preserve them, do not clean, reset, stash, switch, or overwrite.
- Do not touch `/home/dev/projects/rkb-probe-burst-dedupe-targeted-wt`.
- The WSS incident docs branch was found to have a stale local ref (`576de7e...`) and a different fresh remote head (`45da6eefde39db4e0ffdfcf232d3fab61b8bf13c`); there was no dedicated local worktree in the registered worktree list. This documentation update is applied to the existing GitHub branch directly; do not checkout or push the stale local ref.
- Deployment task continuity: DevCoveer task `dvt_d78d3d5989b749dcb8ab747b46c64e1a`, completed 2026-12-29 19:07 UTC. Evidence SHA256 `fcdaba76cbaa8f3eb2ac5a8958f6e81661ed68aca602aa9f7323f65de3a0a909`. It is pending review, not product/incident closure.

### Next required actions

1. Reconcile provider version 519 and exact run `816255b5-857a-476e-a097-c930c67e9f02` through the existing controller/Kaggle ownership path. Do not restart the controller or create a parallel notebook just to force progress.
2. Establish WSS HEARTBEAT_ACK and PostgreSQL `read_ready=true` + same-time accepted/applied/projection/saved/dirty/checkpoint evidence. The 200 health response above is explicitly not sufficient.
3. Reconcile exact blocked/queued/claimed/accepted page outcomes for existing ingestion IDs, then verify TEXT APPLIED, PG durable apply, search/read, and checkpoint Saved/readback. Do not replay accepted pages or mint new ingestion IDs.
4. Only after target readiness, resume prior rejected/unfinished operations with their original ingestion and idempotency identities.
5. Keep incident OPEN until WSS stability, PostgreSQL readiness/durability, and sustained productive page advancement are independently verified.


---

## 13. Continuation update — 2026-12-29 19:17 UTC

This update supersedes earlier provider/release observations where newer evidence is available. Sections 11–12 and the 19:07 production checkpoint are retained as history.

### 13.1 PR #1003: narrow accepted-prefix rollout proof

- PR: https://github.com/onedayonemasterpiece/regional-knowledge-base/pull/1003
- Branch: chatgpt/rkb-prefix-checkpoint-safe-rejection-20261229
- Exact head: 6bf2fe6b998015e6ffd0fc4ed12f10724ac78180
- Existing checkout reused: /home/dev/projects/rkb-materializer-rejection-targeted-wt; branch created in this checkout, no new worktree created.
- PR adds a narrowly pinned checkpoint exception only for the exact typed durable rejection implementation. It verifies the complete notebook code bundle (all 154 code entries, unique names, file bytes/sizes/hashes and aggregate code-bundle SHA), critical worker/executor/recovery module SHA pins, controller-side notebook bundle builder and BGE controller SHA pins, and the proof helper SHA itself. Any drift returns false; the existing checkpoint/runtime-attested legacy guard remains in force. It is not a general checkpoint bypass.
- PR changes only:
  - src/regional_knowledge/kaggle_compute_rollout.py
  - scripts/production/deploy_story_registry.py
  - tests/test_compute_rollout.py
  - tests/test_deploy_story_registry.py
  - tests/test_native_source_worker_wiring.py
- Local targeted tests on exact PR HEAD:
  - 25 passed: rollout gate, deploy preflight, packet parallel tests.
  - 10 passed: worker typed rejection tests, including exact production reason accepted_native_materializer_unavailable.
  - 2 passed: PG rollback / UNKNOWN outcome tests.
  - git diff --check: exit 0.
- GitHub at 19:17 UTC: actual-metadata=success; launch-envelope run 52593479089=success; Python 3.12 job 162740708064=in_progress; Python 3.13 job 162740708487=in_progress; CI run 52593479142=in_progress. PR remains OPEN; do not merge until both Python jobs complete successfully.

### 13.2 Exact cause of the recurring production rotation deferral

New direct filesystem evidence resolves a previously ambiguous main_rotation state=deferred error_type=RuntimeError:

- MCP systemd WorkingDirectory is configured as /home/dev/.local/share/regional-knowledge-base/releases/cbce85663228ed3b03741385e30d6e3d5c960fa7/source.
- That path is a symlink to /home/dev/projects/rkb-materializer-rejection-wt; os.path.samefile() returned true. The running MCP PID 1770092 has the same resolved /proc/1770092/cwd.
- The target checkout is clean, branch chatgpt/rkb-legacy-materializer-rejection-20261229, HEAD 9dfb4e018dd26af247f97439a0b886bf20881016, and remains a shared pinned production source. Do not edit, switch, pull, clean, reset or stash it.
- /home/dev/projects/rkb-materializer-rejection-wt/.rkb-release-sha is absent. The path .../releases/cbce856.../source/.rkb-release-sha is also absent (same symlink target).
- Separately, systemd EnvironmentFile and /proc/1770092/environ expose PYTHONPATH=.../cbce856.../source/src and RKB_RELEASE_SHA=cbce856.... These are environment markers, not the filesystem marker required by materialize().
- Exact source contract in scripts/production/deploy_story_registry.py::materialize(): if source/.rkb-release-sha contains the exact requested SHA, reuse; if source exists but that file is absent or mismatched, raise RuntimeError("release path exists with a different marker"); only a previously absent source path is populated from immutable git archive and receives the marker.
- Therefore the existing cbce856 release alias is not a complete materialized release. The systemd env can be aligned while the file marker remains absent; this explains why the old automatic rotation can repeatedly defer before it updates the BGE controller. Do not create the missing marker by hand or re-label the symlink; that would falsely attest an immutable release.
- The root checkout /home/dev/projects/regional-knowledge-base remains untouched and dirty (local main HEAD 2fe836d741b45c821fbc4ebca245c6e269e0855f; modified AGENTS.md, src/regional_knowledge/server.py, tests/test_rkb_contour_import_mcp_contract_20261023.py; numerous untracked Hippel runtime artifacts). It must not be checked out, reset, cleaned, stashed or edited. The root .venv/bin/python exists (symlink to /usr/bin/python3.14).
- The safe way out is the standard guarded deployment script from the focused PR #1003 checkout, once merged and the existing #519 owner/run is terminal/reconciled. Its ROOT points to the dirty root repository only for immutable Git object lookup/archive; fetch refs there only, do not modify working files. The new deployment SHA will materialize into a previously absent release directory with its proper file marker, then configure both MCP and BGE controller together. Use the script's normal backup, import verification, compiler preflight, service health/PID verification and rollback. Do not alter the old symlink or use a manual systemctl/env bypass.

### 13.3 Current provider/run and book status

- Current official Kaggle status for zigomaro/rkb-bge-m3-cpu: KernelWorkerStatus.RUNNING; exact current run is 816255b5-857a-476e-a097-c930c67e9f02, provider version 519.
- Startup ref rkb:startup:v1:fcf33422-0c44-4b16-a299-beecb1068d35 at 19:17:31 UTC: pending / target_warming, provider_version 519, connection_generation 1, heartbeat age 14.153 s, read_ready=false, reason notebook_not_ready.
- Host MCP journal shows outgoing HEARTBEAT_ACK for this run at 19:15:33, 19:15:53, 19:16:13 and 19:16:33 UTC. This is a live channel signal, not PG recovery/readiness.
- Version-specific source for #519 was pulled through the official Kaggle CLI. Its critical manifest remains the faulty mixed bundle:
  - kaggle_source_batch.py: SHA f334d8a62309badc40df1e5371ec9793efb2568a2cd6383c53db88906a89af5a, size 6944.
  - kaggle_source_materializer.py: SHA b1d975734b8efa5a6b4cd9133e6643e392421312b3e04b664bc808270dbdb534, size 47939.
  - kaggle_source_commands.py: SHA 2600e5638e4aeb500df5b77a4a9ba95a2e570ce93f1fbd8a7675a85bc2ff2130.
  - kaggle_target_runtime.py: SHA 705beddf6b691b2f39d7560b54121bea8d74297334648a53ab8372d393f02e13.
  - kaggle_recovery_phases.py: SHA 1960aa439fa99577018db3e8713ea8aa1b1542ba3d14f5d179d897eadad03382.
- #517/#518/#519 source script files are 756732 bytes but have different whole-script SHA because run-specific script content differs. The critical module hashes above are the stronger identity evidence. #519 still has the same stale batch/materializer modules as #517/#518. Do not treat RUNNING or HEARTBEAT_ACK as recovery success.
- Existing ingestion IDs were rechecked at 19:13 UTC and all remain processing / Target warming / next_action=wait / no cursor: Baltic 9719f91b-1c1f-4f22-a04d-457c410e9ff9, e193 e193a73e-3a2b-423f-bad8-bbd3bd5201e2, Statistisch ce12c452-c692-4977-a295-f7482f112525, Beiträge Bd.4 a4d881b1-72a1-40e5-a595-0d580b20c5f1. No pages resent and no new ingestion created.
- Do not restart the controller or push a parallel kernel while #519 is active. Reconcile this exact run, then let the corrected controller/bundle take over through the normal guarded path.

### 13.4 Next action order

1. Poll PR #1003 CI until Python 3.12 and 3.13 are terminal; inspect failed logs if either fails. Merge only with all required checks green.
2. Fetch origin/main in the dirty root checkout only (refs/objects, no checkout); verify all original tracked/untracked changes remain byte-identical.
3. Reconcile #519 to a terminal/readiness outcome. If still running, do not interrupt it merely to accelerate deployment; collect fresh exact run/startup receipts.
4. Run the new guarded deploy script from the PR #1003 focused checkout against the merged immutable SHA, with --apply --with-bge-controller. Do not add a marker to the old symlink, change WorkingDirectory manually, or bypass the checkpoint proof.
5. Verify the newly materialized release has its own .rkb-release-sha; MCP and BGE controller both point to that same path/SHA, imported module origins match, and each PID/CWD/Environment is verified.
6. Verify new Kaggle artifact hashes match the pinned full code bundle; then confirm PostgreSQL read_ready=true, schema, writer/snapshot generation, accepted/applied/projection/saved sequence, dirty/pending/outcome-unknown counts, checkpoint capture/publish/readback, and fresh heartbeat in one coherent receipt.
7. Only then resume the same original four ingestion IDs and rejected operations using their original idempotency identities. Verify exact TEXT APPLIED, PG durable apply, search/read and Saved/readback. No duplicate page application or ingestion IDs.
8. Investigate the independent Launcher eligibility symptom separately; target remains 22 productive readers (11 Mayak + 11 Fregat; 20 minimum), measured by page advancement, not active slots.
