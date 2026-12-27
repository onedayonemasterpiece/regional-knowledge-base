# Инцидент: длительный запуск RKB / остановка поиска и импорта

**Статус:** открыт, критический.  
**Последнее обновление:** 2026-12-26.  
**Сервис:** Regional Knowledge Base (RKB), BGE Kaggle worker, DevCoveer controller/broker, PostgreSQL snapshot restore.  
**Production:** повторяющийся цикл Kaggle BGE без подтверждённого сохранения нового checkpoint; пользовательский снимок на 2026-12-26: rkb-bge-m3-cpu #481 Failed, #482 Queued, при этом отдельный rkb-vk-comments-monitor #31 Successful. Это не доказывает готовность BGE/PG и требует проверки текущих provider/runtime receipts.

**Документ — основная память расследования.** В новом окне сначала прочитать этот файл и сверить актуальные production/runtime receipts. Не пересказывать расследование с нуля и не считать этот документ доказательством состояния после даты последнего обновления.

## 1. Цель и критерий восстановления

Устранить причину того, что с декабря 2026 года запуск Kaggle/BGE стал существенно медленнее, чем раньше, и вернуть RKB в рабочее состояние.

Критерий успеха — не зелёный CI и не сам факт старта PostgreSQL, а подтверждённая работа production:
- успешный поиск;
- успешное продолжение импорта книги;
- видимая цепочка от запуска worker до READY и выполнения реальной работы;
- отсутствие многоминутных необъяснённых пауз.

Пользователь сообщает, что сейчас импорты и поиски фактически остановились. Это критическая деградация продукта.

## 2. Обязательное правило расследования: devserver-simplicity

Источник: https://github.com/onedayonemasterpiece/codex-devcoveer-mcp/blob/main/skills/devserver-simplicity/SKILL.md

Для этого инцидента:
1. Не добавлять timers, watchdogs, retries, polling loops, gates, modes, state fields, очереди, сервисы или recovery paths без измеренного дефекта и объяснения, почему существующий механизм его не покрывает.
2. Не лечить отсутствие наблюдаемости новыми ветвями поведения. Сначала использовать существующие логи и источники истины; если данных действительно не хватает — добавить минимальное логирование в уже существующий путь.
3. Не называть гипотезу root cause. Для каждой причины нужны конкретный лог/измерение и привязка к одному run_id.
4. Одна причина — одна узкая правка — один различающий тест. Предпочитать удаление неверного ожидания/ветви усложнению штатного процесса.
5. CI, открытый PR, созданный commit и локальные тесты не означают, что исправление установлено или работает в production.

**Не повторять предыдущую ошибку:** не запускать новую волну «улучшений устойчивости», пока не разложен по времени один реальный production-запуск и не доказано, какой компонент съедает время.

## 3. Зафиксированные пользовательские симптомы и логи

### 3.1. Общая динамика

- Пользователь сообщает, что раньше notebook запускался быстрее, а существенное ухудшение появилось в декабре 2026 года.
- Ухудшение касается не только первичного старта BGE: RKB сейчас не обслуживает нормальный поиск/импорт.
- Точная дата начала регрессии и последний заведомо быстрый успешный запуск пока не установлены.
- Версии Kaggle #472, #473 и #474 пользователь показывал как одновременно падавшие/долго работающие. Это версии notebook, не commit приложения.

### 3.2. Kaggle version #473 — подробный лог

Run ID: 39bdb595-4705-4dc5-960c-e57586ad1173.

| Событие | Время от старта |
|---|---:|
| bge_standby_wait | 1.2 с |
| HTTP 502 при observation | 397.4 с |
| HTTP 502 при observation | 427.7 с |
| bge_standby_activated | 458.0 с |
| WSS connected / welcome | 458.9–459.1 с |
| Stage 0 download | 37.69 с |
| Stage 0 install | 19.70 с |
| tokenizer/model load завершён | 575.8 с |
| native_pg_restore_startup state=ready | 1032.1 с |
| Последний присланный статус | Running, 1042.5 с |

Наблюдения:
- До активации прошло около 457 секунд. В логе есть два HTTP 502, но нет результата каждой попытки и нет server-side подтверждения, дошли ли запросы до ASGI route.
- После завершения tokenizer/model load на 575.8 с до native_pg_restore_startup на 1032.1 с прошло **456.3 секунды**. Этот промежуток не объяснён присланным логом.
- native_pg_restore_startup elapsed_seconds=0.748 измеряет ожидание доступности socket/process PostgreSQL, а не весь snapshot restore. По коду после этой записи ещё выполняются проверки identity/cursor и upgrade, а затем recovery phases и итоговая готовность target.
- Следовательно, эта запись не доказывает, что весь RKB стал READY за 0.748 с.
- Stage 0 и tokenizer/model load в этом запуске заняли суммарно около 103 секунд после активации. Они не объясняют 457 секунд standby и отдельный 456-секундный интервал после tokenizer.

### 3.3. Kaggle versions #472 и #474

- Пользователь сообщил: #472 — Failed; #474 — Running примерно 5 минут; #473 — Running примерно 15 минут (значения приведены из сообщения пользователя на тот момент).
- В предыдущем обсуждении фигурировала ошибка snapshot_transfer_download_unavailable для одного из запусков. Её точная привязка к #472/run_id и полный provider output в этом документе не сохранены. **Не считать это установленной причиной падения #472, пока не извлечён именно его полный лог.**
- Не смешивать логи разных версий и запусков только потому, что они относятся к одному notebook slug.

## 4. Что установлено по коду — и чего это НЕ доказывает

Ниже — результаты чтения репозитория и draft PR #969. Это свидетельство о коде на ветке, не свидетельство о production runtime.

### 4.1. Standby / activation

Существующий worker при wait_for_activation опрашивает /activation и до положительного ответа не продолжает обычный запуск. В queue есть решение, разрешающее successor активироваться только при определённом состоянии текущего writer/predecessor. Поэтому возможен сценарий, когда Kaggle CPU allocation уже занят, а notebook ещё ожидает, пока controller/broker разрешит активацию.

В #473 ожидание заняло около 457 секунд и сопровождалось двумя 502. Это реальное наблюдение, но пока неизвестно:
- были ли остальные ответы HTTP 200 с activate=false;
- какое фактическое состояние current/successor было в SQLite на каждой попытке;
- сколько занимали controller loop, SQLite transaction и queue activation decision;
- вернулся ли 502 от приложения, reverse proxy или до входа в процесс.

**Приоритет расследования высокий:** DevCoveer controller/broker и существующая activation gate. Это ещё не доказанная первопричина всей декабрьской регрессии.

### 4.2. Snapshot transfer / ticket lifetime

В коде на PR-ветке найдены несовпадающие пределы:
- restore configuration допускает до 900 секунд;
- S3 signed snapshot GET ticket создавался с жёстким пределом 600 секунд;
- отдельный Kaggle Dataset GET ticket также создавался с expires_at = now + 600;
- transfer использует меньшее из собственного timeout и оставшегося времени ticket.

Это подтверждённая несогласованность параметров в коде. Она может приводить к истечению ticket во время долгого запуска, особенно если ticket выдаётся до фактического скачивания. Однако время выдачи конкретного ticket для #472 не зафиксировано, поэтому причинная связь не доказана.

В PR-ветке я изменил оба issuer, чтобы lifetime следовал restore config, и добавил диагностику transfer. Эти изменения не были развёрнуты в production и не объясняют старые пользовательские логи.

### 4.3. Snapshot restore / PostgreSQL

По #473 известны два больших интервала:
- около 457 секунд до standby activation;
- около 456 секунд от окончания model/tokenizer load до отметки о запуске PostgreSQL.

Второй интервал может включать ticket issue, snapshot download, hash, unpack, pg_verifybackup, workspace preparation и другие этапы до запуска PostgreSQL. Присланный лог не позволяет разделить их.

Размер PostgreSQL, размер archive/unpacked tree, время сетевой передачи, disk free и реальный CPU/I/O пока не сопоставлены с прошлым успешным запуском.

### 4.4. SQLite / controller

Рост локальной SQLite, блокировки/ожидания транзакций и медленный DevCoveer controller — гипотезы пользователя, требующие измерения. Ни размер SQLite, ни длительность конкретного queue transaction, ни lock contention пока не измерены для проблемного запуска. Не объявлять SQLite причиной только по факту наличия локальной БД.

### 4.5. Регрессия декабря

Нет сопоставимого набора:
- последнего быстрого успешного запуска до декабря;
- первого медленного запуска;
- одинакового размера snapshot, Dataset version, версии notebook/runtime и состояния DevCoveer;
- времени каждой общей стадии.

Без этого нельзя объяснить, что именно изменилось в декабре: данные/архив, controller, Kaggle environment/provider, ticket lifetime, runtime dependency, расписание/конкуренция или несколько факторов.

## 5. Production и статус изменений на момент записи

### 5.1. Важное разграничение

Пользовательские логи #472/#473/#474 были получены **до** изменений, обсуждавшихся в PR #969. Они не могли показать эффект этих изменений.

PR #969 на момент последней проверки:
- URL: https://github.com/onedayonemasterpiece/regional-knowledge-base/pull/969
- state: open, draft, не merged;
- head: 57a063d7c9addd25cb9eebb0fb57d456c759986d;
- base: df9f38ced3dc8ab74d8c1172eb0020f1b43b94d1;
- 53 commits, 21 changed files, +737 / -95 строк;
- CI на последнем просмотре был queued; результата прохождения для этого head ещё не было.
- Production deployment и runtime proof отсутствуют.

PR description на момент проверки был устаревшим и продолжал обещать 10-минутный standby timeout, хотя код на head уже был изменён на бесконечное ожидание. Само по себе это показывает, что описание, diff и фактическое намерение разошлись.

### 5.2. Изменения в PR, не считать production fix

В PR последовательно добавлялись:
- перевод второго слота с parked writer successor на отдельный compute-only helper;
- новая логика retirement/terminal-proof/provider fencing и последовательность освобождения слота;
- 10-минутный timeout standby, впоследствии удалённый после возражения пользователя;
- 16-минутный no-progress timeout recovery, впоследствии превращённый в диагностический лог без отмены ожидания;
- подробные activation и snapshot restore/download logs;
- согласование 600/900-секундного ticket lifetime в S3 и Dataset путях;
- дополнительные тесты этих изменений.

Этот набор **не прошёл production-проверку** и выглядит чрезмерно широким относительно пока не локализованного дефекта. Не продвигать его целиком только потому, что изменения уже написаны. Сначала заново проверить каждое изменение по devserver-simplicity, удалить недоказанные механизмы и разнести причинно независимые дефекты.

## 6. Приоритетные гипотезы

| Гипотеза | На чём основана | Что подтвердит / опровергнет |
|---|---|---|
| DevCoveer controller/broker или upstream path задерживает activation | #473 ждёт около 457 с; в логе два HTTP 502 | Сопоставить тот же run_id и timestamps в Kaggle и существующих логах DevCoveer; выяснить, дошёл ли каждый запрос до route и сколько занял queue decision |
| Successor ждёт освобождения текущего writer | В существующем коде activation gate зависит от current/successor state | На каждом poll увидеть current_run, successor, predecessor status/launch state и реальный ответ activation |
| Snapshot ticket истекает до/во время download | В коде обнаружен 600-секундный предел при restore до 900 с | Для одного запуска зафиксировать ticket-issued time, remaining TTL на первом GET, время model load и реальный download outcome |
| Snapshot download / verify / unpack стал долгим | В #473 есть необъяснённые около 456 с до PG process start | На том же run_id получить archive size, bytes, скорость, hash, unpack и pg_verifybackup durations |
| PG restore или replay стал дороже из-за выросшего объёма | Ранее restore занимал меньше времени; #473 остаётся Running | Сравнить archive/unpacked sizes, applied sequence/journal tail, PG recovery timings с последним успешным baseline |
| SQLite/controller contention | Гипотеза пользователя о выросшей SQLite | Измерить размер БД и длительность реальных queue operations/lock waits на DevCoveer; не оптимизировать до измерения |

Не складывать эти гипотезы в одну «общую проблему прогрева». Это разные границы, и каждая должна получить своё наблюдение.

## 7. Порядок расследования

1. **Зафиксировать текущую production картину**: точные Kaggle version/run_id и полный output для каждой активной/упавшей сессии; реальное состояние MCP/API, поиска и импорта. Не выводить состояние сервиса из статуса notebook.
2. **Восстановить одну сквозную временную шкалу по одному run_id** из уже существующих логов: controller launch/claim → activation request/response → WSS attach → ticket issue → snapshot GET → bytes complete → hash/unpack/pg_verifybackup → PostgreSQL start → recovery finish/READY → первый успешный search/import.
3. Если логов существующего пути достаточно — ничего не добавлять. Если конкретная граница действительно не наблюдаема, добавить минимальную запись в существующий logger/route с run_id и длительностью; не добавлять новый мониторинг/очередь/службу.
4. Измерить DevCoveer SQLite и controller latency на проблемном окне. Сопоставить с нормальным запуском до декабря, если сохранились данные.
5. Сопоставить объём/версию snapshot и recovery tail с последним быстрым успешным стартом.
6. Только после локализации — одна минимальная правка на одну подтверждённую причину, один различающий тест. Затем обычный review/merge/deploy.
7. Production успех подтверждать запуском новой версии, логом того же этапа и успешной реальной операцией поиска и импорта.

## 8. Что запрещено считать успехом

- Новый commit или изменённый notebook source.
- Открытый/обновлённый PR.
- Успешный CI.
- native_pg_restore_startup state=ready без завершения оставшихся recovery phases и проверки RKB READY.
- bge_standby_activated без последующего WSS attach, READY и реального BGE job.
- Kaggle version в состоянии Running.
- Добавленное логирование без production запуска, который его использовал.
- Исправление ticket TTL без доказательства, что именно этот ticket был причиной конкретного падения.
- Отмена/истечение локальной queue lease без доказательства фактического завершения Kaggle execution.

## 9. Текущие решения

- Десятиминутный предел ожидания standby отклонён пользователем. Он не должен возвращаться: такой предел мог бы превращать задержку в отказ запуска. В PR-ветке он уже удалён, но production не менялся.
- Шестнадцатиминутный watchdog, отменяющий READY wait, также не является принятым решением. В PR-ветке он превращён в диагностическую запись без отмены; не возвращать автоматическое прекращение живого восстановления.
- Пользователь не давал согласия на новую архитектуру контроллера, новые сервисы или дополнительный recovery framework.
- Никакой PR по этому инциденту не считается production fix до успешной runtime-проверки.

## 10. История документа

### 2026-12-25 — первоначальная регистрация

- Зафиксирована критическая деградация: пользователь сообщает, что поиск и импорт RKB не работают.
- Зафиксированы пользовательские логи Kaggle #472/#473/#474 и подробная шкала #473 (run_id указан в §3.2).
- Зафиксированы две крупные паузы в #473: standby до 458 с и интервал 575.8–1032.1 с до запуска PG.
- Выявлена несогласованность lifetime GET-ticket: 600 секунд против restore config до 900 секунд, включая S3 и Dataset code paths. Причинность для #472 не доказана.
- Выявлено, что ранее созданный PR #969 не был merged/deployed; при этом в нём накопилось 53 commits / 21 files / +737/-95 lines. Это признано избыточным и недостаточно привязанным к production root cause.
- Предыдущий агент ошибочно предложил десятиминутный standby timeout и 16-минутный watchdog. Пользователь отверг первый; второй не должен отменять прогрессирующую операцию.
- Следующий этап — не очередное расширение PR, а восстановление сквозной временной шкалы на production и измерение DevCoveer/controller/SQLite и snapshot path.

## 11. Дополнение по тому же run #473 — 2026-12-25, после лога 2139 с

**Run ID:** 39bdb595-4705-4dc5-960c-e57586ad1173. Это тот же Kaggle #473, а не новый запуск.

### 11.1. Сверка времени с реальным журналом DevCoveer

- Kaggle Python start timestamp: 1798193919.368 = 10:18:39.368 UTC.
- Пользовательский снимок Running for 2139.3s соответствует примерно 10:54:18.7 UTC.
- В системном журнале действующего regional-knowledge-base.service уже в 10:54:41 UTC появились recovery_phase_queued / recovery_phase_dispatch для того же run_id и phase=apply; затем приходили receipts, status=accepted, и RESULT_ACK отправлялся обратно ноутбуку.
- Следовательно, тишина в Kaggle output не означала, что процесс полностью бездействует. Прогресс этой части recovery виден в DevCoveer journal, а не в пользовательском output ноутбука.
- До 11:00:19 UTC в двух раздельных видимых фрагментах journal насчитывается не менее 50 завершённых apply с accepted receipts. Это нижняя граница по доступным фрагментам, не полный размер replay.
- В первом фрагменте многие apply занимали около 0.2–0.7 с, отдельные — около 10–16 с. В последнем фрагменте наблюдалась операция total_ms=15794.887; ещё 13 apply были приняты в коротком хвосте 10:59:24–11:00:02 UTC.
- В последнем извлечённом журнале по этому run нет finish и snapshot_recovery_verified. На момент последней записи 11:00:19 UTC RKB target ещё не подтверждён как READY. Read attempts в 10:59–11:00 продолжали завершаться как status=pending, reason=target_warming, при этом backend_elapsed_ms составлял примерно 46–89 ms. То есть DevCoveer API отвечал быстро, но поисковый target ещё не был доступен.
- В controller log provider version #473 продолжала наблюдаться как RUNNING в повторных чтениях. Это не доказывает READY, но согласуется с живой сессией.

### 11.2. Что делает recovery после старта PostgreSQL

По production release SHA 62d9700ad41949c8612ccd3b6fb69f8ac54b7b0d:

1. native_pg_restore_startup state=ready печатается, когда запущенный PostgreSQL process впервые принимает соединение. Его elapsed_seconds=0.748 — время именно этого ожидания, не всего восстановления.
2. После этой записи NativeSnapshotFactory._prepare() ещё проверяет system identity, исходный writer generation, database generation и applied cursor.
3. Затем выполняется _upgrade_restored(): сверка pgvector version, при необходимости upgrade extension, configure_migration_defaults(), kaggle_schema_migrate.migrate() и повторный native probe schema/cursor/readiness.
4. Только после возврата из prepare контроллер начинает последовательный replay принятых journal commands через phase=apply. В коде PhysicalSnapshotRecovery.recover() каждый command проверяется, отправляется на native worker, получает receipt, и только потом следующий command проходит ту же цепочку. После всего хвоста выполняется finish, затем проверка initialized capability.

Таким образом, между PostgreSQL startup event 10:35:51 UTC и первым видимым apply 10:54:41 UTC лежит около 18 минут 50 секунд. Временная граница локализована: это post-start часть prepare до начала replay. Наиболее конкретный участок кода-кандидат — _upgrade_restored() и соседние identity/cursor/probe проверки. Но причина внутри этого участка пока не измерена: нельзя утверждать, что виноваты миграции, пока не установлено, выполнялись ли pending SQL migrations и сколько занял каждый запрос.

В доступных production logs для этого run не найдено ни schema_migrate applying/committed, ни snapshot_recovery_verified. Это не доказывает, что миграции не выполнялись: Kaggle worker не печатает отдельные явные stage markers для каждого подэтапа после native_pg_restore_startup.

### 11.3. BGE-векторизация во время replay и второй notebook

По production code того же release:
- BgeQueue.ready_compute_slots() считает только запуски с compute_only=1, status='ready', активным каналом и provider version.
- Production controller того релиза резервирует обычного writer successor; он не переводит этот слот в dedicated compute_only через reserve_compute().
- Во время source-command/recovery apply Kaggle worker может запрашивать дополнительные BGE-векторы по WSS как SOURCE_VECTOR_REQUEST.
- Если ответ от remote compute отсутствует/равен None, существующий SourceVectorChannel.assignment() переключается на локальный encoder текущего Kaggle worker. Это штатный fallback, а не ожидание с бесконечным блокированием.
- В server journal для run #473 насчитано 23 исходящих SOURCE_VECTOR_RESULT frame за последний изученный фрагмент. Журнал не содержит значения vector/null для этих кадров; поэтому фактическое количество локальных fallback пока не доказано.

Это объясняет, почему наличие SOURCE_VECTOR_RESULT в server journal само по себе не означает, что второй notebook реально вычислял векторы. Для подтверждения нужны либо существующие логи source_vector_result outcome=computed/cache, либо точное значение результата каждого запроса. В доступных фрагментах этого нет.

### 11.4. Вывод после нового evidence
Подтверждено:
- worker #473 был подключён к DevCoveer WSS и выполнял последовательный replay;
- replay продолжался спустя пользовательский снимок на 2139.3 с;
- поисковые запросы в это время быстро получали target_warming, а не зависали внутри API;
- Kaggle output молчал потому, что значительная часть живой работы шла через WSS и отражалась в серверном журнале;
- PostgreSQL startup event не равен завершению восстановления;
- второй notebook в текущем production-коде не является dedicated compute-only worker.

Пока не подтверждено:
- сколько всего команд осталось в tail и сколько уже применено относительно base snapshot cursor;
- сколько из 23 vector requests завершились remote-compute, а сколько fallback локально;
- какой именно подэтап prepare занял 18m50s между PG startup и первым apply;
- завершился ли этот run после последней записи 11:00:19 UTC и стал ли RKB READY.

Следующий диагностический приоритет — получить точный base cursor/current accepted head и общий replay count, а для одного конкретного source vector request различить remote computed/cache и local fallback. Параллельно надо установить время/результат _upgrade_restored() в этом run, не меняя его поведение и не добавляя новый watchdog. Не считать текущие PR-изменения production доказательством: этот run выполнялся на старом deployed release.

## 12. Сверка для независимого окна Slack — 2026-12-25, 11:06 UTC

### 12.1. Фактическое состояние двух runs

- #473 / run 39bdb595-4705-4dc5-960c-e57586ad1173 / provider v473: controller продолжал наблюдать RUNNING. MCP journal подтверждает WSS generation=2; между 11:03:52 и 11:04:20 UTC шесть read attempts закончили со status=ok и executed_branches=[lexical,dense]. Это реальный признак восстановленного поиска, не просто provider RUNNING.
- Тот же run оставался подключённым к MCP как минимум до 11:06:16 UTC: generation=2 получил/отправил HEARTBEAT_ACK, а snapshot_status recovery operations получали accepted receipts. В доступной последней выборке не было target_warming. Выборка journal была truncated, поэтому точный момент READY/finish и полное число операций по ней не утверждать.
- #474 / run 9c02574f-882f-4dad-9659-de589be80d9f / provider v474: controller продолжал видеть RUNNING, но в доступной MCP выборке по этому run нет recovery dispatch, WSS read, search или других операций. Controller ранее явно зарезервировал его как writer successor predecessor #473. Это parked successor, не compute-only worker.
- Kaggle API read-only exact-version status v473/v474 возвращает Unauthenticated. Физический terminal/readback receipt недоступен; ни одну из этих сессий не отменяли и не объявляли terminal.
### 12.2. Основная гипотеза и сильнейшая альтернатива

**Основная гипотеза для idle v474:** он не завис внутри model/PG. Старый production controller выдал второй notebook как writer successor; worker выполняет unbounded wait_for_activation до WSS attach/model loading. Его запуск зависит от передачи роли после predecessor. Два HTTP 502 — transient broker observation failures, но они не объясняют саму длительную блокировку так хорошо, как ownership gate. Сильные факты: bge_successor_reserved(predecessor=#473), bge_dispatched(v474), dataset preflight ready, repeated provider RUNNING и полное отсутствие MCP activity для v474.

**Сильнейшая альтернатива для 18m50s gap у #473:** после native_pg_restore_startup первый apply появился только около 10:54:41 UTC. Это ограничивает паузу post-start частью NativeSnapshotFactory._prepare(), но не доказывает конкретно SQL migrations. Задержка могла быть в Dataset signed GET, распаковке, pg_verifybackup, запуске/проверке PG или _upgrade_restored (pgvector/schema migration/probe). Старый production worker не логировал эти внутренние этапы достаточно подробно.
Отдельная вторичная находка: production controller не смог автоматически перейти на новый main в pre-launch main_rotation; в логах есть deferred FileNotFoundError и RuntimeError. На момент проверки controller всё ещё исполнялся из старого release 62d9700…, а MCP — из release c8f6f28…. Следовательно, PR #969 не был production deployed и не мог изменить эти два runs.
### 12.3. PR #969 — проверка именно актуальной головы

- PR открыт и draft, 53 коммита, 21 файл, +737/-95. Актуальная ветка содержит поздние изменения прогресса скачивания/pg_verifybackup и broker activation.
- CI на текущей голове: actual-metadata PASS; Python 3.12 и 3.13 пока QUEUED. Предыдущий прогон на более раннем SHA 06d841… завершился 9 failed / 4568 passed / 42 skipped; основные причины были bootstrap_timing_identity и provider terminal reconciliation. Эти падения нельзя приписывать текущей голове без нового CI.
- Описание PR устарело относительно его последних коммитов: оно всё ещё обещает 10-minute standby timeout и 16-minute no-progress expiry. В текущем коде standby остаётся ожидающим predecessor; 16 минут — diagnostic-only порог с note=diagnostic_only_no_cancellation. Перед review описание должно соответствовать этому поведению.

### 12.4. Минимальные проверки, различающие причины

1. Для следующего нового run использовать уже добавленные в текущую голову PR метки одной временной шкалы: native_snapshot_download_start/response/progress/complete; pg_verifybackup stage start/complete; native_pg_restore_process_start/startup; native_recovery_phase_start/complete/failed по prepare/apply/finish. Вычислить exact длительность между метками. Это различит медленный download/unpack/PG verify от migrations/probe и replay, без новых сервисов.
2. Для v474 смотреть broker activation start/result/reason по тому же run_id. Повторяющийся predecessor_serving / predecessor_terminal_receipt_pending при отсутствии ATTACH/WSS доказывает ownership wait; HTTP 502 сам по себе — только неуспешная попытка наблюдения.
3. Для compute-helper проверить уже существующий ready_compute_slots и один source_vector_request: есть ли compute_only worker и появился ли source_vector_result outcome=computed/cache либо local encoder fallback. Сам факт SOURCE_VECTOR_RESULT в server log не доказывает, что вектор вычислил второй notebook.
4. Не отменять v474 и не освобождать физический slot по локальному expiry: нужен точный provider terminal receipt или явная ручная/provider отмена. Kaggle status сейчас недоступен из-за Unauthenticated.

Итог: idle #474 объясняется ролью successor существенно лучше, чем гипотезой model startup stall. Для #473 поиск фактически заработал на WSS generation 2; конкретный владелец прежнего 18m50s post-PG gap остаётся неустановленным, пока нет внутренних stage timings нового instrumented worker. PR #969 улучшает возможность различить этапы, но ещё не прошёл текущие pytest checks и не установлен.

---

**Для следующего окна:** начни с этого документа; проверь, не обновился ли production status и PR #969; сохрани пользовательские новые логи в секции истории. Не повторяй старые выводы без проверки их источника. Не переписывай всю архитектуру и не начинай новую пачку кода, пока нет одной доказанной первопричины.

## 13. Продолжение импорта существующей книги — 2026-12-25

**Источник:** `Die Entwicklung Königsbergs i. Pr. zu einer modernen Großstadt in der Weimarer Republik` (Andreas Kurt Borm, 2016).  
**document_id:** `9880fc02-c2b0-44a0-a70d-e8526a7de819`  
**ingestion_id:** `e193a73e-3a2b-423f-bad8-bbd3bd5201e2`

### 13.1. Авторитетное состояние до попытки продолжения

- `book_ingest(status)` вернул `state=needs_review`, `next_action=continue_tail`, `next_cursor=136`.
- Незакрытый точный хвост: принятая физическая страница 134, `region_key=p134_quote_tail`, диапазон Unicode offsets `[0,13)`, source hash `32c584cbf5d6917c8d55271f7523f6f440ad45cd01fd504ec48f957724f2d3c5`.
- `source_archive_status=verified`; `document_id` и ingestion совпадают с точным названием книги в каталоге.
- `book_find(view=units)` показывает, что глава 5 уже открыта, §5.2 открыт, а следующий напечатанный раздел на выдаваемой странице начинается с §5.3. Поэтому продолжение должно сохранить текущий ingestion и поставить boundary перехода на проверенной странице, а не создавать новый импорт.

### 13.2. Проверенные страницы и попытки записи

- `book_pages(batch_size=4)` фактически выдавал по одной странице за вызов. В этой сессии визуально просмотрены физические страницы 136–140 (печатные 130–134); для первой продолженной страницы зафиксирован именно хвост предыдущей принятой страницы.
- Четыре новые страницы 136–139 были собраны в один ограниченный stage-пакет с полными транскрипциями, сохранёнными сносками, межстраничными span refs и ссылками на уже существующие записи книги. Страница 140 оставлена для следующего пакета, поскольку список участников совещания на стр. 133 продолжается через перенос `Stadtbau-/rat`.
- Первый stage-запрос с повторным `source_import.research` был отклонён валидацией `source_import.*:value_error`; запись не состоялась. Для уже существующего ingestion повторная декларация source_import была убрана.
- Следующий stage-запрос без source_import дошёл до доменного обработчика и вернул `status=unavailable, reason=source_history_unavailable, error_class=domain`.
- После ошибки повторный `book_ingest(status)` вернул без изменений тот же `needs_review / continue_tail`, тот же курсор 136 и тот же хвост стр. 134. Новые страницы не приняты; частичного stage, новых SEM chunks или смены ingestion не наблюдается.

### 13.3. Вывод и безопасное продолжение

- Это подтверждённый блокер именно пути `book_ingest(stage)` для данного активного ingestion: backend не смог разрешить source history. Это **не** доказывает, что недоступен весь RKB, и не локализует первопричину ниже доменного обработчика.
- Нельзя обходить ошибку, исключая точный 13-символьный хвост, повторно импортируя принятую стр. 134, создавая новый ingestion или финализируя с незакрытой SEM-семантикой.
- Следующая диагностика должна сохранить точный ingestion/cursor/tail refs и выяснить причину `source_history_unavailable` в существующем source-history path. После восстановления этого пути следует повторить тот же reviewed stage-пакет без изменения source_text, identity, cursor и уже принятых chunks.
- Slack не использовался. Runtime-завершение импорта и `state=finalized / next_action=done` не подтверждены.


## 14. Недоступность выдачи оригинальной страницы при продолжении другого ingestion — 2026-12-25

**Источник:** Otto Natau, *Mundart und Siedelung im nordöstlichen Ostpreußen* (1937).  
**document_id:** `dcbed6f0-690c-4f17-a269-7a8326aaf611`  
**ingestion_id:** `758d4e83-247d-4e26-84aa-d0fe18bc4d47`

### 14.1. Наблюдение

- Первичный `book_ingest(status)` для точного ingestion вернул `state=staged`, `next_action=continue_pages`, `next_cursor=32`, `source_archive_status=verified`; сообщение указывает, что предыдущий пакет опубликован и нужно продолжить чтение.
- Единственный вызов `book_pages(ingestion_id=758d4e83-247d-4e26-84aa-d0fe18bc4d47, cursor="32", batch_size=4)` завершился доменной ошибкой `status=unavailable, reason=native_original_page_unavailable, error_class=domain`.
- Повторный `book_ingest(status)` не изменил состояние: `staged / continue_pages / next_cursor=32`, архив по-прежнему `verified`. Следовательно, новая страница не была выдана или принята; stage не отправлялся, SEM backlog/EOF не проверялись, finalize не выполнялся.
- Попытка чтения каталога через `catalog(command=get, document_id=...)` вернула `tool_not_supported_in_profile`; это отдельное ограничение доступного профиля и не объясняет сбой выдачи оригинала.

### 14.2. Граница вывода

Подтверждена неисправность/недоступность штатной выдачи оригинальной страницы для конкретного активного ingestion при том, что status сообщает `source_archive_status=verified`. Это ещё не локализует причину в хранилище, receipt resolution, renderer или другом нижележащем компоненте и не доказывает общий отказ всех импортов. Не объявлять архив повреждённым и не обходить native page path сторонней копией PDF.

### 14.3. Безопасное продолжение

Сохранить тот же ingestion и cursor `32`; после восстановления штатной выдачи продолжить чтение с этого курсора, визуально проверить реально выданные страницы, stage только новые reviewed pages и обеспечить TEXT+SEM. Не создавать новый ingestion, не менять cursor, не переотправлять принятые страницы и не финализировать при непроверенном EOF или ненулевом SEM backlog.


## 15. Internal error при выдаче страницы другого ingestion — 2026-12-25

**Источник:** *Die Prussen. Die alten Bewohner Ostpreussens*.  
**ingestion_id:** `f648774a-ff4e-44e7-889b-f53e9b049fc0`  
**document_id:** `5274a3a3-b2ea-4660-98fe-4187330d1f7f`

### 15.1. Наблюдение

- Первичный `book_ingest(status)` вернул `state=staged`, `next_action=continue_pages`, `next_cursor=22`, `source_archive_status=verified`; сообщение указывает, что предыдущий пакет опубликован и нужно продолжить чтение. В предупреждениях присутствует `model_authored_research_pending`.
- `book_pages(ingestion_id=f648774a-ff4e-44e7-889b-f53e9b049fc0, cursor="22", batch_size=4)` завершился внутренней ошибкой инструмента без выдачи содержимого страницы.
- Повторный `book_ingest(status)` подтвердил то же `staged / continue_pages / next_cursor=22` и тот же `document_id`; статус не показывает продвижения.
- Повтор того же `book_pages` запроса вернул `status=unknown, reason=internal_error, error_class=internal`. Это внутренняя ошибка, не клиентский safety rejection и не доменный `native_original_page_unavailable`.
- Новая страница не была получена; `book_ingest(stage)` не вызывался. SEM для новых страниц не подтверждён, EOF и finalize не проверялись.

### 15.2. Граница вывода и продолжение

Подтверждена повторяемая внутренняя ошибка штатной выдачи страницы на курсоре 22 для данного ingestion. Архив при этом отмечен как verified; данных недостаточно, чтобы обвинять архив, receipt resolution, renderer или конкретную нижележащую подсистему. Не обходить page path внешней копией PDF/DjVu и не менять ingestion/cursor.

Безопасное продолжение: сохранить этот же ingestion и cursor 22; после восстановления штатной выдачи получить только реально выданные страницы, визуально вычитать их, stage ограниченный пакет новых страниц и довести TEXT+SEM до нулевого backlog перед проверкой EOF и finalize. Slack не использовался.


### 14.4. Повторная выдача и текущий write outcome

- Повторный `book_pages(cursor=32, batch_size=1)` на том же ingestion успешно выдал страницу: `page_id=8c6ad60b-8078-5681-bb09-a5faec68bfb8`, `physical_page_index=32`, печатная стр. 19; full native text and visual image were complete; image receipt `145ce7396023744037fc519b8f8bbd51696eb2e2f453ad4d0e0d54847f6f209d`.
- Страница 19 сверена с image и отправлена в один-page stage с пятью семантическими chunks, графовыми evidence refs и теми же существующими identity IDs. Первый stage response и точный повтор по `next_action=wait` оба вернули `state=processing`, `next_action=wait`, `next_cursor=null`, `message=Exact native command pending apply and durable outcome; resume same operation`. Подтверждения APPLIED/Saved пока нет.
- Во время pending stage `book_pages(cursor=33, batch_size=4)` выдал физическую стр. 33 (печатная стр. 20), page id `6196c54d-2b3a-5366-911f-1794427669c6`, full image and native text; receipt `031854fb27df7e760680572376927efb9112e5fb5fa7ef6453353c548ff96d49`. Она продолжает обрыв текста стр. 19 `... Schaufel (as.` → `scüfla)` и далее §43–45. Её stage отложен до durable outcome предыдущей команды.
- Дополнительная попытка чтения cursor 34 завершилась внутренней ошибкой инструмента без page payload; не повторялась. `book_find(view=units)` для первых 8 units подтвердил открытый `natau1937-hauptteil`, однако дополнительная пагинация units завершилась `deadline_exceeded`; точные unit IDs §§42–45 пока не подтверждены.
- В текущем состоянии не утверждать Saved, SEM-complete или finalized. Продолжить status не чаще 30–60 секунд; при `next_action=wait` повторять только идентичную pending stage-команду. После подтверждения APPLIED проверить tail refs, корректно соединить перенос через стр. 19–20 и продолжить с cursor 34.


### 14.5. Дальнейшее восстановление импорта Natau — 2026-12-25

- Стр. 19 (physical index 32) подтверждена staged, cursor 33; initial page read error `native_original_page_unavailable` удалось обойти повторным выдачей той же страницы с тем же cursor после временной ошибки.
- Стр. 20 (physical index 33) первый stage был отклонён строго по отсутствующим semantic chunk refs для `p33_r09` и `p33_r10`; в corrective stage изменено только покрытие этих двух регионов, page ID, source text, region keys, receipt и остальная chunk selection сохранены. Затем status вернул staged, cursor 34, без review warning.
- Стр. 21–22 (physical indices 34–35) staged одним двухстраничным packet; стр. 23 (physical index 36) staged; её SEM graph дополнен существующими identity IDs для A. Lasch и Lexer на основании страниц/цитат и библиотечного исследования, без изменения source text/chunk selections.
- Стр. 24 (physical index 37) stage input принят, но последующий status вернул `processing/wait` и сообщение `Exact native command pending apply and durable outcome; resume same operation`. Неизменённый stage должен быть восстановлен дословно после следующего status; до этого не отправлять новый stage.
- Native page reads с cursor 37 ранее временно падали internal error, затем восстановились. Стр. 25 (physical 38) и 26 (physical 39) уже выданы и визуально прочитаны, но не staged, чтобы не перекрывать pending write стр. 24.
- Каталог подтверждает title, Otto Natau, 1937, PDF archive verified. Описательная catalog_update без изменения kind отправлена отдельно; authoritative check её завершения ещё требуется. Предупреждение `model_authored_research_pending` оставалось в последнем durable status; SEM backlog и EOF ещё не проверены.
- Существующие графовые ссылки: Walter Mitzka, Samland, A. Lasch, Lexer, Wilmanns. Для Wilmanns graph_fetch подтвердил существующий same-kind node, а каталог KIT идентифицирует автора как Wilhelm Wilmanns.
- Книга не finalized; это восстановительная запись процесса, не заявление о полноте.

### 16. Production rollout and first post-deploy evidence — 2026-12-25 17:20–17:47 EET

- PR #969 is merged and closed. Merge commit deployed: `9f879963396b2f069ecbda1695d3c42351283f26`; PR head `20896de8c4cbe6eaa1f4490ea61b737307acdab7`. PR checks `test (3.12)`, `test (3.13)`, and `actual-metadata` all completed successfully.
- Both production services now run from the exact immutable release above. MCP PID `286008`; BGE controller PID `287062`. Both `/proc/<pid>/cwd`, `.rkb-release-sha`, `PYTHONPATH`, and `RKB_RELEASE_SHA` read back as the merge SHA. MCP health probe passed.
- Deployment used the candidate release's deployment code, not the lagging local checkout. The first attempt with the stale local script was rejected by the effective WorkingDirectory check and rolled back; previous services remained healthy. The final configuration retargeted the active `runtime959` pins for both services. SQLite backup completed with `integrity_check=ok` and `foreign_key_check=ok`. MCP drained seven active HTTP requests before restart.
- No Kaggle kernel was pushed, saved, stopped, cancelled or deleted by this rollout. The active writer is run `9c02574f-882f-4dad-9659-de589be80d9f`, provider version 474, `ready`, WSS channel active, connection generation 4. Run `30f5050b-c201-415a-b644-f49819fc1f4f`, provider version 475, was retired locally as an unattached successor and then received exact provider terminal proof `phase=ERROR`; its terminal receipt is persisted. It was not stopped by this deployment.
- The compute-only peer was not launched. The production gate still sees historical non-compute writer runs with `dispatching/dispatched` state and no exact terminal receipt (including old provider versions 461, 406, 376 and earlier), so it conservatively refuses to allocate the second physical slot. The existing read-only owner task could not run because `kaggle_RKB` was not present in its executor; no alternate Kaggle credential path was used. Historical provider ownership remains UNKNOWN until exact readback.
- First live MCP telemetry from the new release: `kaggle_read_adapter_terminal` reports `status=ok`; observed sample stage timings include adapter 6.38 ms / transport 10.37 ms and adapter 3.13 ms / transport 5.41 ms. `read_channel_boundary` samples ranged from sub-millisecond writes to approximately 44.7 ms receives. `native_source_work_timing` sample was 20.47 ms. One recovery phase reported queued 596.56 ms, total 793.65 ms, receive 42.41 ms. These are overlapping stage measurements where marked `overlapping_do_not_sum`; they are not cold-start measurements.
- Controller startup reconciled provider version 475 from UNKNOWN to exact terminal ERROR. Current writer 474 continues exchanging `SOURCE_READ`, `DISPATCH`, `RESULT_ACK`, and recovery-phase receipts after the MCP restart.
- MCP startup also emitted `target_source_routing state=closed reason=SnapshotError code=restore_current_attachment_unavailable`. The service health probe passed and the active WSS writer continued serving source reads, but this snapshot-attachment warning remains a separate unresolved signal.
- The new worker source is present in the production release and will be embedded by the next safe `kernels_push`; it has not yet been pushed to Kaggle. Therefore detailed worker-side cold-start phase timings are not yet available. The original approximately 18m50 restore/prepare interval is not localized by the first post-deploy samples and remains open.


## 17. Повторяющийся pending stage и отказ выдачи следующей страницы — 2026-12-25

**Источник:** August Eduard Preuß, *Preußische Landes- und Volkskunde oder Beschreibung von Preußen* (Königsberg, Gebrüder Bornträger, 1835).  
**document_id:** `af65e93a-37b8-431e-835a-f4509f8a22f8`  
**ingestion_id:** `c39fd8b0-1f04-4df7-afa0-92fb27977870`

### 17.1. Подтверждённое состояние

- Исходный `book_ingest(status)` для этого точного ingestion подтвердил `source_archive_status=verified`, `state=staged`, `next_action=continue_pages`; повторный ingestion не создавался.
- Передний блок и основной текст последовательно просматривались по физическим страницам. Для физ. страниц 39, 40 и 41 выполнены отдельные bounded stage-пакеты; последующее чтение подтвердило их как принятые страницы с `knowledge_reviewed=true`. На физ. странице 39 отдельно сохранены все три сноски; на p40 и p41 — межстраничные span refs и продолжения.
- Физ. страница 42 (печатная стр. 14; `page_id=9a2ca362-06ae-5d8c-8a66-43e312c2b2f7`) была выдана native reader и визуально проверена. Подготовленный пакет: 8 regions и 7 chunks, включая точный span переносимого слова `Flug-sand` с p41. Первый stage ответил `state=processing`, `next_action=continue_pages`, `next_cursor=43` и `source_archive_status=verified`.
- Последующий авторитетный status изменился на `state=processing`, `next_action=wait`, сообщение `Exact native command pending apply and durable outcome; resume same operation`. Тот же неизменённый stage страницы 42 повторён несколько раз; durable apply / Dataset Saved не подтверждён, status продолжает возвращать `processing/wait`.
- Попытки получить физ. страницу 43 на том же ingestion завершились внутренней ошибкой `book_pages`; альтернативный `fetch(page_start=43,page_end=43)` завершился `deadline_exceeded`. Новая страница не получена и stage для неё не отправлялся.
- Read-only lookup `entity_list` по нескольким географическим названиям и `graph_fetch` для существующих кандидатов также дали временные `deadline_exceeded`; единственный успешный lookup `Balga` вернул несколько одноимённых кандидатов, которые не были автоматически объединены.

### 17.2. Граница вывода и безопасное продолжение

- Это ещё одно наблюдение о незавершённой публикации stage-пакета и нестабильной выдаче следующей страницы на фоне `source_archive_status=verified`. Оно не доказывает повреждение архива и само по себе не локализует причину в BGE worker, PostgreSQL restore, reader, receipt resolution, Dataset persistence или controller.
- Не создавать новый ingestion, не менять page identity/source text/cursor, не пересылать иной пакет поверх pending-команды и не финализировать. При `next_action=wait` продолжать status не чаще раза в 30–60 секунд и повторять только дословно тот же stage страницы 42. После durable apply — подтвердить page 42 через `book_pages`, затем повторить чтение cursor 43 на том же ingestion.
- EOF, tail closure, zero SEM backlog и `state=finalized / next_action=done` не подтверждены. Slack не использовался.


### 14.6. Natau: catalog correction applied, page 26 stage pending — 2026-12-25

- `book_ingest(status)` для `758d4e83-247d-4e26-84aa-d0fe18bc4d47` показал `staged / continue_pages / next_cursor=38`, предупреждение `model_authored_research_pending`, original archive `verified`.
- Отложенная bibliographic `metadata.catalog_update(expected_revision=1)` была повторена дословно и наконец получила явный результат `Catalog correction APPLIED; original stage metadata and accepted bytes unchanged`. В описательной записи подтверждены Natau, 1937, Ost-Europa-Verlag и серия Geisteswissenschaftliche Reihe, Bd. 4; registration kind не менялся.
- Стр.25 (physical index 38, page_id `b1e6bd25-2897-58c5-bcba-4df5c5e00323`, receipt `8b00213875376de904d74d4b5f59ef74b1f50bcfe0707a8dbbb35bb1703b97b6`) была повторно staged после завершения каталожной записи. Stage response принял пакет, выдал `next_cursor=39`, warnings пусты, archive verified. SEM search по фразе `enšedīŋ Einschüttung` вернул исходный текст страницы 25.
- Стр.26 (physical index 39, page_id `e9184460-1547-51c7-8e07-cabf18262463`, receipt `a9c96115bce14002e16f118af59ba8ca8bd13e3aa098fdb598c7a0b3c0d4f27c`) была прочитана и визуально сверена. Stage с 7 тематическими chunks получил `processing/wait`, `next_action=wait`, `next_cursor=null`, `warnings=[]`, archive verified. Точный неизменённый stage был повторён несколько раз, но последний status всё ещё говорит `Exact native command pending apply and durable outcome; resume same operation`. Не утверждать APPLIED/Saved до подтверждения.
- Стр.27 (physical index 40, page_id `dcb3aec0-a7ea-543a-b174-237db606861f`, receipt `6d5022e8883467066f4947b762c495dfd2034a444b6d4c2dacfc84cc19f879c1`) уже выдана с cursor 40, full image/native text; она содержит §§55–56 и таблицу verb forms. Её stage отложен до durable outcome стр.26.
- Запрос cursor 41 для следующей страницы трижды завершился internal reader error без payload, включая batch_size=1; курсор не сдвигать и эту страницу не считать прочитанной.
- SEM поиски по страницам 19–25 вернули подтверждённые source passages в режиме `bge_lexical`, `main_state=ready`, `prior_write_pending=false`. Это подтверждает доступность retrieval на проверенных отрывках, но не глобальный SEM backlog=0.
- Последний авторитетный status: `processing / wait`, warnings пусты, archive verified. Из предупреждений ранее оставался `model_authored_research_pending`; следует разрешить его до finalize. Книга не finalized.


### 17.3. Дополнительная проверка pending packet

- После нескольких попыток replay stage для p42 ещё один `book_ingest(stage)` был отклонён как `status=invalid_query, reason=native_pending_payload_changed, error_class=domain`. Это означает, что handler не признал присланный payload идентичным текущему pending payload; точный ожидаемый digest/состав в status не раскрыт. Не продолжать слепые повторы с потенциально отличающимся содержимым.
- Следующий status оставил то же `processing / wait`, `next_cursor=null`, `source_archive_status=verified`; финального apply receipt нет.
- Read-only `fetch(page_start=42,page_end=42)` завершился `deadline_exceeded`; повторное чтение `book_pages(cursor=42,batch_size=1)` завершилось внутренней ошибкой. Поэтому ни TEXT/Saved, ни page-level SEM для p42 сейчас не подтверждены.
- Следующий безопасный шаг — выяснить точный pending packet identity через существующий RKB operation/source-history path или дождаться авторитетного изменения status; не создавать другой пакет, не менять page ID/regions/chunks и не продвигаться к p43 до снятия wait.


### 17.4. Preuß p43 packet validation and writer guard

- Продолжен тот же `ingestion_id=c39fd8b0-1f04-4df7-afa0-92fb27977870`, `document_id=af65e93a-37b8-431e-835a-f4509f8a22f8`; новый ingestion не создавался.
- Физ. страница 42 (печатная стр. 14) проверена через `book_pages`: `accepted=true`, `knowledge_reviewed=true`; семь chunks p42 доступны через `fetch` и ранее через поисковый индекс.
- Физ. страница 43 (печатная стр. 15), `page_id=8927c450-54aa-5c10-a7aa-5e23dd360247`, native image receipt `7cab4ab407699e636f65c196f5f34e1945099a4595bbded51638e209e5a916f0`, была визуально прочитана. Текст включает продолжение `ha-ben` с p42, Pillkoppen/Nidden/Schwarzort, меры укрепления косы, начало описания Weichselthal и отдельную длинную сноску о защитных дюнах.
- Несколько попыток stage p43 с нормализованными bboxes, точной receipt и разделением 4 смысловых chunks получали `native_source_packet_input_invalid`; более поздние повторы возвращали `prior_write_pending`. После проверки статуса авторитетная позиция оставалась `state=staged`, `next_action=continue_pages`, `next_cursor=43`, `warnings=[native_source_packet_input_invalid]`, `source_archive_status=verified`. Страница не считается принятой; продвижение на p44 и finalize запрещены до successful stage/SEM.
- Неизвестная причина packet validator не локализована. Не приписывать её BGE/PG/receipt без диагностического доказательства. Не повторять изменяющиеся payload-варианты поверх writer guard; следующий оператор должен сначала установить точный pending-write state / получить диагностику native packet validator, затем повторно stage только p43 по тому же page identity.
- На ingestion остаётся прежняя SEM-диагностика p41 `missing_chunk_coverage` для `p41_view_continuation`; предыдущие SEM-only попытки не подтвердили её снятие. p14 также ранее имела нестабильный page-level reader; её SEM-review нужно окончательно подтвердить перед finalize.
- EOF/полный хвост источника, zero SEM backlog и `state=finalized / next_action=done` не подтверждены.

### 17.5. Die Prußen: смена target runtime во время продолжения импорта — 2026-12-25

**Источник:** *Die Prußen. Die alten Bewohner Ostpreußens* (цифровая редакция с титульным листом Landsmannschaft Ostpreußen, Abteilung Kultur, 2008).  
**document_id:** `5274a3a3-b2ea-4660-98fe-4187330d1f7f`  
**ingestion_id:** `f648774a-ff4e-44e7-889b-f53e9b049fc0`

#### 17.5.1. Подтверждённое состояние

- Первый авторитетный `book_ingest(status)` для этого exact ingestion вернул `state=staged`, `next_action=continue_pages`, `next_cursor=27`, `source_archive_status=verified`, `warnings=[model_authored_research_pending]`. Новый ingestion не создавался.
- Reader выдал физические страницы 27–29 (печатные 29–31); каждая страница была визуально сверена с выданным изображением. Идентификаторы и issued receipts:
  - p27 / printed 29: page_id `795dcf78-8309-591d-b50e-6646227556f7`, receipt `81843dbdb41611f0f81a855b14edb94ed995494d2cf63e82e47ac0618ee0c3dc`;
  - p28 / printed 30: page_id `573f6f99-14a0-57c7-ba77-c22ac4160b8e`, receipt `f245545393ae0ce5e2b7c599be13345b771edb26bdc30070ab8ea299bcc0967f`;
  - p29 / printed 31: page_id `a9df9c25-3f43-56b5-a31a-2d461d9907d5`, receipt `92a2b3de01afc7ba695638d2215a7125b39b99bc257060132f37e3185ee5c4c4`.
- При подготовке трёхстраничного визуально проверенного stage-пакета две первые отправки были отклонены validation до записи: сначала из-за строковых значений для числовых observations, затем из-за строкового объединения двух чисел и слишком длинной десятичной дроби. После исправления observations третий запрос вернул `status=unavailable, reason=prior_write_pending`. Это не является подтверждением APPLIED/Saved.
- Сразу после `prior_write_pending` status всё ещё показывал исходный `staged / continue_pages / next_cursor=27`. Позднейшие вызовы `book_ingest(status)`, `catalog(get)` и `book_find` стали завершаться внутренней ошибкой; один явный ответ RKB был `status=unavailable, reason=target_runtime_changed`.
- Следовательно, на момент этой записи нет подтверждения, что страницы 27–29 приняты в TEXT или SEM. Их сканы были прочитаны, но stage receipt отсутствует. `model_authored_research_pending` остаётся нерешённым.
- Внешняя цифровая редакция 2008 года совпадает с видимым текстом печатных страниц 29–31; PDF показывает последующую печатную страницу 32, поэтому p31 не является EOF. Это библиографическая перекрёстная проверка, не замена reader/RKB receipt.

#### 17.5.2. Граница вывода и безопасное продолжение

- Это наблюдение о смене target runtime на фоне незавершённой stage-публикации. Оно **не локализует** причину в BGE worker, PostgreSQL restore, reader, receipt resolution, Dataset persistence, controller или GitHub deployment; ни один из этих компонентов не объявляется root cause.
- Не создавать новый ingestion. До восстановления штатного target и выяснения исхода pending write не отправлять изменённый payload и не продвигаться к следующему cursor. Сначала получить авторитетный `book_ingest(status)` для того же ingestion и определить, завершена ли pending-команда; при `next_action=wait` допустим только точный replay исходного ожидающего payload согласно status, не его реконструкция/изменение.
- После разрешения pending-состояния проверить, выданы ли принятые страницы через `book_pages`; только непринятые страницы читать и stage. Затем продолжить физический хвост, устранить `model_authored_research_pending`, проверить SEM backlog=0 и только после EOF выполнять finalize.
- Архив исходника на последнем успешном status был `verified`; это не доказывает успешность отдельных page receipts или SEM. Slack не использовался.

### 17.6. Statistisch-topographisches Adreß-Handbuch vom Reg.-Bez. Königsberg — 2026-12-25

**document_id:** `20972fe7-65fb-4121-b8e7-d293d46afc26`  
**ingestion_id:** `ce12c452-c692-4977-a295-f7482f112525`

#### 17.6.1. Подтверждённые наблюдения

- Первичный `book_ingest(status)` для точного ingestion подтвердил `state=staged`, `next_action=continue_pages`, `next_cursor=null`, `source_archive_status=verified`; сообщение: принятый пакет опубликован, чтение страниц продолжается.
- Последовательно прочитаны физические страницы 0–9 (один фактически выданный лист на каждый запрос `book_pages(batch_size=4)`). Все десять ответов содержали `accepted_page` с уже зарегистрированными page/regions/chunks. Принятые страницы не переотправлялись на stage.
- Среди проверенного содержимого: титульный лист физ. p4 — *Statistisch-topographisches Adreß-Handbuch vom Reg.-Bez. Königsberg*, Königsberg, 1857, «In Commission bei Wilhelm Koch»; p6 — редакционное предисловие, Königsberg im Januar 1857; p7 — таблица сокращений; p8–9 — начало главы I с описанием административных границ, 20 Kreis и рек/озёр. На p9 chunk с описанием прибрежных лагун продолжает фрагмент предыдущего листа с cross-page region refs.
- Запрос физ. p10 (`book_pages(cursor="10", batch_size=4)`) завершился внутренней ошибкой инструмента без page payload. Последующие три вызова `book_ingest(status)` для того же ingestion также завершились внутренней ошибкой без авторитетного ответа.
- Для p10 stage не отправлялся. Повторный ingestion не создавался. `finalize` не вызывался. После ошибки статус того же ingestion не удалось подтвердить.

#### 17.6.2. Граница вывода и безопасное продолжение

- `next_cursor=null` при `next_action=continue_pages` не трактуется как EOF: физические страницы 1–9 были получены запросами с явными физическими cursor; проверка хвоста источника не завершена.
- `source_archive_status=verified` подтверждает архивный receipt на последнем успешном status, но не доказывает полноту чтения, отсутствие pending stage или нулевой SEM backlog.
- Внутренние ошибки p10/status не локализуют дефект в reader, target runtime, BGE, PostgreSQL, controller, receipt resolution или Dataset persistence. Не считать текущий случай подтверждением того же root cause, что и предыдущие инциденты.
- До продолжения получить авторитетный status для **того же** ingestion. Не перечитывать принятые страницы 0–9, не создавать новый ingestion, не отправлять изменённый пакет и не финализировать. После восстановления штатной выдачи продолжить с физ. p10 только при подтверждённом `continue_pages` и отсутствии pending write; затем отдельно подтвердить TEXT и SEM для новых страниц, физический EOF/хвост, research и только после этого finalize.


### 17.7. Mundart und Siedelung: reader internal error при cursor 58 — 2026-12-25

**Источник:** *Mundart und Siedelung im nordöstlichen Ostpreußen*, Otto Natau, 1937.  
**document_id:** `dcbed6f0-690c-4f17-a269-7a8326aaf611`  
**ingestion_id:** `758d4e83-247d-4e26-84aa-d0fe18bc4d47`

#### 17.7.1. Подтверждённые наблюдения

- Первичный `book_ingest(status)` для exact ingestion вернул `state=staged`, `next_action=continue_pages`, `next_cursor=58`, `source_archive_status=verified`, `warnings=[native_source_sql_rolled_back]`. Сообщение handler: current packet phase rejected; earlier accepted pages remain searchable; продолжать с `next_cursor`, не replay accepted commands.
- `book_find(query=точное название)` подтвердил совпадение названия, автора Otto Natau, 1937, document_id выше и active_revision=1.
- `book_pages(cursor=58,batch_size=4)` завершился внутренней ошибкой без page payload; повторный status оставил тот же cursor и состояние. Повтор `book_pages(cursor=58,batch_size=4)`, а затем `batch_size=1`, вернул `status=unknown, reason=internal_error`. Ни одна страница с cursor 58 не была выдана или staged.
- Read-only `fetch(source_id=document_id,page_start=57,page_end=57,limit=8)` завершился `status=ok`: для физической страницы 57 возвращены шесть принятых chunks, ordinals 290–295; observed_data_seq и observed_projection_seq равны 69207. Это подтверждает доступность части ранее опубликованных данных, но не глобальный SEM backlog=0.
- `catalog(command=get)` и `indexing_status(document_id)` в текущем tool profile вернули `tool_not_supported_in_profile`; это не является свидетельством отсутствия данных или неисправности конкретного backend-компонента.

#### 17.7.2. Граница вывода и безопасное продолжение

- Page-reader для cursor 58 сейчас не предоставляет визуальный page payload, хотя авторитетный status и чтение ранее принятой страницы 57 работают. Это не локализует причину в reader, target runtime, BGE, PostgreSQL, controller, receipt resolution или Dataset persistence; root cause не установлен.
- Не создавать новый ingestion, не менять cursor и не пытаться заменить `book_pages` неподтверждённым источником текста. Не отправлять stage для cursor 58 без выданной и визуально проверенной страницы. Принятые страницы не переотправлять.
- После восстановления reader продолжить тот же ingestion с cursor 58, проверить каждую страницу и SEM до нулевого backlog, физически подтвердить EOF/хвост, завершить source research и только затем вызвать finalize. На момент этой записи `finalized/done`, EOF и zero SEM backlog не подтверждены. Slack не использовался.


### 17.8. Женщины Пруссии: status и поиск недоступны на уровне инструмента — 2026-12-25

**Источник:** *Женщины Пруссии*; Telegram original: https://t.me/c/4368830579/2/554  
**ingestion_id:** `0235596b-b798-4f0c-ba95-77cf33f0526d`

#### 17.8.1. Подтверждённые наблюдения

- По прямому указанию сначала вызван `book_ingest(command=status)` для exact ingestion. Вызов завершился ошибкой транспортно-инструментального уровня `The tool failed internally`; структурированного ответа RKB handler не получено.
- Повтор того же read-only status-вызова завершился той же внутренней ошибкой.
- Дополнительный read-only `book_find(query="Женщины Пруссии")` также завершился внутренней ошибкой без результата.
- Task Launcher job `ef471a2c-c4bb-470d-b81e-45b619754d22` принял `status=started`.
- `book_pages`, `book_ingest(stage)` и `book_ingest(finalize)` не вызывались. Новый ingestion не создавался. Нет подтверждённых document_id, cursor, TEXT receipt, SEM state или archive receipt.

#### 17.8.2. Граница вывода и безопасное продолжение

- Эти ошибки не содержат ответа handler и не локализуют дефект в reader, target runtime, BGE, PostgreSQL, controller, transport или Dataset persistence. Не считать их доказательством `target_runtime_changed` либо конкретной первопричины.
- До продолжения получить авторитетный `book_ingest(status)` для того же ingestion. Не угадывать cursor/document_id, не читать страницы без подтверждённого continuation state, не отправлять stage и не финализировать.
- После восстановления status продолжить тот же ingestion по фактическому `next_action`, отдельно подтвердить TEXT и SEM для каждой страницы, физический EOF/хвост, полный архив/receipt, source research и нулевой SEM backlog до finalize.


#### 17.8.3. Продолжение импорта: первые пять физических страниц применены, затем target warming — 2026-12-25

- После восстановления RKB повторный authoritative status этого exact ingestion вернул document_id=6ae603b4-78b1-462a-a8e4-448397690861, state=staged, next_action=continue_pages, next_cursor=null, source_archive_status=verified.
- Физическая страница 0 (титул и содержание, page_id=8632cd46-34a1-58a6-aa54-5a6422fc4728, receipt 2c23b3039036ecff8a89669e99e84608c09449a6fa26fcc63def8a1a85a18c2f) была передана в bounded stage. После повторения exact payload handler сообщил Selected pages already TEXT APPLIED in an earlier packet; no new stage was created; status затем подтвердил staged / continue_pages / next_cursor=1, archive verified, warning model_authored_research_pending.
- Cursor 1–4 выдали и позволили визуально проверить физические страницы 1–4 (печатные номера 2–5): page_id/receipt соответственно 6167660b-ee46-5c84-8bce-60d3e4526713 / a85704f8f2847034e1a28229d7d0689b96760096d098bdbadcf62f2103da7e27; d4df0f66-4040-5449-a37e-12bc3c3d0e73 / eb74f0ced129c150b442ea1747bc478187e5ba3ff61573c67d79308e0a22007f; 78c28181-abfc-51ae-8313-6bccedd436b2 / 8070c307f63723e9bf2cc22cd83a0b71dd3d002e90f10ef198237cb295968982; 397b554c-86a3-55d5-bc23-cf62c284095c / dae77c84a43d5bb8b4fd670a101894538945b023841ca9770a8611764a3dae54.
- Эти четыре страницы (пункты содержания 39–82, предисловие, список провинций, начало главы о языческой Пруссии) были отправлены одним bounded stage с 15 смысловыми chunks; ввод второй фольклорной песни на p4 был связан с её продолжением на p5. Первичный ответ stage был processing / cursor 5 / archive verified. Повтор exact payload вернул Selected pages already TEXT APPLIED in an earlier packet; no new stage was created; authoritative status затем вернул staged / continue_pages / next_cursor=5 / archive verified / warnings=[model_authored_research_pending]. Это подтверждает TEXT APPLIED для страниц 1–4, но не отдельный SEM completion receipt.
- book_pages(cursor=5) завершился target_runtime_changed. После profile повтор того же cursor завершился target_warming. Авторитетный book_ingest(status) exact ingestion после этого вернул processing / wait, сообщение Target warming; resume book_ingest(status), next_cursor=null, source_archive_status=null; повторный status сохранил тот же target-warming state. Страница на cursor 5 и её receipt не выданы.
- Поэтому последнее подтверждённое чтение — до cursor 5; TEXT APPLIED подтверждён для физ. страниц 0–4, однако семантическая готовность каждой страницы, semantic_pending_pages=0, физический EOF/хвост, завершение source research и finalize не подтверждены. source_archive_status до target-warming был verified; временное null не считается признаком потери/повреждения архива.

**Безопасное продолжение:** только после восстановления target runtime повторить authoritative status exact ingestion и идти по возвращённому next_action/next_cursor. Не создавать новый ingestion, не менять page identity/receipt/source_text/region/chunk keys, не перечитывать и не переотправлять страницы 0–4. При wait соблюдать 30–60 секунд между status. До finalize отдельно подтвердить TEXT+SEM по каждой странице, physical EOF/tail, archive receipt, completed source research и semantic_pending_pages=0; только state=finalized / next_action=done означает завершение. Slack не использовался.


#### 17.8.4. Диагностика того же cold start — 2026-12-25

- Один точный search по уже известному document_id=6ae603b4-78b1-462a-a8e4-448397690861 с query «ЖЕНЩИНЫ ПРУССИИ» вернул results=[], status=pending, reason=target_warming, main_state=starting, retrieval_mode=lexical_only, startup_ref=rkb:startup:v1:5b0359ba-cf9a-4fa6-b729-688781e680f4. Это не queued import/search result и не подтверждение отсутствия документа.
- Первый startup_status того же ref вернул pending / runtime_termination_pending; health source=heartbeat_observation, notebook.status=draining, launch_state=dispatched, provider_version=474, connection_generation=18, heartbeat_age_seconds≈4.786, read_ready=false, reason=notebook_not_ready; eta_seconds=null.
- Три первых последующих startup_status вызова того же ref завершились внутренней ошибкой без structured status. Дальнейшие успешные опросы того же reference неоднократно возвращали pending / runtime_termination_pending: provider_version=474, notebook.status=draining, launch_state=dispatched, connection_generation=19, heartbeat_age_seconds в диапазоне примерно 0.8–12, read_ready=false, reason=notebook_not_ready, eta_seconds=null. Ни один опрос не вернул ready; исходный поиск после старта не повторялся. Новая задача/запуск не создавались. Последний успешный опрос в 20:xx локального времени также оставил state pending.
- Это измерение подтверждает, что в момент наблюдения provider version 474 оставался в draining/not-ready состоянии несмотря на свежий heartbeat. Оно не доказывает первопричину и не позволяет приписать задержку BGE, PostgreSQL, controller/broker, transfer или source archive.

**Безопасное продолжение:** продолжать polling только startup_ref выше до status=ready; затем повторить точный исходный search один раз. До подтверждения ready не запускать отдельные поиски, не создавать новый ingestion и не продвигаться за cursor 5. После восстановления продолжить exact ingestion по authoritative book_ingest(status).


### 17.9. Калининградские альтернативы: смена target runtime во время публикации первого пакета — 2026-12-25

**Источник:** *Калининградские альтернативы*; Telegram original: https://t.me/c/4368830579/2/548  
**document_id:** `e532c5b2-1dc9-4cee-ace1-e528577dcb1d`  
**ingestion_id:** `abcf6517-e7db-49c5-adaf-81163fb2bdba`

#### 17.9.1. Подтверждённые наблюдения

- Первичный `book_ingest(status)` для exact ingestion вернул `state=staged`, `next_action=continue_pages`, `next_cursor=null`, `source_archive_status=verified`; handler выдал `document_id` выше.
- `book_pages(batch_size=4)` фактически вернул одну страницу — физическую p0, титульный лист, `page_id=92d683d7-fd18-51b1-9563-32ce741d0bac`, `next_cursor=1`, image receipt `8547820dff533c15848f3eb69b8d0555215f6a7fc4d5b5de0b559bbc0e6a8957`. Изображение было визуально прочитано: «Г.М. Федоров, Ю.М. Зверев», «КАЛИНИНГРАДСКИЕ / АЛЬТЕРНАТИВЫ», «Калининград», «1995».
- Один bounded stage этого титульного листа был принят handler-ом. Ответ: `state=processing`, `next_action=continue_pages`, `next_cursor=1`, `source_archive_status=verified`; сообщение предупреждало, что принятие stage ещё не означает Dataset Saved.
- Следующий авторитетный status для exact ingestion вернул `state=processing`, `next_action=wait`, `next_cursor=null`, сообщение `Exact native command pending apply and durable outcome; resume same operation`, archive `verified`.
- Позднее повторное read-only `book_ingest(status)` завершилось на уровне инструмента ошибкой `status=unavailable, reason=target_runtime_changed, error_class=domain`; структурированного ответа handler нет. Вызов не подтверждает ни применение, ни отклонение pending stage.
- Для этой книги не подтверждены TEXT/Saved, SEM completion/backlog, EOF, source-research completion или finalize. Новая страница после p0 не запрашивалась; изменённый payload и повторный stage не отправлялись; `finalize` не вызывался.

#### 17.9.2. Граница вывода и безопасное продолжение

- Это ещё одно наблюдение `target_runtime_changed` на отдельном exact ingestion. Оно не локализует причину в reader, BGE worker, PostgreSQL snapshot restore, Dataset persistence, receipt resolution, controller/broker или GitHub deployment и не доказывает общий root cause с другими случаями.
- Успешный page receipt и принятый stage request не заменяют durable TEXT/SEM receipt. `source_archive_status=verified` относится к архиву оригинала и не доказывает page-level apply или нулевой SEM backlog.
- Не создавать новый ingestion, не перечитывать/переотправлять p0 и не реконструировать/менять pending payload. Не запрашивать p1 и не вызывать finalize, пока для этого же ingestion не получен авторитетный status, разрешающий `continue_pages` или иной конкретный `next_action`.
- После восстановления status сначала разрешить судьбу pending native command; затем продолжить только с подтверждённого cursor, сверяя TEXT и SEM отдельно. Перед finalize подтвердить физический EOF/хвост, полный архивный receipt, завершённый source research и `semantic_pending_pages=0`. Только `state=finalized / next_action=done` завершает импорт. Slack не использовался.


#### 17.9.3. Частичное восстановление и повторный writer conflict — 2026-12-25

- После первоначального `target_runtime_changed` status для того же ingestion восстановился и вернул `staged / continue_pages`, `next_cursor=1`, archive `verified`. Последовательно получены и приняты в stage физические страницы 1, 2 и 3; соответствующие вызовы вернули cursor 2, 3 и 4. Следом был получен и принят stage физической страницы 4; после публикации status показывал `staged / continue_pages / next_cursor=5`.
- Страницы 1–3: второй титульный лист (государственный комитет, Калининградский государственный университет, полный подзаголовок), библиографическое описание с аннотацией, оглавление. Страница 4 — начало введения; её последний абзац заканчивается запятой и требует продолжения на следующем листе.
- Физическая p5 (`page_id=77d311e5-804b-5087-a43d-80db732289f7`, receipt `4da0a9acaf1004ee9416734f4e328ec68cb448435f0c1dd61d7827bffc639c69`) была реально выдана `book_pages(cursor=5)` и визуально прочитана. Она закрывает sentence tail p4 и продолжает введение. Первый stage p5 вернул `previous_packet_applying`; после status, остававшегося `processing / wait`, p4 был авторитетно опубликован и p5 stage повторён с тем же payload, успешно принятым. После этого следующий status подтвердил `staged / continue_pages / next_cursor=5`.
- Для p5 подготовлен отдельный unchanged stage (3 text chunks; один связывает принятую область p4 `intro.p4.tail` с p5 `intro.continuation`). Две попытки stage вернули `status=unavailable, reason=prior_write_pending, error_class=domain`; stage receipt отсутствует. Поэтому p5 остаётся **прочитанной, но не принятой**; следующий page cursor 6 пока не запрашивать.
- На этих чтениях дополнительный `book_pages(cursor=5)` до восстановления reader однажды завершился внутренней ошибкой без payload. Более поздний вызов того же cursor уже выдал p5; ошибочный вызов не использовался как основание для stage.
- Source research: внешние библиографические страницы подтверждают совместное авторство Юрия Михайловича Зверева и Геннадия Михайловича Федорова и запись монографии 1995 года на 158 страницах. Это внешнее подтверждение библиографии/identity, не замена собственному source research frontier и не доказательство SEM или сохранения TEXT.
- Последний успешный status до повторных p5 `prior_write_pending` показывал `staged / continue_pages / next_cursor=5`, warning `model_authored_source_research_pending` (в некоторых ответах `model_authored_research_pending`), archive `verified`. После двух `prior_write_pending` не получено нового авторитетного статуса; выяснение исхода pending write — следующий шаг.
- Не создавать новый ingestion, не менять page identity/receipt/regions/chunks, не повторять принятые p0–p4 и не продвигаться к p6 до разрешения pending writer conflict. Повторить ровно исходный p5 stage payload только после status, разрешающего продолжение. На текущем этапе нет доказательства zero SEM backlog, физического EOF, завершённого source research или `finalized / done`. Slack не использовался.


#### 17.9.4. p5 publication succeeded; p6 stage blocked — 2026-12-25

- After the earlier p5 attempts failed with `prior_write_pending`, a corrected p5 stage was accepted for physical index 5. The accepted page retains the same page ID and source-image receipt; the stage sets `previous_physical_page_index=4`, uses a p5-only continuation chunk, and reuses the already existing Saint Petersburg POI entity ID instead of creating a duplicate. Handler output: `state=processing`, `next_action=continue_pages`, `next_cursor=6`, archive `verified`, no warnings.
- `book_pages(cursor=6,batch_size=4)` returned exactly one real page, physical index 6, printed page 6: `page_id=59de0ec7-4ff9-5fa5-a03a-b252217921b9`, source-image receipt `81eeca96336d13e55bbd8829308fe3f7b4349d19c109209d92e0379ced689202`. It begins part 1 / section 1.1 and visually ends mid-quotation: `...незамерзающие порты Кенигсберг и`. Page text was read and partitioned into two bounded semantic chunks.
- Read-only entity lookup and graph fetch resolved existing candidate IDs for the named people (Stalin, Anthony Eden, Winston Churchill), historical places (East Prussia, Neman, Tilsit, Königsberg, Lithuania, Poland, USSR, Germany, Tehran, Baltic Sea) and existing World War II / Tehran Conference event candidates. A source-only event candidate was prepared for the 16 December 1941 Stalin–Eden conversation and the 26 May 1942 Anglo-Soviet treaty; the latter's title and date were checked against the treaty text at Yale Avalon. External historical references include official FRUS records for the 1941 conversation and the 1 December 1943 Tehran discussion.
- The physical p6 stage attempt returned `status=unavailable, reason=prior_write_pending, error_class=domain`; no acceptance receipt or cursor advancement was returned. Thus p6 is read and visually reviewed but not accepted. The last positive cursor remains 6 (p5's handler response); do not read p7 or claim p6 TEXT/SEM until the p6 stage is accepted.
- The repeated `prior_write_pending` guard appears again after a successful status/cursor for the same source; earlier source code inspection shows this error is raised on unknown/pending scoped writer state or an unaccepted journal prefix before stage validation. This is a gate, not evidence that the submitted p6 content was rejected by page/SEM validation. Do not retry with a modified packet while a true pending write remains.
- Continue with read-only status at the specified 30–60 second interval. Retry the same reviewed p6 interpretation only after an authoritative `continue_pages` / cursor 6 state and the writer guard clears. Preserve p5 and all earlier pages; do not create a new ingestion, skip to p7, finalize or assert SEM completion. Slack not used.


### 17.10. Beiträge zur Kunde Preußens. Bd. 4: semantic correction blocked; target warming — 2026-12-25

**Источник:** *Beiträge zur Kunde Preußens. Vierter Band* (1821).  
**document_id:** `a4fcafd5-29e9-4127-9812-84217db5a07a`  
**ingestion_id:** `a4d881b1-72a1-40e5-a595-0d580b20c5f1`  
**Task Launcher job:** `27a61308-42c5-4410-a02b-6e28228a1e28`

#### 17.10.1. Подтверждённые наблюдения

- Первичный `book_ingest(status)` для exact ingestion успешно вернул `state=staged`, `next_action=continue_pages`, `next_cursor=468`, `source_archive_status=verified`; сообщение указывало `native_source_packet_input_invalid` для текущей фазы пакета и сохранность ранее принятых страниц.
- `book_pages(cursor=468,batch_size=4)` фактически выдал одну визуальную страницу: физический индекс 468, печатная страница 453, page_id `23e89fab-8652-5363-9a5a-577f4a65e1d8`. Страница прочитана по выданному изображению; отдельный stage с пятью текстовыми фрагментами и source-grounded топонимами был принят с `state=staged`, `next_action=continue_pages`, archive `verified`.
- Следующий status вернул `state=needs_review`, `next_cursor=381`, `next_action=continue_pages`, с прямым указанием исправить SEM-пакет для ранее принятой страницы через `accepted_page`, не меняя текст и identities.
- `book_pages(cursor=381,batch_size=4)` выдал ранее принятый `accepted_page`: физический индекс 381, печатная страница 366, page_id `176857a6-5b55-5fc0-a568-6b050acee6bc`. В объекте сохранены три исходные области и три принятых chunk keys (`p366-c1`–`p366-c3`).
- Несколько попыток корректирующего `book_ingest(stage)` для этой принятой страницы, с сохранением page_id, source image receipt, source_text, region keys и chunk keys и добавлением семантических ссылок на Ermeland/Westpreußen, вернули `prior_write_pending`; ни одна не вернула подтверждение принятия.
- Поиск по документу для `Ossa-Fluß Gefälle Graudenz` успешно вернул полные фрагменты страницы 453, включая отдельный фрагмент таблицы; ответ содержал `prior_write_pending=false`, `main_state=ready`, `retrieval_mode=bge_lexical`. Это подтверждает доступность конкретных опубликованных фрагментов, но не нулевой SEM backlog для всего источника.
- Позднее read-only `book_ingest(status)` завершился внутренней ошибкой без ответа handler; следующий успешный транспортный ответ handler вернул `status=unavailable`, `reason=target_warming`, `error_class=domain`. Дополнительные read-only запросы `profile` и поиска по странице 366 также завершились внутренней ошибкой. Эти ответы не дают нового авторитетного ingestion state.
- `catalog(get)` и `indexing_status(document_id)` в текущем tool profile вернули `tool_not_supported_in_profile`; это ограничение текущего профиля, а не evidence отсутствия данных.
- `source_archive_status=verified` — последнее подтверждённое состояние архива. EOF, нулевой SEM backlog и finalize не подтверждены. `finalize` не вызывался; новый ingestion не создавался.

#### 17.10.2. Граница вывода и безопасное продолжение

- `prior_write_pending`, внутренняя ошибка инструмента и `target_warming` не доказывают, что корректирующий пакет страницы 366 был применён или отвергнут по содержимому. Они не локализуют дефект в reader, BGE, PostgreSQL, controller, transport, receipt resolution или Dataset persistence и не устанавливают общий root cause с другими случаями.
- Не создавать новый ingestion, не менять page identity/receipt/source_text/region keys/chunk keys, не переотправлять страницу 453 и не продвигаться к следующему cursor. После восстановления получить авторитетный status для того же ingestion.
- Если status снова указывает на SEM correction страницы 366, получить/использовать её актуальный `accepted_page` и повторять тот же корректирующий пакет только после снятия writer guard; если статус указывает `wait`, соблюдать идентичность pending operation и интервал status 30–60 секунд.
- После разрешения SEM correction продолжить только с cursor/next_action, возвращёнными status. До finalize отдельно подтвердить физический EOF/хвост, полный архив/receipt, source research и `semantic_pending_pages=0`. Только `state=finalized / next_action=done` завершает импорт. Slack не использовался.


### 17.10. Liv-, Esth- und Curländisches Urkundenbuch. Band 11 — 2026-12-25

**Источник:** *Liv-, Esth- und Curländisches Urkundenbuch. Band 11 (1905)*  
**document_id:** `f90bc80b-85cc-465d-87f8-2de4327c2955`  
**ingestion_id:** `96f97dae-b49d-46cf-a245-18585f3aaf52`

#### 17.10.1. Подтверждённые наблюдения

- Первичный `book_ingest(status)` для exact ingestion вернул `staged / continue_pages`, `next_cursor=4`, `source_archive_status=verified`, предупреждение `model_authored_research_pending`.
- `book_pages(cursor=4,batch_size=4)` фактически выдал одну страницу: physical index 4, печатная стр. VI / Vorwort, `page_id=b840556e-bfe6-546d-a67f-c44116e89909`, source-image receipt `9d7d0486f4c752142a995773fbdf48616aa32a3cfd16999732c0fb11381d1b6c`, page cursor `next_cursor=5`. Изображение было открыто и визуально прочитано: перечень архивных источников, итоговые числа 441 полностью напечатанный документ, 429 регестов/извлечений и около 255 кратко упомянутых документов, а также весь нумерованный указатель источников.
- Попытка `book_ingest(stage)` с подготовленным здесь транскриптом и новым bounded packet получила `invalid_query / native_pending_payload_changed`. Это означает, что RKB обнаружил уже существующий pending payload, отличный от предложенного; ожидаемый payload/digest этим ответом не раскрыт.
- Два ближайших вызова `book_ingest(status)` завершились инструментальной внутренней ошибкой без ответа handler. Последующий успешный authoritative status для того же ingestion показал `processing / wait`, сообщение `Exact native command pending apply and durable outcome; resume same operation`, `next_cursor=null`, `warnings=[]`, archive `verified`.
- Ни один ответ не подтвердил APPLIED/Saved для страницы VI, её SEM-публикацию, нулевой SEM backlog, физический EOF, завершённый source research или finalize.

#### 17.10.2. Граница вывода и безопасное продолжение

- Страница VI была выдана и визуально просмотрена, но до durable apply не считается принятой. Ошибка `native_pending_payload_changed` не является page-content/SEM review и не разрешает исправление путём повторного payload-варианта.
- Не создавать новый ingestion; не переотправлять подготовленный изменённый stage; не перечитывать уже принятые страницы; не запрашивать физическую страницу 5 и не финализировать, пока тот же ingestion находится в `processing / wait`.
- Следующий безопасный шаг: повторно проверить authoritative `book_ingest(status)` того же ingestion с интервалом 30–60 секунд до durable outcome. После снятия wait продолжить только по фактическому `next_action` и `next_cursor`; если исход pending-команды не становится известен, найти её точную идентичность через существующий RKB operation/source-history path, а не угадывать payload. Для finalize отдельно подтвердить TEXT+SEM по каждой странице, физический EOF/хвост, полный archive receipt, completed source research и `semantic_pending_pages=0`. Только `state=finalized / next_action=done` завершает импорт. Slack не использовался.


#### 17.10.3. Semantic correction accepted by handler; durable apply remains pending — 2026-12-25

- После `target_warming` авторитетный status для exact ingestion восстановился и вновь показал `needs_review / continue_pages / next_cursor=381`.
- Корректирующий stage страницы 366 (physical 381) был повторён с тем же page_id, source image receipt, source_text, регионами и chunk keys; handler принял packet и вернул `state=processing`, `next_action=continue_pages`, `next_cursor=469`, archive `verified`.
- Последующий status для того же ingestion вернул `processing / wait`, `next_cursor=null`, с сообщением `Exact native command pending apply and durable outcome; resume same operation`. По инструкции тот же неизменённый stage был повторён; ответ и следующий status всё ещё оставались `processing / wait` с тем же pending message. Следовательно, page 366 packet принят handler, но durable apply/Saved не подтверждён.
- Положительный search по странице 453 ранее возвращал `prior_write_pending=false` и полные chunks, однако это не доказывает применение SEM страницы 366 или глобальный zero backlog.
- Следующий безопасный шаг — status этого exact ingestion через 30–60 секунд и повтор только того же pending stage при `wait`; не вызывать `book_pages(cursor=469)`, пока pending apply не разрешён. Не создавать новый ingestion, не менять page identity/content/semantics, не финализировать. EOF, `semantic_pending_pages=0` и `finalized/done` не подтверждены.


#### 17.10.3. Reconciliation and page-level read remain unavailable — 2026-12-25

- A later authoritative `book_ingest(status)` still returns `processing / wait`, `next_cursor=null`, message `Exact native command pending apply and durable outcome; resume same operation`, archive `verified`, warnings empty. No durable apply result is exposed.
- Launcher task metadata for the exact `book_task_id=de27f8e1-9b07-46e4-bcf8-c36d639e06d0` reports `total_pages=805`, `accepted_pages=4`, `completed_pages=4`, `semantic_pending_pages=0`, `next_cursor=6`, `activity_state=processing`, `next_action=wait`. These are a separate orchestration projection and conflict with the RKB native status cursor/wait. Do not treat them as a native TEXT receipt or as proof of page 4/5 acceptance until reconciled.
- Launcher reconciliation of the preceding start job returned `reconcile_status=sent`, `reconcile_evidence=unconfirmed`, message `ChatGPT conversation unavailable; no completion proof`. The current start job remains in progress; the predecessor's work cannot be reconstructed from a confirmed reply.
- Read-only `fetch(source_id=document_id,page_start=4,page_end=4)` returned `deadline_exceeded`; page-level accepted chunk availability could not be established. `indexing_status(document_id)` and `catalog(get)` are unsupported in the active tool profile; this is not evidence that vectors/catalog entries are absent.
- Do not resend a new stage payload, do not request the next page, and do not finalize. Resolve the exact native pending operation and its durable outcome through the RKB owner/maintainer's existing operation/journal recovery path; then continue only from the authoritative status. Launcher counters remain supplementary, not a substitute for RKB receipts.


#### 17.9.5. p6 stage admitted, then exact native command remains pending — 2026-12-25

- After the p6 `prior_write_pending` guard described in 17.9.4, the exact same p6 payload was retried once the next read-only status showed `staged / continue_pages / next_cursor=6`. This time the stage handler accepted it: `state=processing`, `next_action=continue_pages`, `next_cursor=7`, `source_archive_status=verified`, `warnings=[]`.
- p6 stage identity is physical index 6, printed page 6, `page_id=59de0ec7-4ff9-5fa5-a03a-b252217921b9`, source-image receipt `81eeca96336d13e55bbd8829308fe3f7b4349d19c109209d92e0379ced689202`. It includes two chunks (historical discussion 1941–42 and an open Tehran 1943 quote tail), and the previous physical page index 5. The final quotation ends at the literal source tail `...незамерзающие порты Кенигсберг и`; its completion is not inferred.
- Two subsequent `book_pages(cursor=7,batch_size=4)` requests each failed internally without returning any page payload. No p7 page ID, source image receipt, or new cursor was produced, so p7 is not reviewed or staged.
- Subsequent exact ingestion statuses are `processing / wait`, `next_cursor=null`, `warnings=[]`, `source_archive_status=verified`, with message `Exact native command pending apply and durable outcome; resume same operation`. The stage admission is not treated as durable application or TEXT/SEM receipt. The next action is wait/reconcile the same pending operation; do not read p7 or alter/replay the admitted p6 payload until status authoritatively resolves the pending command.
- RKB code inspection (current `kaggle_native_source_intake.py`) shows that this status represents an existing `pending_operation_key`; `_drive` settles it only with accepted command plus durable apply receipt, and retains wait when Dataset durability has not yet been proved. A new stage admission is separately guarded by scoped pending/unknown writer state and journal sequence equality. This explains why a successful stage handler response is not yet a durable text/semantic completion; it does not identify which external subsystem is responsible for the current delay.
- No physical EOF, tail, complete archive/page receipt, source-research completion, zero semantic backlog, or finalization has been established. Continue read-only status at 30–60 second intervals until this same command is resolved, then resume only from the authoritative cursor. Never create a new ingestion, skip p7, resend p0–p5, or finalize. Slack not used.


### 17.11. Geographie Ostpreußens — page renderer repeatedly unavailable — 2026-12-25

**Источник:** *Geographie Ostpreußens*  
**document_id:** `6b60887c-f918-455c-9a17-8b371f71e73a`  
**ingestion_id:** `ed70ec07-c909-4e7a-9df9-d967a9024aea`

#### 17.11.1. Подтверждённые наблюдения

- Первичный `book_ingest(status)` для exact ingestion успешно вернул `staged / continue_pages`, `next_cursor=11`, `source_archive_status=verified`, предупреждение `model_authored_research_pending`.
- `book_pages(cursor=11,batch_size=4)` завершился внутренней ошибкой инструмента без payload. Немедленная повторная попытка того же read-only вызова также завершилась внутренней ошибкой без структурированного ответа handler.
- Следующий authoritative `book_ingest(status)` того же ingestion вновь подтвердил `staged / continue_pages / next_cursor=11`, archive `verified`, source research pending. После этого одна повторная попытка `book_pages(cursor=11,batch_size=4)` снова завершилась внутренней ошибкой без payload.
- Заключительный authoritative `book_ingest(status)` по-прежнему вернул `staged / continue_pages / next_cursor=11`, archive `verified`, warning `model_authored_research_pending`. Cursor не продвинулся.
- Ни одна попытка `book_pages` не вернула страницу, image receipt или визуальный материал. Новый stage не отправлялся; принятие страниц, SEM для следующих страниц, source-research completion, EOF и finalize не подтверждены.

#### 17.11.2. Граница вывода и безопасное продолжение

- Повторяемая ошибка подтверждает только недоступность page-renderer вызова на этих попытках. Она не устанавливает причину в reader, BGE worker, PostgreSQL, controller/broker, transport, archive или Dataset persistence и не доказывает общий root cause с другими случаями.
- Не создавать новый ingestion, не менять pending/accepted данные, не реконструировать отсутствующие сканы и не stage-ить страницы без выданного изображения и receipt.
- После восстановления чтения продолжить тот же ingestion с подтверждённого `cursor=11`; обрабатывать только реально выданные страницы. При новом authoritative `processing / wait` соблюдать интервал status 30–60 секунд и не менять pending payload.
- До finalize отдельно подтвердить TEXT и SEM для каждой страницы, физический EOF/хвост, полный archive receipt, completed source research и `semantic_pending_pages=0`. Только `state=finalized / next_action=done` завершает импорт. Slack не использовался.

#### 17.10.4. Rejected SEM-only packet refined against accepted chunk UUIDs — 2026-12-25

- `fetch(source_id, page_start=381, page_end=381)` now succeeded. It confirmed the three already-applied accepted chunks and their exact source evidence IDs:
  - `p366-c1`: chunk `eb25e007-caf5-5294-bd7f-cadc8792b3c1`, region `1b8965a3-5b63-53a2-8ffc-025402397d65`.
  - `p366-c2`: chunk `cd4b9000-73d6-5b58-9a2b-c4403fca0162`, region `007179d4-10f1-5000-a4a0-558d6b61b1d7`.
  - `p366-c3`: chunk `ec21cf70-7cb8-5b9c-a3bd-9b520aae10dc`, region `778796e0-f3c7-5215-9079-4609725c667a`.
- Search for `Handwerksschutzgeld Eigenkäthner Ermeland` returned the complete printed page 366 passage with `prior_write_pending=false`, `main_state=ready`, data/projection sequence 69502. The text is still retrievable; this does not prove SEM correction is applied.
- `graph_fetch` for pre-existing Ermeland and Westpreußen references returned `state=candidate` and `semantic_status=model_authored_source_claim_not_verified_identity_or_geometry`. They are not verified identities; do not pass their UUIDs as explicit `entity_id` reuse.
- SEM-only correction attempts retaining exact page identity/source text/region keys/chunk keys but using unverified `entity_id` values were rejected with `native_source_packet_input_invalid`. A later correction used unique source-global keys without explicit IDs and exact accepted `chunk_id/region_id` evidence; its handler response is currently `processing / wait`, `next_cursor=null`, same pending-apply message, archive `verified`.
- During this window, `book_pages(cursor=469)`, a repeat read of `book_pages(cursor=381)`, and `book_find(view=units)` returned internal/deadline errors. Do not treat any of these failed reads as an empty result or as evidence that the source has ended. The authoritative latest state remains `processing / wait`; do not advance to cursor 469 until it resolves.
- External bibliography was cross-checked: volume 4 is 1821; the contents list the List article from p337 and Wutzke’s Drewenz article at p425, followed by Veit’s Memel-harbour article at p458, with the register at p525. The current p453 belongs to Wutzke’s article. No source EOF or zero SEM backlog has been established.
- No finalization attempted. Keep the exact pending operation identity; do not create a new ingestion or replay accepted text as a new document.


#### 17.10.5. Prior-packet guard and repeated target-warming status — 2026-12-25

- After the latest five-entity SEM correction attempt for accepted page 366, a repeat stage call returned `processing / wait`, `next_cursor=null`, `warnings=["previous_packet_applying"]`, with the explicit message: `This stage input is not accepted. Previous packet is still being applied; call status until ready, then resend this same stage`.
- One five-entity packet remains the admitted pending operation, with distinct source-global keys for Ermeland, Westpreußen, the Ostpreußisches Regierungs-Departement, Amt Lonkorreck and Amt Folkemit. Its prior stage admission used exact accepted page/chunk/region identities and `GraphEvidence.chunk_id/region_id` UUIDs, without asserting unverified candidate `entity_id` values. A subsequent repeat included a malformed Folkemit chunk UUID and was expressly not accepted because the preceding packet was still applying; do not treat that repeat as the admitted packet.
- Subsequent read-only `book_ingest(status)` responses repeatedly return `state=processing`, `next_action=wait`, `next_cursor=null`, message `Target warming; resume book_ingest(status)`, with `source_archive_status=null`. The last positive archive state remains `verified`; the null field does not prove loss or corruption.
- Follow the explicit previous-packet guard: poll authoritative status at 30–60 second intervals; do not submit any stage while the earlier packet is applying. Once the target is ready, resolve the admitted packet before cursor advancement. If a new correction is required, use accepted UUIDs exactly; p366-c3 chunk UUID is `ec21cf70-7cb8-5b9c-a3bd-9b520aae10dc`, region UUID `778796e0-f3c7-5215-9079-4609725c667a`.
- External table-of-contents review confirms List p337, Faber p381, Wutzke Drewenz p425, Veit Memel harbour p458, meteorological section p517, register p525, then corrections. Printed p525 is not evidence of physical EOF.
- No p469 page was read, no new TEXT was staged, no EOF or SEM-zero receipt obtained, and no finalize attempted.

### 17.12. Этот удивительный песок (1983) — packet apply ожидает, затем target warming — 2026-12-25

**Источник:** *Этот удивительный песок* / Т. Г. Буруковская (1983).  
**document_id:** `f47c6db1-4e32-45e8-87fe-a2893d5da831`  
**ingestion_id:** `ce108ad0-ba50-460c-ab7d-ce092daa0105`  
**Task Launcher job:** `52f8b020-5af0-4139-bba4-d4a3c159bcd5`

#### 17.12.1. Подтверждённые наблюдения

- Первичный `book_ingest(status)` для exact ingestion подтвердил существующий source, `state=staged`, `next_action=continue_pages`, `source_archive_status=verified`; нового ingestion не создавали.
- Пакет физических страниц 0–3 был принят; последующий status вернул `staged / continue_pages`, `next_cursor=4`, archive `verified`. RKB search вернул два полных фрагмента обложки (автор/заглавие и аннотация), `status=ok`, `prior_write_pending=false`.
- Отдельная `metadata.catalog_update` принята и подтверждена поисковой проекцией: `Этот удивительный песок`, автор `Т. Г. Буруковская`, 1983.
- Пакет физических страниц 4–5 был принят; после ожидания status вернул `staged / continue_pages / next_cursor=6`, archive `verified`. RKB search затем вернул полный текст рецензентов (С. М. Кравченко, М. С. Бараш), оформителей (Е. В. Полякова, Н. Ф. Маркова), шифр, издательские коды и copyright; `prior_write_pending=false`.
- Физическая страница 6 (`page_id=1823254b-3935-5fe5-bc60-ef42d0994c3c`, image receipt `471d1c92b179cb27396ba368b6614cfff17f2e64359edd58a0626789e6da79fc`) визуально прочитана и stage принял пакет с `next_cursor=7`. После последующего status пакет стал `staged / continue_pages / next_cursor=7`, archive `verified`. Search вернул полный авторский текст и благодарность рецензенту на locator `pages 7`; `prior_write_pending=false`.
- Физическая страница 7 (`page_id=d5f3f453-9b15-52e5-b22e-93022bd6f723`, image receipt `aab106c9880b7005dbfa2c3c71f80d8930e7b80fd7971f1243e31296f17968db`) визуально прочитана: заголовок «СОКРОВИЩЕ ПОД НОГАМИ», подпись «Обычный гранит. На фоне красного полевого шпата сплели забавный узор кристаллы кварца и слюды», крупная чёрно-белая фотография гранита. Stage handler принял этот пакет с `next_cursor=8`, но следующий stage страницы 8 получил `previous_packet_applying`; это не было принятием страницы 8.
- Физическая страница 8 (`page_id=17e6776e-7b8f-5812-9914-d9f076c39f90`, image receipt `b104839fbf5572edc09006cfd2c9ee8274526f2604f5315bf20e6ff76687c14b`) визуально прочитана: подпись «И снова — гранит, правда, не совсем обычный, пейзажный» и крупное изображение образца. Её stage не принят, так как предыдущий пакет ещё применялся.
- После этого `book_ingest(status)` сначала вернул `processing / wait`, `Exact native command pending apply and durable outcome`, archive `verified`. Последующие status вернули `Target warming; resume book_ingest(status)`, без cursor и без `startup_ref`; в этих ответах `source_archive_status=null`. Последнее положительное состояние архива — `verified`.
- Внешнее библиографическое исследование: каталог КГТУ/ИРБИС указывает Татьяну Григорьевну Буруковскую (1942–2010), библиографию на с. 133, минералогическую/геологическую тематику и состав из 141 основной страницы, [2] и [15] листов цветных фотографий; каталог БГАРФ и официальный исторический альманах Калининграда указывают 143 с. Это не подменяет физическую проверку хвоста оригинального DjVu.

#### 17.12.2. Граница вывода и безопасное продолжение

- Принятие stage handler не доказывает durable Dataset apply или завершённую SEM. Для страниц 0–6 есть последующие `staged` statuses и/или поисковое подтверждение; для страницы 7 её TEXT/SEM durable outcome в последнем состоянии не подтверждён; страницу 8 нельзя считать принятой.
- Повторяемые `Target warming`/внутренняя ошибка инструмента не локализуют дефект в renderer, BGE, PostgreSQL, controller, transport, archive receipt или Dataset persistence и не доказывают общий root cause с другими ingestion.
- Не создавать новый ingestion, не переотправлять принятые страницы 0–6, не менять identity/source text/region/chunk keys ожидающего пакета p7 и не stage-ить p8 до снятия previous-packet guard. Следующий безопасный шаг — authoritative `book_ingest(status)` того же ingestion с интервалом 30–60 секунд; после восстановления использовать только возвращённый `next_action/next_cursor`, затем повторить прежний неизменённый p8 stage.
- SEM zero backlog, физический EOF/хвост, полный archive/page receipt, completed research и `state=finalized / next_action=done` не подтверждены. `finalize` не вызывался. Slack не использовался.

### 17.13. Kuršių Nerijos vietų vardai — pending stage и target warming — 2026-12-25

**Источник:** *Kuršių Nerijos vietų vardai* (Dalia Kiseliūnaitė, Laima Simutytė; Klaipėda, 2005).  
**document_id:** `66e78c4e-9b0b-4ab7-aa0c-0fd9822efe66`  
**ingestion_id:** `0abf3b4b-676b-4f48-9b13-9e937a537713`

#### 17.13.1. Подтверждённые наблюдения

- Первичный `book_ingest(status)` для exact ingestion подтвердил `staged / continue_pages / next_cursor=172`, `source_archive_status=verified`; source-research warning присутствовал.
- Физические страницы 174–177 были визуально прочитаны и приняты последовательными stage-пакетами. После p177 status подтвердил `staged / continue_pages / next_cursor=176`, archive `verified`.
- Пакет страницы 178 был принят и после обработки подтверждён как `staged / continue_pages / next_cursor=177`, archive `verified`. Страница содержит начало раздела о микротопонимах, ранние упоминания Cropsteyn, Gaussutte, Bollwik и ссылку на C. Hennenberger.
- Пакет страницы 179 был принят; последующий status подтвердил `staged / continue_pages / next_cursor=178`, archive `verified`. В нём записаны балтийские, германские, финские и переводные названия дюн/холмов; `Schwarzer Berg` переиспользован как уже существующая сущность.
- Пакет страницы 180 первоначально был отклонён из-за повторного graph candidate key для Birßt; исправленный пакет с единой записью Birßt был отправлен и handler вернул `processing / continue_pages / next_cursor=179`, archive `verified`. Далее handler и status неоднократно возвращали `processing / wait`, `next_cursor=null`, `next_action=wait`. Отдельные чтения статуса сообщали `Target warming; resume book_ingest(status)`, без текущего archive/indexing поля. Последнее положительное archive receipt до warming — `verified`.
- Физическая страница 181 была выдана и визуально прочитана. Она завершает рассуждение о происхождении cape names, начинает раздел о бухтах, сообщает counts 33 Baltic / 8 German / 11 translations и приводит один объект с вариантами `Borkupas / Alsmins Bucht / Alksnių įlanka`. Повторная stage-попытка страницы 181 была отклонена с `previous_packet_applying`; это не принятие страницы 181.
- `profile()` подтвердил только service `regional_knowledge`; `indexing_status(document_id)` в активном tool profile вернул `tool_not_supported_in_profile`. Это ограничение доступного профиля, а не доказательство отсутствия или наличия векторов.
- Внешняя библиографическая сверка указывает на издание 2005 года с ISBN 9955-18-036-6; каталоговое описание книги охватывает 430 лексем и 1 042 орфографических варианта. Эти сведения не заменяют проверку физического хвоста оригинала.

#### 17.13.2. Граница вывода и безопасное продолжение

- Durable TEXT/SEM apply для страницы 180 не подтверждён последним авторитетным status; handler admission не трактуется как Dataset Saved. Страница 181 визуально проверена, но её stage был явно отвергнут previous-packet guard и должен быть повторён неизменным только после разрешения предыдущего пакета.
- Повторяемый `Target warming` показывает недоступность текущего target для завершения операции на момент наблюдения, но не локализует причину в renderer, BGE, PostgreSQL, controller/broker, transport, archive или Dataset persistence. Не считать его доказанным root cause.
- Не создавать новый ingestion, не менять pending p180 payload и не продвигать cursor вслепую. Сверять exact ingestion status с интервалом 30–60 секунд; при снятии wait повторить тот же pending stage, если status этого требует, затем отправить ранее прочитанный p181 payload без изменения. Только после подтверждения — читать следующую страницу с authoritative cursor.
- EOF, полный физический хвост/receipt, completed source research, zero SEM backlog и `state=finalized / next_action=done` не подтверждены. Finalize не вызывался. Slack не использовался.


#### 17.14. Liv-, Esth- und Curländisches Urkundenbuch Bd. 11 — p6–p9 stage validation and target warming — 2026-12-25

**document_id:** `f90bc80b-85cc-465d-87f8-2de4327c2955`  
**ingestion_id:** `96f97dae-b49d-46cf-a245-18585f3aaf52`  
**Task Launcher job:** `bf3a261a-e00e-47e6-8d5a-e44d92925427`

- RKB status had returned to `staged / continue_pages / next_cursor=6`, archive `verified`. An independent catalog metadata correction (Philipp Schwartz; Riga/Moskau; Kommissionsverlag J. Deubner; 1905; 1450–1459) was submitted. RKB later returned to `staged / continue_pages / next_cursor=6`; catalog query was attempted but hit `deadline_exceeded`, so metadata application is not independently read back.
- Physical p6–p9 were read in sequence via `book_pages`, all original images visually reviewed and complete. P6 `f3b6fd6f-3af5-5862-b2ef-0a4417e33ad5`, receipt `bf6ccbf2b1204ef9014dfe31f077f2c2eb59ccc00a9b6c9d8371ac26df03e71d`; p7 `fa26530d-48f0-5bc2-9812-ea3ca44708a8`, receipt `0352317b2c679722673811d942f608e9c56272067833a759357b200c5609a78a`; p8 `f2c5d4b4-089a-5657-8b82-957e5e2b390d`, receipt `8cbdedae867f583ea0aa98d395dd0c0aef2ec6bb97168facc5cfd6a285b4e78b`; p9 `48742eec-fd72-5073-bd64-a1d8114f4ddc`, receipt `db0046ef293557b3a59baea0f786674a192d56c27d897823595e76628e656555`. All are single-column prose, no tables/illustrations. Final reader cursor after p9 was `10`; none of these four pages has been durably accepted by a successful stage in this session.
- A single four-page bounded stage with source regions, chunks and seven narrative candidates failed validation before publication: `invalid_input`, hints `story_candidates.0.basic_variant:value_error`, `story_candidates.1.basic_variant:value_error`. Cause in payload assembly: sentence separator spaces were omitted from narrative block coverage. Correct body ranges to cover every codepoint continuously, including separators; then retry the four already-issued pages only, no need to re-read them.
- After this validation rejection, authoritative status returned `processing / wait`, `Target warming; resume book_ingest(status)`, `next_cursor=null`, `source_archive_status=null`. Repeated polling continued to report warming. Do not retry the stage or read cursor 10 until the same ingestion exits wait and returns a usable authoritative cursor/action.
- External research confirmed edition identity through BHK (Band 11: 1450–1459, Philipp Schwartz, Riga–Moskau 1905) and Tartu University (Kommissionsverlag von J. Deubner, 1905). Deutsche Biographie's entry for Johann von Mengede corroborates his 1450 election and political conflict with Archbishop Silvester Stodewescher; Universität Hamburg's Prussian document regesta provide independent records for 1455 Danish support and 1458–59 truce context. This research has not yet been committed as RKB source_import research-complete.
- Launcher task metadata is a distinct projection and must not substitute for RKB receipts. Latest prior projection showed five accepted/completed pages, zero semantic_pending_pages, cursor 6, but the RKB native status currently returns target warming. The task is not finalized. Do not call finalize.

**Next safe action:** wait/poll authoritative status every 30–60 seconds. Once out of wait, submit corrected stage for exact p6–p9, with narrative body blocks having continuous `[0, body.length)` coverage. Then continue from returned cursor through all 805 physical pages; verify SEM completion page by page, physical EOF/tail and archive receipt; finish source research; validate zero SEM backlog; only `state=finalized / next_action=done` completes the import. Slack was not used.

#### 17.12.3. Startup reference obtained from exact-source search — 2026-12-25

- A read-only RKB search for the exact p7 caption, scoped to this `document_id`, returned `status=pending`, `reason=target_warming`, `main_state=starting`, `retrieval_mode=lexical_only`, `prior_write_pending=false`, and the startup reference `rkb:startup:v1:5b0359ba-cf9a-4fa6-b729-688781e680f4`. No search results were returned; this is not evidence that the p7 text is absent.
- `startup_status` for that same ref returned `status=pending`, `reason=runtime_termination_pending`, `eta_seconds=null`, `notebook.status=draining`, `launch_state=dispatched`, `provider_version=474`, `connection_generation=18`, `heartbeat_age_seconds=12.295`, `read_ready=false`, `health.reason=notebook_not_ready`.
- Two further read-only polls for the same startup ref failed internally without a structured handler response. No new startup was requested; the exact startup ref remains unchanged.
- These health signals establish only the current startup-status response. They do not prove a specific root cause or the state of the earlier p7 native stage. Continue polling the same startup ref; after ready, repeat the exact search arguments, then reconcile the exact ingestion via `book_ingest(status)` before staging p8.


#### 17.10.6. Captured cold-start reference; startup status tool failed internally — 2026-12-25

- `book_find(query="Beiträge zur Kunde Preußens Bd. 4 1821", view="catalog")` failed with structured backend detail `status=unavailable`, `reason=target_warming`, read trace `7032dc619b6b43a7847ce429616e4475`, attempt `a064f6b96f0b47b4a6fd0e2344d18b59`, and exact startup reference `rkb:startup:v1:5b0359ba-cf9a-4fa6-b729-688781e680f4`.
- The returned `startup_ref` length is 51, matching the documented `startup_status` argument contract.
- Two calls to `startup_status` with that exact ref failed internally without a structured status. No `ready`, `pending`, or `unavailable` response was obtained. No retry used a different ref.
- Next: retry `startup_status` for the same ref after the client/tool error interval; then repeat the exact original catalog lookup only if status returns ready. Continue to treat the ingestion as pending and do not read cursor 469 or stage while the previous writer packet is in flight.


#### 17.13.3. Exact startup reference observed as draining — 2026-12-25

- The regional_knowledge startup reference captured in the current incident journal was checked read-only: `rkb:startup:v1:5b0359ba-cf9a-4fa6-b729-688781e680f4`.
- Its response is `status=pending`, `reason=runtime_termination_pending`, `eta_seconds=null`; health reports `notebook.status=draining`, `launch_state=dispatched`, `provider_version=474`, `connection_generation=19`, `read_ready=false`, `health.reason=notebook_not_ready`. A later poll reported heartbeat age 16.603 seconds.
- This is direct evidence that this referenced runtime is not read-ready at the observation time.
- A subsequent poll remained `status=pending / reason=runtime_termination_pending`, `notebook.status=draining`, `read_ready=false`, but the heartbeat age had returned to `1.433` seconds. A fresh heartbeat is not equivalent to read readiness. It does not identify which subsystem prevents termination or prove the cause of the ingestion's pending Dataset apply. No replacement startup was requested.
- Continue polling this exact startup reference and the exact book ingestion status at 30–60 second intervals. Once read-ready, reconcile the admitted p180 packet before retrying p181. No new source stage, page advance, or finalization while the native ingestion remains wait.


### 17.15. Kunde des Samlandes — fresh ingestion blocked by target warming — 2026-12-25

**Источник:** *Kunde des Samlandes* / Karl Emil Gebauer (1844).  
**document_id:** `6ab5d4e9-77e3-473b-b88d-0cc6268af0de`  
**ingestion_id:** `af045ddd-8557-481a-8a61-ccc3358127ba`

#### 17.15.1. Подтверждённые наблюдения

- Первый `book_ingest(status)` для exact ingestion вернул `state=processing`, сообщение `Target warming; resume book_ingest(status)`, `next_cursor=null`, `next_action=wait`, `source_archive_status=null`. Ingestion уже существует; новый start не вызывался.
- Повторные `book_ingest(status)` того же ingestion вернули то же ожидание. Ни `book_pages`, ни `stage` не вызывались; новые страницы не читались и cursor не продвигался.
- В этом exact ingestion status не вернул `startup_ref`. Отдельная read-only сверка ранее зарегистрированного общего startup reference `rkb:startup:v1:5b0359ba-cf9a-4fa6-b729-688781e680f4` вернула `pending / runtime_termination_pending`, `eta_seconds=null`, notebook `draining`, `launch_state=dispatched`, `provider_version=474`, `connection_generation=19`, `heartbeat_age_seconds=0.031`, `read_ready=false`, `reason=notebook_not_ready`. Это наблюдение общей startup reference; оно не доказывает отдельную причинную связь с данным ingestion и не локализует root cause.
- Внешняя библиографическая сверка: Karl Emil Gebauer, *Kunde des Samlandes oder Geschichte und topographisch-statistisches Bild der ostpreussischen Landschaft Samland*, Königsberg: Verlag der Universitäts-Buchhandlung, 1844; XII, 356 с.; немецкий язык; 22 см. Титульная страница указывает «Pfarrer in St. Lorenz» и наличие карты и двух видов. Каталог РГБ: https://search.rsl.ru/ru/record/01004432050 ; Google Books: https://books.google.com/books?id=29sAAAAAcAAJ ; скан титульного листа: https://prussia.online/Data/Book/ku/kunde-des-samlandes/Gebauer%20K.%20Kunde%20des%20Samlandes%20%281844%29%20Google%2C%20OCR.pdf#page=9 .
- Принятых TEXT/SEM страниц нет по наблюдениям этой сессии; физический EOF/хвост, полный source archive receipt, нулевой SEM backlog и finalize не подтверждены. В частности, `source_archive_status=null` не следует интерпретировать как доказательство утраты/повреждения оригинала.

#### 17.15.2. Безопасное продолжение

- Продолжать exact `book_ingest(status)` с интервалом 30–60 секунд. Не читать страницы, не отправлять stage и не вызывать finalize, пока authoritative status возвращает `next_action=wait`.
- После выхода из wait использовать только актуальный authoritative cursor/action; не создавать новый ingestion. Проверять TEXT и SEM отдельно до физического EOF, archive/receipt и `state=finalized / next_action=done`.
- Не считать общий startup reference отдельным доказательством для ingestion; он лишь подтверждает наблюдаемое состояние соответствующего startup target на момент чтения.


#### 17.10.7. Cold-start status remains pending on provider v474 — 2026-12-25

- `startup_status` was subsequently called repeatedly with the exact reference `rkb:startup:v1:5b0359ba-cf9a-4fa6-b729-688781e680f4`. After two transient internal tool errors, four structured responses all returned `status=pending`, `reason=runtime_termination_pending`, `eta_seconds=null`, `health.read_ready=false`, `health.reason=notebook_not_ready`.
- All six structured responses identify `provider_version=474`, notebook `status=draining`, `launch_state=dispatched`, `connection_generation=19`; heartbeat age changed 17.545s → 1.853s → 5.931s → 10.195s → 1.761s → 19.485s. The changing heartbeat indicates observations are being refreshed; it does not make the reader ready.
- The documented startup protocol requires repeating the exact original catalog lookup only after this same startup ref returns `ready`. Until then, the current book remains on its exact pending SEM correction and must not read cursor 469 or send a competing stage.
- This health response confirms RKB target unavailability/read-not-ready. It does not establish why the earlier page 366 SEM packet validation returned `native_source_packet_input_invalid`; keep these as separate observations.


#### 17.15.3. Фактическое продвижение импорта и расширение окна target warming — 2026-12-25

Этот подраздел уточняет первоначальные наблюдения 17.15.1–17.15.2; более свежие receipts ниже имеют приоритет.

- До первого stage был подтверждён exact ingestion: `state=staged`, `next_action=continue_pages`, `next_cursor=326`, `source_archive_status=verified`, предупреждение `model_authored_research_pending`. Новый ingestion не создавался.
- Пакет физических страниц 326–329 (печатные 307–310) был принят ответом `Accepted packet published`; authoritative response вернул `state=staged`, `next_action=continue_pages`, `warnings=[]`, `source_archive_status=verified`. Пакет содержал визуально сверенные heading/body/footnote regions, semantic chunks и два story candidates (Alt-Pillau church; St. Albrecht storm). Это подтверждает TEXT stage publication, но само по себе **не** доказывает завершение SEM для каждой страницы; SEM backlog отдельно ещё не проверен.
- Физические страницы 330–335 были реально выданы и визуально прочитаны через `book_pages`; последняя выданная страница — physical 335 / printed 316, её continuation cursor — 336. Эти страницы не подтверждены как stage-applied. Попытка сформировать пакет для p330–333 завершилась ошибкой инструмента без положительного stage receipt; её нельзя считать принятием.
- После этого exact `book_ingest(status)` повторно вернул `state=processing`, `message=Target warming; resume book_ingest(status)`, `next_cursor=null`, `next_action=wait`, `warnings=[]`, `indexing=null`, `source_archive_status=null`. Попытка `book_pages(cursor=336,batch_size=4)` вернула domain error `status=unavailable, reason=target_warming, error_class=domain`. Следовательно, cursor 336 пока нельзя читать/продвигать и никакой конкурирующий stage отправлять нельзя.
- Важное исправление к первоначальной записи: фраза «ни book_pages, ни stage не вызывались; принятых TEXT/SEM страниц нет» больше не соответствует наблюдениям. Принятый TEXT пакет p326–329 есть; p330–335 прочитаны, но не stage-applied. SEM для p326–329 пока не подтверждён.
- Общий startup ref `rkb:startup:v1:5b0359ba-cf9a-4fa6-b729-688781e680f4` остаётся отдельным runtime наблюдением и не является startup_ref этого ingestion. Exact ingestion status startup_ref не вернул; не приписывать этому ingestion причинную связь с состоянием общего runtime.
- Внешняя библиографическая идентификация дополнительно подтверждена каталогом РГБ и Google Books: Karl Emil Gebauer, *Kunde des Samlandes oder Geschichte und topographisch-statistisches Bild der ostpreussischen Landschaft Samland*, Königsberg, Verlag der Univ.-Buchhandlung, 1844; XII, 356 страниц, немецкий язык. РГБ: https://search.rsl.ru/ru/record/01004432050 ; Google Books: https://books.google.com/books?id=29sAAAAAcAAJ . Это исследовательское подтверждение, но отдельный `metadata.catalog_update` в RKB ещё не отправлялся/не подтверждён.
- На момент этого обновления: физический EOF/хвост не проверен; archive status сейчас null (последний положительный receipt — verified на принятом пакете p326–329); source research остаётся неполным; SEM backlog unknown; `validate`/`finalize` не вызывались; `state=finalized / next_action=done` не получены. Не объявлять книгу завершённой.

**Следующий безопасный шаг:** продолжать exact `book_ingest(status)` с интервалом 30–60 секунд. Только после выхода из `wait` использовать актуальный cursor/action, reconciliate pending writer и stage следующий пакет, начиная с p330. Затем отдельно подтвердить SEM каждой страницы, выполнить metadata catalog update и завершить проверку EOF/archive/research до finalize. Slack не использовался.


### 17.16. Schulwesen in Königsberg — fresh ingestion blocked by target warming — 2026-12-25

**Источник:** *Schulwesen in Königsberg*.  
**document_id:** `c9b6953c-a66b-41df-aaf3-06b5410d0399`  
**ingestion_id:** `dc2e8952-f55d-45dd-8f0f-22b95577161e`  
**Task Launcher job:** `1baf59c5-cde4-4ee1-9e84-9fd8ce3bdd24`

#### 17.16.1. Подтверждённые наблюдения

- Первичный `book_ingest(status)` для exact ingestion был вызван первым. Он вернул `state=processing`, сообщение `Target warming; resume book_ingest(status)`, `next_cursor=null`, `next_action=wait`, пустые warnings, `indexing=null`, `source_archive_status=null`. Exact response не содержал `startup_ref`.
- Несколько последующих status-проверок того же ingestion с интервалами около 35 секунд вернули тот же `processing / wait / Target warming`; cursor не появился. Новый ingestion не создавался. `book_pages`, `stage`, `validate` и `finalize` в этой сессии не вызывались; физические страницы ещё не выдавались и не проверялись.
- Отдельная read-only проверка ранее известного общего startup reference `rkb:startup:v1:5b0359ba-cf9a-4fa6-b729-688781e680f4` вернула `status=pending`, `reason=runtime_termination_pending`, `eta_seconds=null`; health: notebook `draining`, `launch_state=dispatched`, `provider_version=474`, `connection_generation=19`, `heartbeat_age_seconds=1.531`, `read_ready=false`, `reason=notebook_not_ready`.
- Этот startup reference является отдельным общим runtime наблюдением: exact status данного ingestion не вернул его как собственный `startup_ref`. Не приписывать этому ingestion причинную связь с draining общего runtime и не объявлять root cause.
- По этой сессии нет подтверждения принятых TEXT/SEM страниц; SEM backlog остаётся неизвестным, а не нулевым. `source_archive_status=null` не доказывает потерю или повреждение оригинала. EOF/хвост, полный archive/page receipt, source research, нулевой SEM backlog и finalized state не проверены.

#### 17.16.2. Безопасное продолжение

- Продолжать `book_ingest(status)` только для `dc2e8952-f55d-45dd-8f0f-22b95577161e` с интервалом 30–60 секунд. Пока `next_action=wait`, не вызывать `book_pages`, `stage` или `finalize`.
- После выхода из wait использовать только выданные RKB cursor/action и страницы, действительно возвращённые renderer. Сохранять тот же ingestion; отдельно подтверждать TEXT и SEM для каждой принятой страницы.
- Перед finalize проверить физический EOF/хвост, archive/receipt, source research и нулевой SEM backlog. Завершение — только `state=finalized / next_action=done`. Slack не использовался.


### 17.16. Женщины Пруссии — fresh ingestion blocked by target warming — 2026-12-25

**Источник:** *Женщины Пруссии* (внешняя библиографическая сверка: Л. Довыденко; Калининград, 2004; музейный каталог указывает 108 с.).
**document_id:** `6ae603b4-78b1-462a-a8e4-448397690861`  
**ingestion_id:** `0235596b-b798-4f0c-ba95-77cf33f0526d`  
**Task Launcher job:** `252cf6a0-bc8d-4e39-95e9-9eae9dbacb8e`

#### 17.16.1. Подтверждённые наблюдения

- Первый и три последующих вызова `book_ingest(command=status)` для этого exact ingestion вернули `state=processing`, сообщение `Target warming; resume book_ingest(status)`, `next_cursor=null`, `next_action=wait`, `tail_refs=[]`, `indexing=null`, `source_archive_status=null`. Новое чтение страниц и stage не выполнялись; новый ingestion/start не создавался.
- Отдельная проверка ранее зарегистрированного startup reference `rkb:startup:v1:5b0359ba-cf9a-4fa6-b729-688781e680f4` вернула `status=pending`, `reason=runtime_termination_pending`, `eta_seconds=null`; health: notebook `draining`, `launch_state=dispatched`, `provider_version=474`, `connection_generation=19`, `read_ready=false`, `health.reason=notebook_not_ready`, heartbeat age 0.866 s. Это наблюдение общей startup reference; оно не доказывает отдельную причинную связь с этим ingestion и не локализует root cause.
- Внешняя библиографическая сверка по каталогу музейного фонда указывает на Л. Довыденко, 2004 год и 108 страниц. Это не заменяет титульный лист/импринт выданного оригинала и не подтверждает полноту source archive.
- Ни один `book_pages` или `stage` для данного ingestion ещё не вызван: принятых TEXT/SEM страниц нет по наблюдениям этой сессии. EOF/хвост, полный archive/page receipt, нулевой SEM backlog и finalize не подтверждены.

#### 17.16.2. Безопасное продолжение

- Продолжать сверку exact `book_ingest(status)` с интервалом 30–60 секунд; отдельно использовать только указанный startup reference, пока он остаётся актуальным для этого startup. Не вызывать `book_pages`, `stage` или `finalize` при `next_action=wait`.
- После выхода из wait использовать только authoritative `next_action/next_cursor`, не создавать новый ingestion. Проверять TEXT и SEM отдельно на каждой прочитанной странице; перед finalize подтвердить физический EOF/хвост, полный исходный архив/receipt, source research и нулевой SEM backlog.
- Повторяемый `Target warming` подтверждает недоступность target на момент этих наблюдений, но не устанавливает причину внутри renderer, BGE, PostgreSQL, controller/broker, transport, archive или Dataset persistence. Slack не использовался.

**Внешняя библиографическая ссылка:** https://www.sinref.ru/000_uchebniki/02700kultura/993_Katalog_muzei_fond_muzei_7/031.htm


#### 17.13.4. Identical p180 stage retry rejected before handler — 2026-12-25

- After an authoritative `book_ingest(status)` returned `processing / wait`, the exact same p180 stage payload was retried without changes to source text, page identity, regions, chunks or graph candidates.
- The retry failed at tool transport/domain admission with `status=unavailable`, `reason=target_warming`, `error_class=domain`. No stage-apply receipt was returned. This is a runtime-availability failure, not a source-payload rejection, and is not evidence that the p180 packet applied or was rolled back.
- Keep p180 as the single pending write. Do not retry with a changed payload or advance to p181 until the same ingestion status and startup reference show the prior write can safely resume.


#### 17.10.8. Accepted-page metadata must be refreshed before a correction retry

- After restoration, before any new SEM correction, retrieve the full exact `accepted_page` for physical page 381 and preserve its original bounding boxes, `previous_physical_page_index`, and source-unit boundaries along with the already confirmed text/UUIDs. Prior correction attempts must not be used as evidence for geometry fields.


#### 17.15.4. Repeated startup and ingestion status remain pending — 2026-12-25

- After the import note above, two more `startup_status` calls using the exact same reference `rkb:startup:v1:5b0359ba-cf9a-4fa6-b729-688781e680f4` again returned `status=pending`, `reason=runtime_termination_pending`, `eta_seconds=null`, `notebook.status=draining`, `launch_state=dispatched`, `provider_version=474`, `connection_generation=19`, `read_ready=false`, `health.reason=notebook_not_ready`. Heartbeat ages were 13.565 s and 0.859 s; the changing heartbeat indicates renewed observations, not readiness.
- Two further exact `book_ingest(status)` calls for ingestion `af045ddd-8557-481a-8a61-ccc3358127ba`, separated by the startup checks, returned the same `processing / Target warming / next_cursor=null / next_action=wait`, with `indexing=null` and `source_archive_status=null`.
- No new book page stage or finalization was attempted during this interval. p326–329 remain the last positively accepted TEXT packet; p330–335 remain read-only visual review, not confirmed applied. SEM zero-backlog remains unproven.
- This confirms persistent non-readiness in the exact startup reference and persistent target warming in the exact ingestion, but still does not establish a causal subsystem or root cause. Do not start a successor runtime or change the ingestion payload as a workaround. Continue the same 30–60 s status protocol; only resume pages when the exact ingestion returns a usable authoritative action/cursor.


#### 17.16.3. Продолжение ожидания в той же сессии — 2026-12-25

- После первоначальной записи 17.16.1 выполнены дополнительные read-only проверки exact ingestion с интервалами около 35 секунд. Все они вернули `processing / Target warming / next_action=wait / next_cursor=null`; последний контроль после дополнительной паузы также не изменил состояние.
- Повторная проверка общего startup reference между этими опросами всё ещё возвращала `pending / runtime_termination_pending`, notebook `draining`, `read_ready=false`, provider version 474, connection generation 19. Это остаётся независимым health-наблюдением, не отдельным startup_ref этого ingestion.
- На момент завершения этой сессии ни одна физическая страница не была выдана или stage-applied. Импорт остановлен на ожидании target; новый start, book_pages, stage и finalize не выполнялись.


#### 17.10.9. Seventh startup check and latest book status — 2026-12-25

- Seventh structured `startup_status` response for exact ref `rkb:startup:v1:5b0359ba-cf9a-4fa6-b729-688781e680f4`: `pending/runtime_termination_pending`, provider v474, notebook `draining`, `launch_state=dispatched`, `connection_generation=19`, `read_ready=false`, heartbeat age 8.499 s.
- Latest exact `book_ingest(status)` for ingestion `a4d881b1-72a1-40e5-a595-0d580b20c5f1`: `processing / Target warming / next_cursor=null / next_action=wait`, `indexing=null`, `source_archive_status=null`. The last positive archive value for this ingestion was `verified`.
- No next page read, competing stage, new ingestion, or finalize was attempted. Continue same startup_ref/status route and accepted-page metadata re-read before correction retry; only `state=finalized / next_action=done` completes the import.


#### 17.10.10. Eighth startup check and terminal book status — 2026-12-25

- Eighth structured `startup_status` response for exact ref `rkb:startup:v1:5b0359ba-cf9a-4fa6-b729-688781e680f4`: `pending/runtime_termination_pending`, provider v474 notebook `draining`, `launch_state=dispatched`, `connection_generation=19`, `read_ready=false`, heartbeat age 18.349 s.
- Final status in this work interval for ingestion `a4d881b1-72a1-40e5-a595-0d580b20c5f1`: `processing`, message `Target warming; resume book_ingest(status)`, `next_cursor=null`, `next_action=wait`, `tail_refs=[]`, `warnings=[]`, `indexing=null`, `source_archive_status=null`. Last positive source archive confirmation for this exact ingestion was `verified`.
- Task Launcher job `27a61308-42c5-4410-a02b-6e28228a1e28` remains `progress`, not `done`. The admitted pending correction to accepted physical page 381/printed 366 is not durably confirmed, and next cursor 469 remains unopened.
- EOF, complete archive/receipt at final tail, `semantic_pending_pages=0`, and `state=finalized / next_action=done` have not been established. No finalize, new ingestion, parallel reader, or Slack action occurred.


#### 17.14.1. Shared startup reference still not ready — 2026-12-25

- An exact `entity_list(kinds=[person], query='Johann von Mengede', limit=3)` read attempt in the same RKB session returned `status=unavailable`, `reason=target_warming`, with startup_ref `rkb:startup:v1:5b0359ba-cf9a-4fa6-b729-688781e680f4`. The attempted call set also included other person-name queries; retry the exact Johann query after readiness and then do the remaining identity searches.
- `startup_status` for that shared reference returned `pending / runtime_termination_pending`, `eta_seconds=null`; health: notebook `draining`, `launch_state=dispatched`, `provider_version=474`, `connection_generation=19`, `read_ready=false`, `reason=notebook_not_ready`. Later startup-status calls remained pending or failed internally.
- `book_ingest(status)` for this exact ingestion also later failed internally; the last structured exact ingestion status before those internal errors was `processing / wait / Target warming`, `next_cursor=null`, `source_archive_status=null`. The startup ref is a general RKB runtime observation and is not proven to be the causal startup ref for this ingestion.
- No new page was issued, no stage retried, no accepted page re-read, and no finalize attempted while warming. The corrected four-page packet is not yet submitted; p6–p9 remain only visually read, not durably accepted.


### 17.17. Балтийские судьбы (2007) — ingestion blocked by target warming — 2026-12-25

**Источник:** *Балтийские судьбы (2007)* (название и год переданы владельцем; библиографические поля оригинала отдельно не сверены).  
**document_id:** `51b53443-a754-47db-84af-205723def2ca`  
**ingestion_id:** `9719f91b-1c1f-4f22-a04d-457c410e9ff9`  
**Task Launcher job:** `42e10618-74d1-4132-b13b-ef25b156d754`

#### 17.17.1. Подтверждённые наблюдения

- Первичный `book_ingest(command=status)` был выполнен первым для exact ingestion. Он вернул `state=processing`, `message=Target warming; resume book_ingest(status)`, `next_cursor=null`, `next_action=wait`, `tail_refs=[]`, `warnings=[]`, `indexing=null`, `source_archive_status=null`.
- Ещё две успешные структурированные проверки того же exact ingestion вернули те же значения. Это подтверждает повторяющийся `processing / wait / Target warming` на момент трёх ответов; текущая причина или подсистема не установлена.
- Последующие вызовы `book_ingest(status)` и отдельного общего `startup_status` завершились внутренней ошибкой MCP без структурированного ответа. Их нельзя трактовать как подтверждение готовности, недоступности конкретного сервиса или изменения состояния ingestion.
- Общий startup ref `rkb:startup:v1:5b0359ba-cf9a-4fa6-b729-688781e680f4` проверялся отдельно; он не был возвращён exact status этого ingestion и не является его собственным startup receipt. Внутренние ошибки при проверке ref не дают нового health-сигнала и не доказывают причинную связь с книгой.
- Пока exact ingestion оставался в `wait`, в этой сессии не вызывались `book_pages`, `stage`, `validate` или `finalize`. Поэтому чтение/принятие новых страниц этой сессией не подтверждено. Сведения о ранее принятых TEXT/SEM страницах и `semantic_pending_pages` не были предоставлены ответами status и остаются неизвестными; `source_archive_status=null` не доказывает потерю оригинала.
- Физический EOF/хвост, полный archive/page receipt, source research, нулевой SEM backlog и `state=finalized / next_action=done` не подтверждены. Новый ingestion не создавался; Slack не использовался.

#### 17.17.3. Отдельный общий startup receipt остаётся pending — 2026-12-25

- Отдельный вызов `startup_status` для ранее известного общего ref `rkb:startup:v1:5b0359ba-cf9a-4fa6-b729-688781e680f4` вернул `pending / runtime_termination_pending`, `eta_seconds=null`, `notebook.status=draining`, `launch_state=dispatched`, `provider_version=474`, `connection_generation=20`, `heartbeat_age_seconds=267.546`, `read_ready=false`, `reason=notebook_not_ready`.
- Это более позднее отдельное наблюдение общего worker health, а не собственный startup receipt этого ingestion. Оно усиливает свидетельство текущей non-readiness общего runtime на момент проверки, но не устанавливает причину внутри controller/broker, Kaggle, BGE, PostgreSQL, transport или Dataset restore и не должно трактоваться как прямое доказательство причинности для конкретной книги.
- Следующая exact `book_ingest(status)` для `9719f91b-1c1f-4f22-a04d-457c410e9ff9` снова вернула `processing / Target warming / next_cursor=null / next_action=wait`, `indexing=null`, `source_archive_status=null`. Страницы и stage по-прежнему не запрашивались; финализация невозможна до готовности target и SEM/EOF/archive proof.

#### 17.17.2. Безопасное продолжение

- Продолжать только exact `book_ingest(status)` для `9719f91b-1c1f-4f22-a04d-457c410e9ff9`, соблюдая интервал 30–60 секунд между успешными проверками. При `next_action=wait` не вызывать `book_pages`, `stage`, `validate` или `finalize`.
- После получения структурированного ответа использовать только его authoritative `next_action` и cursor. Отдельно подтверждать TEXT и SEM для каждой страницы; при SEM backlog или `continue_pages` дочитывать только реально выданные страницы.
- Перед finalize проверить physical EOF/tail, исходный archive/receipt, завершённое source research и `semantic_pending_pages=0`. Успех — исключительно `state=finalized / next_action=done`.
- Не связывать этот ingestion с общим startup ref без собственного receipt и не выводить root cause из повторяемого `Target warming` или внутренних ошибок MCP.


#### 17.16.3. Repeated status transport failures after persistent wait

- После первоначальной записи 17.16.1 exact `book_ingest(status)` для `0235596b-b798-4f0c-ba95-77cf33f0526d` ещё один раз вернул прежний `processing / Target warming / next_action=wait`. Последующие вызовы того же read-only status несколько раз завершились `The tool failed internally`; один промежуточный exact status между ошибками снова подтвердил прежний wait. Эти внутренние ошибки не являются authoritative state transitions.
- Повторные `startup_status` для того же reference также вернули внутреннюю ошибку инструмента после структурированных `pending / runtime_termination_pending` ответов. Статус `ready` не наблюдался.
- Последнее успешно прочитанное состояние ingestion остаётся `processing / Target warming / next_action=wait`; последняя попытка status завершилась внутренней ошибкой, поэтому более свежего authoritative состояния нет. `book_pages` и `stage` не вызывались; не было ни TEXT/SEM применений, ни source archive receipt, ни подтверждения EOF, ни finalize.
- Не подменять отсутствие последнего ответа оценкой состояния. Продолжение возможно только через exact `book_ingest(status)` того же ingestion после восстановления инструмента; до authoritative `continue_pages` не читать страницы и не создавать другой ingestion.


### 17.18. Янтарный берег — ingestion blocked by target warming — 2026-12-25

**Источник:** *Янтарный берег* (название передано владельцем; библиографические поля оригинала отдельно не сверены).  
**document_id:** `25134538-4c76-4215-9352-b78333e68bf5`  
**ingestion_id:** `00b2177d-eed0-43b6-8c3a-d977c9bdf966`

#### 17.18.1. Подтверждённые наблюдения

- Первичный `book_ingest(command=status)` для exact ingestion вернул `state=processing`, сообщение `Target warming; resume book_ingest(status)`, `next_cursor=null`, `next_action=wait`, `tail_refs=[]`, `warnings=[]`, `indexing=null`, `source_archive_status=null`.
- Повторная структурированная проверка того же exact ingestion после выдержанного интервала вновь вернула те же значения. Это подтверждает повторяемое ожидание target на момент двух ответов, но не устанавливает причину или конкретную подсистему.
- В этой сессии `book_pages`, `stage`, `validate` и `finalize` не вызывались: пока `next_action=wait`, страницы не запрашивались и новые TEXT/SEM применения не подтверждены. Данные о возможных ранее принятых страницах и `semantic_pending_pages` этими ответами не раскрыты и остаются неизвестными.
- `source_archive_status=null` не доказывает потерю или повреждение оригинала. EOF/хвост, полный archive/page receipt, завершённое source research, нулевой SEM backlog и `state=finalized / next_action=done` не подтверждены. Новый ingestion не создавался; Slack не использовался.

#### 17.18.2. Безопасное продолжение

- Продолжать только exact `book_ingest(status)` для `00b2177d-eed0-43b6-8c3a-d977c9bdf966` с интервалом 30–60 секунд между проверками. При `next_action=wait` не вызывать `book_pages`, `stage`, `validate` или `finalize`.
- После получения authoritative action/cursor работать только с реально выданными renderer страницами; для каждой принятой страницы отдельно подтверждать TEXT и SEM. Не переотправлять уже принятые страницы.
- Перед finalize проверить physical EOF/tail, исходный archive/receipt, source research и `semantic_pending_pages=0`. Успех — исключительно `state=finalized / next_action=done`.
- Не связывать этот ingestion с общим startup reference и не выводить root cause из одного повторяемого `Target warming`.


### 17.18. Liv-, Esth- und Curländisches Urkundenbuch. Band 12 (1910) — target warming — 2026-12-25

**Источник:** *Liv-, Esth- und Curländisches Urkundenbuch. Band 12 (1910)* (название из запроса; библиографию оригинала необходимо подтвердить по титульному листу и импринту).  
**document_id:** `0ea96814-698b-4bfe-98ff-e22232e9542c`  
**ingestion_id:** `ec608610-de22-417c-baec-0cdbe6290454`

#### 17.18.1. Подтверждённые наблюдения

- Первый точный `book_ingest(command=status)` по этому ingestion вернул `state=processing`, `message=Target warming; resume book_ingest(status)`, `next_cursor=null`, `next_action=wait`, `tail_refs=[]`, `warnings=[]`, `indexing=null`, `source_archive_status=null`.
- Повторная структурированная проверка того же ingestion вернула те же значения. Третий вызов status завершился `The tool failed internally` без структурированного ответа; это не является переходом состояния и не подтверждает readiness.
- В этой сессии `book_pages`, `stage`, `validate` и `finalize` не вызывались; новых страниц не выдавали и новые TEXT/SEM применения не выполняли. Состояние ранее принятых страниц и точное значение `semantic_pending_pages` остаются неизвестными — их нельзя выводить из пустых `knowledge_extraction` / `story_extraction`.
- `source_archive_status=null` и `indexing=null` не доказывают отсутствие исходного файла или потерю архива; полный original/page receipt и SEM backlog пока не подтверждены.
- Внешняя библиографическая сверка: BHK перечисляет Band 12 как 1460–1471, bearbeitet von August von Bulmerincq, Riga–Moskau 1910 (https://www.balt-hiko.de/publikationen/livlaendisches-urkundenbuch-bhk/). Каталог Biblioteka Kórnicka PAN даёт развёрнутое описание Abt. 1, Bd. 12, 1460–1472, называет Philipp Schwartz и August von Bulmerincq, издателя J. Deubner, Riga/Moskau, 1910 и языки немецкий, латинский и русский (https://platforma.bk.pan.pl/pl/search_results/1030994). Диапазон лет и формулировка ответственности в этих внешних записях расходятся; окончательные поля регистрации следует брать с фактически выданного титульного листа/импринта, не сглаживая расхождение догадкой.
- Физический EOF/хвост, полный архив/receipt, завершённое source research в RKB, нулевой SEM backlog и `state=finalized / next_action=done` не установлены. Новый ingestion не создавался; Slack не использовался.

#### 17.18.2. Безопасное продолжение

- Продолжать только точный `book_ingest(status)` для `ec608610-de22-417c-baec-0cdbe6290454`, соблюдая интервал 30–60 секунд между успешными структурированными проверками. При `next_action=wait` не вызывать `book_pages`, `stage`, `validate` или `finalize`.
- Не связывать этот ingestion с общим startup reference без receipt, возвращённого именно для него; повторный `The tool failed internally` не заменяет authoritative status.
- После выхода из wait использовать тот же ingestion и только выданные RKB cursor/action и страницы; отдельно подтверждать TEXT и SEM для каждой реально прочитанной страницы.
- Перед finalize проверить физический EOF/хвост, полный исходный archive/page receipt, source research и `semantic_pending_pages=0`. Успех — исключительно `state=finalized / next_action=done`.


#### 17.14.2. Shared runtime provider changed to v476, still not read-ready — 2026-12-25

- A later `startup_status` call for the exact shared reference `rkb:startup:v1:5b0359ba-cf9a-4fa6-b729-688781e680f4` returned `pending / target_warming`, `eta_seconds=1320` (~22 minutes, explicitly an estimate based on prior successful launches), notebook `status=starting`, `launch_state=dispatched`, `provider_version=476`, `connection_generation=0`, `heartbeat_age_seconds=37.844`, `read_ready=false`, `reason=notebook_not_ready`.
- An immediate second startup_status call in the same turn failed internally. The new provider version and starting state are observations only; they do not prove this ingestion has recovered or that the shared startup ref is the causal owner of its wait.
- No import page was staged or cursor advanced in response to this runtime observation. Continue with the same startup reference and the exact ingestion's authoritative status after the normal wait interval; proceed only when the ingestion itself returns a usable `continue_pages`/cursor.

### 17.19. Рождённая победой. Имена в истории края (2011) — ingestion blocked by target warming — 2026-12-25

**Источник:** *Рождённая победой. Имена в истории края (2011)* (название и год переданы владельцем; библиографические поля оригинала отдельно не сверены).  
**document_id:** `f4381970-c233-46da-a074-131ce76848d3`  
**ingestion_id:** `36af76a8-40db-4e84-9ad5-0531f8e2658f`  
**Telegram original:** https://t.me/c/4368830579/2/549  
**Task Launcher job:** `1e17bc16-dc32-4618-b8e2-60f799b3d080`

#### 17.19.1. Подтверждённые наблюдения

- Первым действием для exact ingestion был вызван `book_ingest(command=status)`. Структурированный ответ: `state=processing`, `message=Target warming; resume book_ingest(status)`, `next_cursor=null`, `next_action=wait`, `tail_refs=[]`, `warnings=[]`, `indexing=null`, `source_archive_status=null`.
- Несколько последующих вызовов того же read-only `book_ingest(status)` завершились внутренней ошибкой MCP без структурированного ответа. Между этими ошибками как минимум один вызов снова успешно вернул те же `processing / Target warming / next_cursor=null / next_action=wait` значения. Внутренние ошибки не являются authoritative state transitions и не подтверждают смену состояния.
- Отдельное чтение профиля RKB подтвердило подключённый сервис `regional_knowledge`, но для этого ingestion не был выдан собственный `startup_ref`. Не связывать его состояние с ранее известным общим startup reference без точного receipt.
- При `next_action=wait` в этой сессии не вызывались `book_pages`, `stage`, `validate` или `finalize`. Новые физические страницы не читались и не принимались; новые TEXT/SEM receipts этой сессии отсутствуют. Предшествующая история принятых страниц и `semantic_pending_pages` не раскрыта этими status-ответами и остаётся неизвестной.
- `source_archive_status=null` не доказывает потерю или повреждение оригинала. EOF/хвост, полный archive/page receipt, завершённое source research, нулевой SEM backlog и `state=finalized / next_action=done` не подтверждены.
- Новый ingestion не создавался; Slack не использовался. Task Launcher для этой работы зарегистрирован как `started`, затем `progress`; завершение не заявлено.

#### 17.19.2. Безопасное продолжение

- Продолжать только exact `book_ingest(status)` для `36af76a8-40db-4e84-9ad5-0531f8e2658f`, соблюдая интервал 30–60 секунд между структурированными проверками. При `next_action=wait` не вызывать `book_pages`, `stage`, `validate` или `finalize`.
- После получения authoritative action/cursor работать только с реально выданными renderer страницами; для каждой принятой страницы отдельно подтверждать TEXT и SEM. Не переотправлять уже принятые страницы и не создавать новый ingestion.
- Перед finalize проверить physical EOF/tail, исходный archive/receipt, source research и `semantic_pending_pages=0`. Успех — исключительно `state=finalized / next_action=done`.
- Повторяемый `Target warming` подтверждает недоступность target на момент этих наблюдений, но не устанавливает причину внутри renderer, BGE, PostgreSQL, controller/broker, transport, archive или Dataset persistence. Не выводить root cause из внутренних ошибок MCP.


#### 17.18.3. Further exact status calls returned internal errors

- После записи 17.18.1 выполнены ещё два вызова `book_ingest(command=status)` с тем же точным ingestion_id `ec608610-de22-417c-baec-0cdbe6290454`. Оба завершились `The tool failed internally`, без структурированного RKB ответа.
- Последний положительный authoritative state остаётся второй структурированный ответ: `processing / Target warming / next_cursor=null / next_action=wait`. Новые ошибки инструмента не подтверждают ни readiness, ни изменение ingestion state.
- `book_pages`, `stage`, `validate` и `finalize` по-прежнему не вызывались; не создавать другой ingestion и не обходить ожидание через общий startup ref.


#### 17.18.4. Subsequent structured status still reports target warming

- После трёх внутренних ошибок status очередная успешная точная проверка ingestion `ec608610-de22-417c-baec-0cdbe6290454` снова вернула `processing / Target warming / next_cursor=null / next_action=wait`, `tail_refs=[]`, `indexing=null`, `source_archive_status=null`.
- Это обновляет последний authoritative ответ, но не меняет блокирующее действие: cursor отсутствует, чтение/staging/finalize не разрешены. Статус архивного receipt и SEM backlog остаётся неизвестным.


#### 17.18.5. Latest status remains processing and wait

- Ещё одна точная проверка `book_ingest(command=status)` для `ec608610-de22-417c-baec-0cdbe6290454` снова вернула `state=processing`, `message=Target warming; resume book_ingest(status)`, `next_cursor=null`, `next_action=wait`, `tail_refs=[]`, `warnings=[]`, `indexing=null`, `source_archive_status=null`.
- Следовательно, на последней проверке target всё ещё не выдаёт разрешённое действие для продолжения страниц. Это не доказывает потерю оригинала или root cause; новые `book_pages`, `stage`, `validate` и `finalize` не запускались.


### 17.20. Heimatkunde von Königsberg — ingestion blocked by target warming — 2026-12-25

**Источник:** *Heimatkunde von Königsberg i. Pr.* (издание подтверждается внешней карточкой РГБ; точная титульная форма должна быть сверена с изображением RKB).  
**document_id:** `7aead406-feb5-4813-86a6-3382cda99d36`  
**ingestion_id:** `7c718f03-75c0-4b44-ac29-4918ded1b349`  
**Task Launcher job:** `740ef09b-ba06-4d90-a97f-ad935b111775`

#### 17.20.1. Подтверждённые наблюдения

- Первым действием для exact ingestion вызван `book_ingest(command=status)`. Получен структурированный ответ: `state=processing`, `message=Target warming; resume book_ingest(status)`, `next_cursor=null`, `next_action=wait`, `tail_refs=[]`, `warnings=[]`, `indexing=null`, `source_archive_status=null`.
- Две последующие точные проверки того же ingestion также вернули `processing / Target warming / next_cursor=null / next_action=wait` без изменения остальных перечисленных полей. Это подтверждает повторяемое ожидание target по трём структурированным ответам, но не устанавливает причину внутри renderer, BGE, PostgreSQL, controller/broker, transport, archive или Dataset persistence.
- При `next_action=wait` в этой сессии не вызывались `book_pages`, `stage`, `validate` или `finalize`. Новые страницы не выдавались; TEXT/SEM применения этой сессии не подтверждены. История принятых до неё страниц и фактический `semantic_pending_pages` остаются неизвестными; пустые `knowledge_extraction` / `story_extraction` не означают нулевой backlog.
- `source_archive_status=null` не доказывает потерю или повреждение оригинала. EOF/хвост, полный archive/page receipt, завершённое source research, нулевой SEM backlog и `state=finalized / next_action=done` не подтверждены. Новый ingestion не создавался; Slack не использовался.
- Внешняя библиографическая сверка по карточке РГБ: Richard Armstedt и Richard Fischer, *Heimatkunde von Königsberg i. Pr.: mit Abschnitten aus der Bürgerkunde, 31 Abbildungen und 2 Kartenskizzen*, Kommissionsverlag von Wilhelm Koch, Königsberg, 1895, 306 с., немецкий язык (https://search.rsl.ru/ru/record/01004446757). Титульная OCR-копия подтверждает те же выходные данные, но регистрационные поля RKB следует сверить с фактически выданной страницей оригинала.

#### 17.20.2. Безопасное продолжение

- Продолжать только exact `book_ingest(status)` для `7c718f03-75c0-4b44-ac29-4918ded1b349`, соблюдая интервал 30–60 секунд между структурированными проверками. При `next_action=wait` не вызывать `book_pages`, `stage`, `validate` или `finalize`.
- Не связывать этот ingestion с общим startup reference без receipt, возвращённого именно для него; повторяемый `Target warming` не устанавливает root cause.
- После получения authoritative action/cursor работать только с реально выданными renderer страницами; для каждой принятой страницы отдельно подтверждать TEXT и SEM. Не переотправлять уже принятые страницы и не создавать другой ingestion.
- Перед finalize проверить physical EOF/tail, исходный archive/page receipt, source research и `semantic_pending_pages=0`. Успех — исключительно `state=finalized / next_action=done`.


#### 17.20.3. Repeated status remains wait

- Четвёртая и пятая структурированные проверки `book_ingest(command=status)` exact ingestion `7c718f03-75c0-4b44-ac29-4918ded1b349` снова вернули `processing / Target warming / next_cursor=null / next_action=wait`, `tail_refs=[]`, `indexing=null`, `source_archive_status=null`. Успешные ответы подтверждают только текущее ожидание target; более ранние неизвестные состояния страниц и SEM backlog не раскрыты.
- Ни `book_pages`, ни `stage`, `validate` или `finalize` не выполнялись. Следующее действие остаётся exact `book_ingest(status)` после нормального интервала; не связывать ingestion с чужим startup reference и не обходить ожидание.


#### 17.18.3. Repeated wait and one transient status transport failure

- После первоначальной записи выше были получены ещё четыре успешных структурированных ответа exact `book_ingest(status)`; все вернули `processing / Target warming / next_cursor=null / next_action=wait / tail_refs=[] / indexing=null / source_archive_status=null`. Таким образом, в этой сессии имеется пять успешных одинаковых status-наблюдений.
- Между ними один вызов exact status завершился `The tool failed internally`. Он не содержит authoritative состояния и не трактуется ни как готовность, ни как изменение ingestion.
- После этих проверок новые страницы всё ещё не выдавались; `book_pages`, `stage`, `validate` и `finalize` не вызывались. Никаких принятых TEXT/SEM или нулевого SEM backlog эта сессия не подтверждает.


#### 17.20.4. Sixth and seventh checks still return wait

- Шестая и седьмая успешные структурированные проверки `book_ingest(command=status)` exact ingestion `7c718f03-75c0-4b44-ac29-4918ded1b349` вновь вернули `state=processing`, `message=Target warming; resume book_ingest(status)`, `next_cursor=null`, `next_action=wait`; остальные сигналы остались `tail_refs=[]`, `warnings=[]`, `indexing=null`, `source_archive_status=null`.
- Суммарно в этой сессии получено семь структурированных status-ответов с одинаковым wait. Никаких page/stage/validate/finalize вызовов не было. Это подтверждает длительную недоступность target в рамках наблюдаемого окна, но не устанавливает причину или SEM backlog ранее принятых страниц.
- Работа по данному окну остановлена на инфраструктурном блокере; возобновление — только после восстановления target и следующего exact `book_ingest(status)`. Не запускать новый ingestion и не обходить `next_action=wait`.


#### 17.20.5. Eighth check

- Восьмая точная проверка ingestion `7c718f03-75c0-4b44-ac29-4918ded1b349` снова вернула `processing / Target warming / next_cursor=null / next_action=wait`, `tail_refs=[]`, `indexing=null`, `source_archive_status=null`. Наиболее позднее authoritative состояние в этом окне не изменилось.
- В сумме зафиксировано восемь структурированных status-ответов с одинаковым ожиданием. Не читать страницы, не отправлять stage, не валидировать и не финализировать, пока RKB не выдаст другое authoritative действие.

#### 17.19.3. Дополнительные exact status-проверки — 2026-12-25

- После записи 17.19.1 выполнены три дополнительные успешные проверки `book_ingest(status)` для того же ingestion с выдержанными интервалами не менее 30 секунд. Все три снова вернули `state=processing`, `message=Target warming; resume book_ingest(status)`, `next_cursor=null`, `next_action=wait`, `tail_refs=[]`, `warnings=[]`, `indexing=null`, `source_archive_status=null`.
- Между этими успешными ответами один дополнительный вызов status завершился внутренней ошибкой MCP без структурированного ответа. Эта ошибка не меняет последний авторитетный статус.
- Значит, последнее подтверждённое состояние остаётся `processing / Target warming / wait`. Пока оно не сменилось, `book_pages`, `stage`, `validate` и `finalize` не выполнялись. Импорт книги всё ещё не завершён; EOF/archive proof, SEM backlog=0 и `finalized / done` не подтверждены.


#### 17.18.4. Three further exact status checks remain on wait

- После записи 17.18.3 проведены ещё три exact `book_ingest(status)` для того же ingestion с выдержанными интервалами. Все три ответа снова вернули `processing / Target warming / next_cursor=null / next_action=wait / tail_refs=[] / indexing=null / source_archive_status=null`.
- Итого в текущей сессии восемь успешных структурированных status-ответов одного состояния и одна промежуточная внутренняя ошибка инструмента. Готовность target не наблюдалась.
- До появления authoritative `continue_pages` не выполнялись чтение страниц, stage, validate или finalize. Физические EOF/tail, archive receipt, source research completion, SEM backlog и finalized state остаются неподтверждёнными.


## 18. Повторный цикл BGE: долгий restore → незавершённый checkpoint → следующий запуск — 2026-12-26

Этот раздел дополняет §§3–7 и 16–17. Он не заменяет более ранние наблюдения #472–#475: запуск #480 и #481 нужно оценивать как продолжение той же декабрьской деградации, а не как два независимых новых инцидента. Все elapsed значения ниже относятся к конкретному Kaggle run и не суммируются между запусками.

### 18.1. Текущий пользовательский симптом

- На пользовательском снимке Kaggle UI: rkb-bge-m3-cpu version #481 Failed, следующая version #482 Queued; отдельно rkb-vk-comments-monitor version #31 Successful примерно за час до снимка.
- Это подтверждает повторяемый цикл writer notebook и показывает, что в тот же период другой Kaggle notebook смог завершиться. Это аргумент против общей полной недоступности Kaggle, но не проверка доступа к тому же private Dataset, тому же runtime или BGE source path.
- Контроллерное наблюдение для #481: run_id edbf6044-ef37-4b7a-8fb6-d228074f32a1; для #482 в журнале фигурирует run_id d339932b-303a-4a75-ac42-42506f320bad. Не приписывать #482 результат #481: в пользовательском снимке #482 только Queued.
- Непосредственная продуктовая проблема — после нескольких многочасовых циклов нет доказанного продвижения latest verified Dataset checkpoint. Сам факт, что capture или upload-команда получила быстрый ACK, не является сохранением.

### 18.2. Сквозная временная шкала: предыдущие и текущие запуски

**Предыдущая линия #473–#475 (см. §§3 и 16):**
- #473 (39bdb595-4705-4dc5-960c-e57586ad1173) имел около 457 секунд standby до activation и ещё 456.3 секунды от завершения model/tokenizer до запуска PostgreSQL process. Затем recovery/replay продолжался; позднее RKB действительно обслужил hybrid search. Это доказывает, что долгий запуск предшествовал #480/#481, а не возник впервые в последнем логе.
- #474 был parked writer successor за #473; его длительное ожидание activation и provider RUNNING не означали, что он уже обслуживал запросы. #475 также не следует смешивать с active writer. Эти старые случаи уже разобраны в §16; не начинать их расследование с нуля.

**Kaggle #480 — run_id b2f353cb-bf65-4853-862d-386d13886350:**
- Notebook log: запуск около 2026-12-26 08:35 UTC; elapsed около 11,963 секунд в последнем прочитанном фрагменте.
- Native PostgreSQL начал принимать connections примерно на elapsed 444.5 s. После этого recovery ожидала готовности RKB до elapsed 5,272.6 s; итоговая RKB readiness наблюдалась примерно на elapsed 5,283.5 s. Это не «быстрый старт после PG ready».
- В replay было **3,196** завершённых native_recovery_phase_complete phase=apply; суммарное время apply **4,273.266 s** (71m13s), median 0.097 s, mean 1.337 s, p95 7.944 s, max 25.665 s. Время apply — сумма длительностей операций; это не равнозначно wall-clock всего запуска.
- Capture начался только около elapsed 5,310.7 s, уже после RKB readiness. capture_upload вернул ACK примерно за 0.34 s; далее шёл snapshot_status polling. В сохранённом фрагменте нет доказанного dataset_verify, exact Dataset version READY, pointer promotion или dataset_checkpoint_verified перед последующим WSS close примерно на elapsed 5,755.9 s.
- Следствие: даже если capture был начат, этот checkpoint не мог сократить replay в самом #480; он мог бы помочь только следующему запуску при полном успешном publish/verify/promote. Outcome публикации #480 в доступном фрагменте остаётся UNKNOWN; не утверждать его Failed или Saved без terminal receipt.

**Kaggle #481 — run_id edbf6044-ef37-4b7a-8fb6-d228074f32a1:**
- Run начался около 2026-12-26 11:58:47 UTC. Download PG archive завершился около elapsed 233.5 s, 70.463 s transfer, с digest_verified=true; размер архива **8,666,624,000 bytes**. PostgreSQL ready наблюдалась около elapsed 357.8 s; prepare overall около 194.8 s.
- В первых 531.3 s было 136 завершённых apply с суммарной длительностью 124.214 s; это только ранний срез, а не итог всего replay.
- В диапазоне примерно elapsed 5,736–6,380 s notebook неоднократно выдавал native_read_failed read_type=SOURCE_GRAPH_READ error_class=TimeoutError reason=deadline_exceeded. Одновременно psycopg сообщал another command is already in progress, rollback errors и discard AsyncConnection [BAD]. Это свидетельствует о сбоях/таймаутах read path и занятых/испорченных соединениях; первопричина пока не локализована.
- capture_upload phase началась около elapsed 5,778.7 s и завершилась около 5,780.2 s (**1.475 s**). Это подтверждает обработку команды запуска capture upload через WSS, но **не** доказывает, что фоновый PUT отправил все bytes, что storage подтвердил upload receipt, что Kaggle создал Dataset version, что версия стала READY, что архив был прочитан назад или что указатель был promoted.
- В notebook output затем продолжались snapshot_status polls и read failures. WSS переподключался; позднее наблюдались поколения соединения 2 и 3. На elapsed около 6,913.7 s сервер закрыл соединение с code **4403**, после чего worker завершился с BgeChannelStopped: server revoked worker authority.
- Контроллер зафиксировал истечение lease для #481 при heartbeat_age_s=121.110 и useful_age_s=125.019; run age около 7,122.1 s, runtime age около 1,445.5 s. Затем owner был удержан с причиной terminal_receipt_missing; позднее exact provider terminal outcome стал ERROR. Следующий #482 был поставлен в QUEUED.
- Worker heartbeat по текущему коду планируется примерно каждые 20 секунд, контроллерный lease — 120 секунд. Следовательно, 121-секундная задержка heartbeat — непосредственная причина local expiry/отзыва authority, но сама по себе не объясняет, почему не проходили около шести heartbeat-интервалов. Нужно различить worker event-loop stall, канал/relay delay, server-side frame processing и contention вокруг recovery/read requests.

### 18.3. Общая картина и границы доказательства

**Подтверждено:**
- Долгая startup/recovery проблема существует минимум с #473 и продолжилась в #480/#481.
- #480 потратил более 71 минуты суммарно на 3,196 apply; RKB readiness наступила намного позже PostgreSQL socket-ready.
- В #480 capture начался после readiness; короткий capture_upload ACK и snapshot_status polls не доказывают publication.
- В #481 PG archive был скачан и digest-verified; позже массово таймаутились SOURCE_GRAPH_READ, psycopg connection lifecycle выдавал another command is already in progress, а WSS authority была отозвана после heartbeat lease expiry.
- Для #481 доступный notebook excerpt не показывает успешную полную цепочку Dataset publish → READY → readback verify → pointer promote. Поэтому считать #481 сохранённым нельзя.
- После #481 controller не увидел terminal receipt в момент local expiry и удержал provider owner; это safety fence, а не доказательство, что compute уже остановился.

**Пока UNKNOWN:**
- Frozen target.json для #480/#481/#482: точная Dataset version, base_sequence, manifest SHA, archive SHA; используют ли #480 и #481 одну и ту же базу, и действительно ли #482 повторно использует тот же stale checkpoint.
- Последнее содержимое rkb_dataset_recovery_store.latest_json, rkb_dataset_seed, provider version history и точные operation IDs: был ли для #480 какой-либо успешный upload/publish, есть ли версия между 1188 и #481, была ли последняя promotion.
- Фактический результат фонового upload для #480/#481: ticket issue, байты PUT, HTTP/storage receipt, object generation, Dataset token reserve, Dataset version submission, READY и exact file metadata.
- На каком слое пропадали heartbeat в #481: Kaggle worker scheduler/event loop, WSS transport, controller relay, broker/queue processing или storage/IO backpressure.
- В SOURCE_GRAPH_READ: shared connection используется конкурентно, cancellation возвращает ещё занятое соединение в pool, или запросы реально блокируются на PG. another command is already in progress — симптом, не доказательство конкретного варианта.
- Есть ли причинная связь между новым кодом release 9f879… и регрессией. Совпадение по времени и наличие изменений за последние сутки делают его кандидатом, но ещё не root cause.

### 18.4. Изменения за сутки, заслуживающие точечной проверки

- Production release SHA **9f879963396b2f069ecbda1695d3c42351283f26** был развернут 2026-12-25 (см. §16); и #480, и #481 стартовали уже после этого release. Следовательно, оба запуска проверяли одну и ту же новую production baseline, а не до-/после-патчевую пару.
- В release изменились controller/worker standby и role maintenance, provider-owner retention до exact terminal receipt, queue retry handling, Dataset snapshot ticket lifetime (600 → bounded 900 s), native snapshot restore/recovery paths и их worker diagnostics. Это набор кандидатов; не приписывать весь эффект одной строке и не откатывать release вслепую.
- Текущий production source SHA остаётся release 9f879…; проверенный здесь диагностический branch commit **b92e3556427f6f96f24cb1dce565bb7520659381** не является production deployment. Он добавляет существующему checkpoint path события для ticket issue, transfer progress/completion/failure, status polling, Dataset publication/reconciliation, archive readback и pointer promotion. Четыре затронутых тестовых модуля прошли локально (exit 0), но Kaggle live round-trip не запускался; live acceptance отсутствует.
- В текущем diagnostic branch дополнительно не закрыта instrumentation gap для server-side heartbeat receive/ack и SOURCE_GRAPH_READ connection lease/cancellation. Поэтому один только merge текущего upload logging не ответит на все причины #481.
- В версии Dataset 1188, которую пользователь ранее показал, journal-control.json был около **1.77 GB**, а PG archive около **8.67 GB**. Production code собирает journal-control целиком в BytesIO и readback также буферизует его целиком. Это реальный риск памяти/времени на publish/readback, но нет измерения heap/RSS или доказанного OOM на #480/#481. Это не повод городить тестовую матрицу размеров; сначала измерить один живой publish path.

### 18.5. Рабочий круг гипотез: что подтверждать/опровергать

| ID | Гипотеза | Текущая оценка | Различающее доказательство |
|---|---|---|---|
| H1 | Capture/upload не доходит до полноценного Dataset publish/verify/promote | Высокая: ACK есть, конечных receipts нет в извлечённых фрагментах | Один operation_id связать: ticket → bytes sent/receipt → Dataset version → READY/files → readback SHA → pointer CAS → dataset_checkpoint_verified |
| H2 | SOURCE_GRAPH_READ конкурентно использует или преждевременно возвращает psycopg AsyncConnection | Средняя: повторяемые timeout + another command is already in progress + BAD connections | Read-only review acquire/release/cancellation пути и узкий regression test с параллельными timeout/cancel на том же pool; проверить отсутствие reuse до завершения command/rollback |
| H3 | Heartbeat теряется из-за блокировки event loop/канала либо задержки server frame processing | Средняя как объяснение lease expiry, root cause UNKNOWN | Для одного run_id сопоставить worker heartbeat send, WSS receive, controller dispatch/ack, queue update и monotonic gap; добавить только отсутствующие точки в существующую цепочку |
| H4 | Новые запуски закреплены за старым frozen Dataset target и повторяют большой apply tail | Средняя/высокая как объяснение повторного replay; точный pin UNKNOWN | Сравнить target.json #480/#481/#482 и verified latest_json по dataset ref/version, base_sequence и archive/manifest SHA |
| H5 | Изменения release 9f879… создали регрессию в writer ownership/heartbeat/transfer | Кандидат по времени; причинность не установлена | Сравнить только изменённые call paths release vs parent c593… и сопоставить с точными event timestamps #480/#481; затем один минимальный rollback/patch test, не полный revert |
| H6 | Большой monolithic journal-control payload тормозит/ломает publication | Средняя/низкая: размер 1.77 GB и BytesIO path известны, live RSS/outcome нет | Для одного capture измерить export bytes/hash/time/RSS и контрольный PUT/readback outcome; без искусственной матрицы размеров |

### 18.6. Действия до следующего blind restart

1. **Остановить анализ "с нуля" и сверить точные frozen inputs.** Read-only для #480/#481/#482: target.json, очередь, seed/recovery-store latest pointer, provider history. Вернуть только ref/version/base_sequence/manifest+archive SHA/operation IDs и outcome для каждого этапа. Не менять owner pointers, queue или Dataset.
2. **Для текущего #482 сначала установить actual provider state/output** через штатный owner-authorized kaggle_RKB путь и exact run identity. QUEUED не доказывает, что session стартовала; не делать второй submit/cancel/stop, пока outcome UNKNOWN.
3. **Выполнить один независимый peer review** release 9f879… vs parent c593…: проверить H2/H3/H5, найти контрпример гипотезе «потерялся heartbeat из-за read pool» и отдельно проверить, что owner fencing не даёт безопасно запускать дубликат до terminal receipt. Reviewer read-only: никаких Kaggle calls, deploy, source writes и import/PG mutations.
4. **До следующего запуска закрыть наблюдаемость в существующем пути, не добавляя новую инфраструктуру:** использовать/довести diagnostic branch b92… для upload→publish→READY→verify→promote; отдельно добавить минимальные существующие log points для heartbeat send/receive/ack/queue update и acquire/execute/cancel/rollback/return-to-pool для SOURCE_GRAPH_READ. Логи должны включать run_id, operation/request_ref, connection generation, stage и elapsed_ms/queue_delay; без connection strings, ticket URLs, credentials или raw SQL.
5. **Один targeted code review/test по H2.** Не менять connection pool или лимиты на основании симптома. Сначала подтвердить ownership/cancellation bug на source path; тест должен воспроизводить cancellation/timeout и доказывать, что connection не выдаётся другому task до завершения command/rollback.
6. **Один publish/restore round-trip на реальном текущем target** после safe reconciliation: exact исходный PG archive → existing upload/publish path → exact Dataset version READY → readback size+SHA → pointer promotion. Без тестовой матрицы размеров и без BGE inference. Если получится — резервную приватную версию оставить, если такой provider side effect будет согласован с existing publication/retention rules.
7. **Следующий Kaggle run — только один и с полными receipts.** Acceptance: новый verified checkpoint содержит base_sequence выше предыдущего; следующий старт берёт именно его и сокращает apply tail; worker heartbeat не пропадает; RKB READY + реальный search + продолжение импорта подтверждены. До этого общий status остаётся *not recovered*.

### 18.7. Что считать результатом следующего окна

Следующий анализ должен обновить эту же таблицу H1–H6, а не создавать новый список. Каждая гипотеза получает один из статусов confirmed, rejected, weakened, still UNKNOWN с точным evidence ref и run_id. Следующий log должен проверять пробелы, перечисленные в 18.5–18.6; повторный просмотр без новых сигналов не является progress.

**Ограничение этой записи:** исходные длинные notebook stdout не приложены к GitHub; здесь сохранены агрегированные измерения и ключевые строки, переданные владельцем/прочитанные из production. Точные line ranges полного #480/#481 output, full target.json и provider file history должны быть приложены/связаны после безопасного read-only readback. Не выдумывать их и не считать этот summary заменой raw provider receipt.

### 18.8. Новое controller readback: #482 preflight и отложенная ротация main — 2026-12-26 14:16 UTC

Новый bounded journal search по exact run IDs дополнил картину:

- Для #481 (run_id edbf6044-ef37-4b7a-8fb6-d228074f32a1, provider_version=481) controller journal теперь содержит bge_provider_session_terminal phase=ERROR с exact provider terminal contract. Это уже не UNKNOWN provider outcome: Kaggle/controller terminal proof зафиксирован. Ранее bge_run_expired/terminal_receipt_missing относились к более раннему моменту — тогда provider ещё наблюдался RUNNING. Затем exact terminal ERROR был получен и сохранён.
- Для #482 (run_id d339932b-303a-4a75-ac42-42506f320bad, provider_version=482) журнал повторно показывает phase=QUEUED; в той же последовательности есть bge_dispatched и bge_dataset_preflight ready=true, dataset_count=2, file_count=4. Это подтверждает, что controller отправил provider submission и прошёл metadata preflight. Это не означает WSS attach, worker activation, PG restore, READY или checkpoint save.
- #481 и #482 оба сопровождались main_rotation state=deferred error_type=RuntimeError. В deployed controller (scripts/production/bge_kaggle_controller.py) refresh_main_for_rotation() вызывается на существующей pre-launch границе, если активный release marker отличается от origin/main. Функция в scripts/production/deploy_story_registry.py ловит исключение и журналирует только тип; текст безопасно не раскрывается. Поэтому точная причина defer остаётся UNKNOWN.
- Важный контрфакт для H5/H4: GitHub compare deployed release 9f879963396b2f069ecbda1695d3c42351283f26 → наблюдавшийся origin/main=3094559c08d260266079f854112a73fc498547aa показал 61 commit, но единственный changed path — incident markdown docs/incidents/rkb-bge-startup-stall-20261225.md (775 additions / 5 deletions в compare). Значит между этим release и main на момент проверки не было source-code diff; одна только запись incident могла инициировать попытку release rotation, хотя code tree оставался прежним. Это ослабляет версию, что непосредственно перед #481/#482 main содержал новый source-code/compiler regression.
- В коде refresh_main_for_rotation() после materialize вызывает compiler_checkpoint_preflight(source). Этот preflight сравнивает materializer_fingerprint() текущего и кандидатного release. Только если fingerprints отличаются и latest_json/checkpoint_json.base_sequence < accepted_sequence, выполняется compatibility fallback packet_runtime_accepts(...); если он false, функция бросает RuntimeError("compiler changed: wait for the accepted prefix checkpoint before rollout"). Но поскольку GitHub compare показывает только doc-only change, конкретно для пары release→main эти compiler-fingerprint ветки должны совпасть при условии, что production checkout/working tree соответствует проверенным Git objects. Не утверждать, что именно checkpoint lag вызвал main_rotation deferred: controller пишет только error_type, а это source-level code path пока не сопоставлен с фактическим exception.
- Уровень покрытия журнала bounded: последние примерно 25 минут; coverage_complete=false. Поиск событий checkpoint publication (dataset_checkpoint_verified, target_dataset_checkpoint, dataset_publication_response, snapshot_upload_ticket_failed, dataset_checkpoint_capture, dataset_checkpoint_promote) вернул 0 совпадений только в этом покрытом интервале. Это не доказывает отсутствие таких событий за все 24 часа или в notebook output.

**Следующие exact checks (read-only):**
1. В текущем owner-authorized runtime получить #482 точные session status/output и подтверждение WSS attach; QUEUED/metadata preflight не достаточны. Не submit/stop/cancel и не менять owner fence.
2. Сверить frozen target.json для #480/#481/#482 и rkb_dataset_recovery_store.latest_json / rkb_dataset_seed: dataset ref/version, base_sequence, manifest SHA, archive SHA/size, operation ID. Это решающий тест H4.
3. Для main_rotation получить только безопасный failure reason code/stage, не exception text/config/credentials; проверить, не является ли это просто doc-only release rotation. Не считать его причиной #481/#482, пока не связана с provider attach/target pin.
4. Для H2 проверить source_graph connection acquire/cancellation/transaction rollback/return-to-pool на exact deployed implementation. execute_source_graph_read() использует отдельный async with acquire() lease, asyncio.timeout_at() с максимум 2s, REPEATABLE READ READ ONLY transaction и statement_timeout; целевой pool в TargetRuntime.prepare() настроен min_size=1/max_size=8/max_waiting=8/timeout=2. Вторичное another command is already in progress возникает в rollback cleanup после timeout, но без operation-stage/lease receipts нельзя заключить, что connection был повторно выдан другому запросу. Не менять pool limits или timeout по одному stack trace.


### 18.9. Фактический Dataset upload TTL и почему ACK не измеряет PUT — 2026-12-26

Source readback для deployed release 9f879… установил точную конфигурацию текущего transfer path:

- SnapshotRecoveryConfig.seconds имеет default **900 s** и валидируется в диапазоне 1–900 s.
- В DeferredRecoveryRuntime ticket channel создаётся с timeout_seconds=min(seconds, 600), то есть обычно **600 s** для WSS request/response обмена с контроллером.
- В KaggleRestoreStartup._compose DatasetSnapshotTicketIssuer создаётся с ttl_seconds=self.config.seconds. Следовательно, для штатной Dataset recovery конфигурации ticket lifetime — **900 s** (а не default 600 s конструктора).
- Там же NativeSnapshotTransfer создаётся с timeout_seconds=self.spec.seconds, то есть direct native PUT имеет общий timeout **900 s**.
- Это важно разделять: фаза capture_upload ждёт выдачу билета и стартует background transfer task; после возврата {"status":"started"} она не ждёт завершения PUT. Поэтому 1.475 s в #481 — время обработки команды/старта фоновой операции, не upload duration.
- Для PG archive #481 размером 8,666,624,000 bytes полный PUT за 900 s требует средней скорости не ниже примерно **9,629,582 bytes/s (~9.63 MB/s, ~9.18 MiB/s)**. Это необходимая скорость, а не наблюдавшаяся скорость.
- Между capture_upload start на elapsed около 5,778.7 s и worker exit около 6,914 s прошло около 1,135 s, то есть больше 900 s. В доступном notebook output при этом нет upload byte progress, provider storage receipt, завершённого ticket/blob state или exact Dataset publish/readback. Это делает timeout/expiry возможной веткой H1, но не доказывает её: transfer мог завершиться раньше, а последующее ожидание/потеря authority могло происходить уже на другой стадии.
- Историческая точка #480 ещё слабее: после capture_upload start около 5,559.1 s WSS worker закрылся примерно через 197 s. Из доступных сообщений нельзя определить, успел ли прямой PUT завершить 8.67 GB за этот интервал.
- Изменение release 9f879… в DatasetSnapshotTicketIssuer заменило hard-coded 600 s на bounded ttl_seconds; фактическая wiring передаёт 900 s. Следовательно, этот diff сам по себе увеличил возможное время жизни билета и не является очевидным объяснением регрессии. Но upload остаётся ограниченным 900 s и не имеет deployed byte-progress receipt в #480/#481.

**Минимальный различающий сигнал:** один и тот же operation_ref/run_id с upload ticket issue timestamp/expiry, bytes sent, PUT HTTP status + ETag/GCS generation, transfer elapsed, затем provider Dataset version/READY/files. Diagnostic commit b92… добавляет notebook-side PUT byte progress/completion/failure в существующий путь, но он не был развернут в #480/#481 и не покрывает ещё все server-side ticket/storage receipts. Не увеличивать timeout, пока не увидим реальную скорость и стадию истечения.


### 18.10. WSS heartbeat queue: конкретный source-level bottleneck и минимальный patch — 2026-12-26

Read-only review exact deployed source 9f879963396b2f069ecbda1695d3c42351283f26 уточнил H3 и нашёл лишний database round-trip:

- Worker (scripts/production/bge_wss_transport.py) держит один asyncio.PriorityQueue(maxsize=4) и один writer task для всех outbound WSS frames. heartbeat() вызывает put({'type':'HEARTBEAT', ...}); для heartbeat используется default priority 0. SOURCE_COMMAND_RESULT/RECOVERY_PHASE_RESULT имеют priority 1, но другие control/read/vector frames используют default 0. Отправка сериализована через один await send(frame). Поэтому heartbeat не имеет эксклюзивного control slot; он может ждать за уже поставленными priority-0 frames или текущим websocket send. В #481 нет worker-side timestamps, позволяющих измерить такую задержку.
- Server (src/regional_knowledge/bge_channel.py) принимает HEARTBEAT в socket receiver и ставит его через service_frames.put_nowait(frame) в обычную FIFO asyncio.Queue вместе с RECOVERY_PHASE_RESULT, SNAPSHOT_UPLOAD_INTENT, RKB1_BIND_REQUEST и SOURCE_COMMAND_RESULT. Отдельный receiver(service=True) обрабатывает эти frames последовательно. Перед любым service frame он делает channel_status через asyncio.to_thread; для HEARTBEAT после этого повторно вызывает queue.heartbeat через asyncio.to_thread.
- Production BgeQueue.heartbeat() самостоятельно выполняет _shared_owner, _expire, _authorize(run_id, token), _dispatch_authorize(connection_generation), обновляет heartbeat и lease claim, и возвращает fresh _status. Значит, предварительный channel_status перед heartbeat избыточен: это отдельный SQLite read перед write в том же обработчике. Если service queue/back-end DB занят, этот дополнительный read удлиняет путь, не добавляя новой проверки безопасности.
- Это конкретный механизм, согласующийся с 120s expiry и высокой активностью recovery/read paths, но не доказанный root cause #481: в старом output нет queue depth, service-frame wait или heartbeat send/receive/ACK timestamps. Текущий код worker также может задержать heartbeat до server receive; этот отдельный участок остаётся не измеренным.
- Контрфакт для regressions H5: compare deployed release 9f879… с parent c593… не показывает изменений в src/regional_knowledge/bge_channel.py или scripts/production/bge_wss_transport.py. Значит этот FIFO/service-queue design существовал и до release 9f879; PR #971 — смягчение обнаруженного старого bottleneck, а не доказанный revert/repair конкретного нового diff. Возможная причинность #481 может заключаться в изменившейся нагрузке, SQLite/storage backpressure или другом изменённом компоненте; это остаётся UNKNOWN.

**Минимальный кандидат patch:** draft PR [#971](https://github.com/onedayonemasterpiece/regional-knowledge-base/pull/971), branch chatgpt/rkb-wss-heartbeat-priority-20261226, base main. Он меняет только bge_channel.py + tests/test_bge_channel.py:
1. Существующая per-connection service_frames queue становится PriorityQueue: HEARTBEAT получает приоритет перед recovery/source result/service frames; FIFO сохраняется внутри каждого приоритета.
2. Для HEARTBEAT пропускается отдельный предварительный channel_status; authorization + lease update + fresh provider status берутся из одной queue.heartbeat операции. Fallback на отдельный status есть только для fake/compat queue adapter, который не вернул dict.
3. После ACK пишется безопасный bge_heartbeat_processed с queue wait / heartbeat DB update / ACK send timings.
4. Добавлены tests: priority ordering и ACK provider version берётся из atomic heartbeat return, а не предыдущего status snapshot.

**Safety/limits:** PR не меняет 120s lease, HEARTBEAT_SECONDS=20, terminal receipt/owner fencing, provider submission или STOP semantics. Не прерывает уже выполняющийся server handler и не гарантирует обход зависшего websocket send на worker side. CI Python 3.12/3.13 запущен на точном head; результат пока UNKNOWN. Не merge/deploy до terminal green CI и review. После deploy первый проверочный run должен показать регулярный bge_heartbeat_processed с низким queue_wait_ms и queue_update_ms; если lease снова пропадёт без этих событий, искать проблему до server receive (worker send/event loop/network), а не расширять DB pool/lease вслепую.


### 18.11. Read-only target/pointer reconciliation: подтверждённый разрыв #481 → #482 — 2026-12-26

Из controller state read-only (queue DB opened read-only/immutable; no DB writes) получены следующие значения:

**Latest verified Dataset pointer:**
- ref: `zigomaro/rkb-pg-checkpoints`, version **1188**.
- `base_sequence=66843`.
- PG archive: `pg-f804c16bc7bf6e73e969117f6a64d00fc5e342f502ad704af49d1a3cf20ff3dd.blob`, size **8,666,624,000**, SHA-256 `1e450aa26ae2079f14bbec019fbc297cec895eb718604890f9c5df7cc0bb863e`.
- `base-manifest.json`: size 2,769; SHA-256 `f86aef0cca3d7edac7c7d7959f30ba0ad819e20f32ed83226d17e310f7e21f43`.
- `journal-control.json`: size **1,769,038,278**; SHA-256 `44aca966549d2d17b2a319d089db100696a921ca71a0cc7cc2b730eba4cbfb51`.
- `source-control.json`: size 17,798; SHA-256 `1914b01bff805d13976ef9e0ea23700bf90925b5a57e79eb8de3221f327b8cad`.
- Manifest schema_version 49; PG17.11; pgvector0.8.4; database_generation `rkb-v4-587309a3-a972-4084-89c3-f0f7ef54fe50`.

**#481 runtime readback:**
- Exact run_id `edbf6044-ef37-4b7a-8fb6-d228074f32a1`.
- Runtime proof from the same database_generation reports `applied_seq=projection_seq=70039`; expected base sequence remained 66843.
- Difference from latest verified pointer base: **3,196 accepted sequence steps**. This independently matches the #480 replay count of 3,196 apply operations, although these are from different runs and must not be presented as the same event stream.

**#482 frozen target fragment:**
- Exact run_id `d339932b-303a-4a75-ac42-42506f320bad`.
- Retrieved target metadata reports `min_data_seq=66843`, `schema_version=49`, the same database_generation, writer_generation equal to #482 run ID, PG17.11 and pgvector0.8.4.
- The frozen target fragment therefore starts at the same minimum sequence as current verified pointer v1188, not at #481's observed runtime sequence 70039. This confirms the progress from #481 was not promoted into the latest verified checkpoint before #482 froze its target. #482 is set up to replay the same 3,196-step gap again if it uses the standard accepted-tail recovery path.
- Exact frozen target JSON SHA and the explicit nested `dataset_version` field were not successfully emitted in the bounded output, so do **not** state that #482's target dataset version is definitively 1188 until that single field is read. The identity/base sequence and latest pointer evidence are sufficient to establish the checkpoint-progress gap, but not every target-file field.

**#480/#481 target comparison remains partial:**
- #480 target JSON values and #481 target JSON values were not both fully emitted in the captured bounded task output. Do not claim their dataset ref/version pins are identical until those exact frozen files are read.
- The recovery-store `latest_json` was read successfully, but the subsequent seed-table inspection hit a schema mismatch (`rkb_dataset_seed` has `operation_key`, not a `run_id` column). An attempted broad JSON parse also hit a nullable field and was stopped; no database mutation occurred. Therefore exact mapping of every #480/#481 capture operation to a dataset seed/provider version remains UNKNOWN.
- No new verified pointer above v1188 was found in the rows returned by the latest-pointer read. This statement is scoped to the retrieved current recovery-store row, not a claim about all Kaggle Dataset versions.

**Revised H4:** <span>confirmed for #482 minimum base sequence</span> — #482's frozen target metadata is anchored at sequence66843 while #481 reached70039 in the same database generation, and the verified pointer remained v1188/base66843. This is the concrete reason the cycle can replay the same accepted tail. Exact #482 version pin and #480/#481 frozen version equality remain UNKNOWN.

**Required next action:** repair the checkpoint chain so a completed capture is not considered useful until the direct PUT has a storage receipt, a Dataset version reaches READY with exact files, archive readback hash verifies, and the recovery-store pointer is promoted. The next launch target must then be frozen from that higher base_sequence. The WSS heartbeat PR #971 is a separate liveness mitigation; it cannot by itself advance the Dataset pointer or remove this replay gap.


### 18.12. Диагностическое покрытие полного checkpoint-save path — candidate PR #971

Candidate patch #971 now adds stage evidence to the **existing** save pipeline; it does not change the Saved boundary or any ticket/PUT deadline:

1. **Native PG archive PUT:** local file SHA verification; ticket remaining time and configured timeout; bytes handed to aiohttp payload generator (progress every 32 MiB/30 s); HTTP response; final ETag or GCS generation receipt; sanitized failure. The byte counter is explicitly bytes_streamed, not a claim that the network peer independently confirmed each byte. Successful PUT receipt is the HTTP success plus accepted ETag/GCS generation; the later exact Dataset readback remains a separate proof.
2. **Control-file PUTs:** base-manifest.json, source-control.json, journal-control.json each log ticket issue, expected size/SHA prefix, upload start, streamed bytes/progress (32 MiB/30 s), HTTP status and elapsed time. The signed URL and response body are not logged. HTTP 2xx is intermediate; exact SHA is established by subsequent readback during promotion.
3. **Seed/publication intent:** operation hash, run ID, captured base_sequence, native archive receipt identity, journal-control export bytes/SHA/time, publication file count/total bytes and expected predecessor/version are logged. The queue intent is persisted before Dataset version creation.
4. **Provider publication/reconciliation:** dataset_publication_start/submit/request_ack or unknown response; every read-only reconciliation reports provider current/expected version, READY status, page count, observed/expected file count, exact file metadata comparison, version-stability check and elapsed time. A published/READY version is explicitly labelled as intermediate; latest pointer remains unchanged.
5. **Native readback:** checkpoint version/base/archive identity is logged before dataset_verify, then exact receipt keys and comparison to expected (dataset_ref,dataset_version,base_sequence,archive_sha256,archive_size). Failure is logged separately from publication success.
6. **Pointer promotion:** dataset_checkpoint_promote_start, failure with elapsed time, and dataset_checkpoint_promote_complete pointer_verified=true. The existing subsequent dataset_checkpoint_verified remains the terminal save event after outcome settlement; no success event is emitted merely for capture_upload, GCS PUT ACK or Dataset published.
7. **Heartbeat (separate liveness mitigation):** WSS service queue wait, server processing start, queue lease update time and ACK send time are recorded. Worker-side outbound queue/send delay remains a separate possible source and isn't inferred from the server timestamps.

Focused regression assertions now cover: heartbeat service priority and the atomic queue heartbeat ACK contract; archive PUT event/receipt and signed-URL redaction; control PUT progress in the existing >64 MiB synthetic journal fixture; provider create with lost ACK reconciled without duplicate mutation; checkpoint publication + failed first readback + successful retry + pointer promotion. This is not a file-size test matrix and not a live Kaggle pass.

**Status:** PR #971 is still a draft candidate; current exact head 7caddc6dda9f87f5d68934f8a5cc36c878e03b93 has the Python 3.12/3.13 full-test workflow queued at the last poll. No production deployment and no new Kaggle run have occurred. The current #482 must not be used as evidence for these logs until this exact tested code is deployed to the same stable production notebook bundle. First post-deploy run must show: archive PUT receipt; all three control PUT outcomes; provider READY + exact file listing; archive readback exact receipt; control readback; pointer promotion; and terminal dataset_checkpoint_verified with base_sequence above 66843. The next frozen target must then reference that promoted base. Without pointer promotion, restart will continue to replay from sequence66843 regardless of heartbeat success.


### 18.13. Upload-grant state is not a storage receipt

Read-only queue DB inspection found 1,842 rows in rkb_dataset_blob_upload at the time of the check: 1,841 state=reserved and one state=reserving. Source inspection of DatasetSnapshotTicketIssuer confirms these states describe the ticket grant lifecycle (reservation/issuance), not an independently verified GCS transfer. Do not count them as completed uploads and do not infer 1,841 successful objects from the aggregate.

For the archive, the successful native SnapshotTransfer.upload result contains the provider ETag or GCS generation; this is then used by SnapshotIo to set BlobRef and later must reconcile with the private Dataset version. For control files, _put_control currently checks the HTTPS response status, while the subsequent DatasetRecoveryStore.promote reads back each exact control file and verifies the manifest/control hashes. Therefore the strongest completed-save chain remains: archive storage receipt + control upload responses → Dataset version READY + exact file listing → native archive readback exact receipt → control readbacks and sequence/manifest checks → pointer CAS/promotion. An upload grant, HTTP 2xx alone, or Dataset published state is not terminal Saved proof.


### 18.14. Новый controller readback для #482: provider RUNNING без доказанного attach; transient SQLite BUSY — 2026-12-26 14:50 UTC

Новый полный bounded journal search по exact run_id #482 (`d339932b-303a-4a75-ac42-42506f320bad`) показывает:

- Более ранние события: provider_version=482 QUEUED, затем bge_dispatched и bge_dataset_preflight ready=true (2 datasets / 4 files), и main_rotation deferred / RuntimeError.
- Последнее наблюдение теперь: provider phase **RUNNING**. Это подтверждает, что Kaggle создал/запустил provider execution, но не подтверждает WSS attach, connection_generation, worker activation, PG restore, RKB READY или работу recovery phases. В exact run-id matches за покрытый интервал нового attach/READY события нет; трактовать как «запустился» можно только в provider смысле.
- В том же controller journal виден `bge_controller_queue_tick_failed` на stage `provider_reconciliation`, `sqlite_errorcode=5`, `sqlite_errorname=SQLITE_BUSY`; stack заканчивается в `provider_owned_run_ids → _provider_owner_ids`. Контроллер пропускает весь tick, затем пишет `bge_controller_queue_tick_recovered` с двумя consecutive failures и суммарным backoff 15s. Это доказывает реальный transient contention основной controller queue DB в том же окне.
- Этот SQLite BUSY не доказывает причину SOURCE_GRAPH_READ psycopg timeouts и не равен WSS heartbeat miss; он может задержать controller-side reconciliation/lease updates и должен оставаться отдельным источником backpressure в H3/H5 review. На этом bounded slice виден один recovered episode, не постоянное зависание.

**Next read-only discriminator:** для #482 продолжать связывать exact run_id с первым connection_generation/worker attach и recovery_phase receipts. Если provider остаётся RUNNING без attach, проблема на Kaggle kernel startup/standby/broker activation до PG restore. Если attach есть, но heartbeat queue_wait/DB update растёт, исследовать WSS server queue/SQLite. Если attach стабилен, но SOURCE_GRAPH_READ timeout и psycopg rollback errors продолжаются, изолировать native PG connection lease/cancellation. Не запускать второй notebook и не менять owner fence.


### 18.15. Worker-side heartbeat timing added to candidate PR #971

The remaining pre-server-receive gap is now instrumented in the same worker WSS transport (no new connection, scheduler or background service):

- heartbeat diagnostics call: start + elapsed/failure around the existing asyncio.to_thread(self.diagnostics);
- outbound enqueue: queue depth/capacity before put, enqueue wait, queue depth after put;
- single writer: queue wait at dequeue, websocket send start, send completion duration or sanitized exception type.
- Events carry exact run_id and connection_generation. No channel URL, token, payload diagnostics, or credential material is logged.

This pairs with server-side bge_heartbeat_process_start / bge_heartbeat_processed. For one run, the combined timing chain distinguishes:
1. diagnostics stalls before enqueue;
2. outbound queue is full / enqueue blocks;
3. writer waits behind existing frames;
4. websocket send itself stalls/fails;
5. server received the heartbeat but service queue wait/SQLite lease update/ACK is slow.

Focused existing worker transport test now asserts diagnostics/enqueue/send events appear across reconnects and confirms no token/channel URL leaks. PR #971 changed 12 existing source/test files in the current draft; latest head `22317e2864d8e8010c511181bffb26d96f4bdf32` has the full Python3.12/3.13 matrix queued. This remains a candidate only; worker logs are not present in the already failed #480/#481 outputs and require an approved deployment before a new Kaggle run can emit them.



### 18.16. Dataset checkpoint owner wiring: per-run target could be ignored by source service — 2026-12-26

**Finding: confirmed code-path defect; production incidence on #483 not yet directly proven.**

The worker and MCP source service derive their Dataset checkpoint owner from two different configuration inputs:

- The Kaggle worker's `TargetRuntime.configure_recovery()` passes `target_runtime.dataset_checkpoint` from the frozen per-run `target.json` into its recovery worker.
- The source service's `configured_source_service()` previously adopted `target.json.dataset_checkpoint` only when the long-lived `source-service.json` already contained `source_restore.dataset_checkpoint`.

This was an unsafe gate. If the static source-service config predates Dataset checkpoint wiring, but the controller has created a valid Dataset-backed target for the current run, the worker can restore from the pinned Dataset while source-owner composition leaves `SourceRestoreConfig.dataset_checkpoint=None`. `compose_source_service()` then selects the S3-backed recovery store; `TargetServiceStartup` does not instantiate `SourceDatasetCheckpoints`, so its normal periodic checkpoint saver and Dataset publication path are absent. PG import/apply activity can continue while the versioned Dataset pointer never advances.

The deployed production source at `9f879963396b2f069ecbda1695d3c42351283f26` contains this conditional gate. Current `main` is 61 commits ahead of that release, and the only changed file across those commits is this incident document; the production code path inspected is therefore unchanged on current `main`.

**Important confidence boundary:** the exact private `RKB_KAGGLE_SOURCE_CONFIG` bytes for live run #483 were not readable from the host tools. Thus the missing marker in the live config remains UNKNOWN. The faulty gate and the silent S3-vs-Dataset owner split are proven from code; whether #483 actually took that branch still requires a production-safe config-presence/effective-owner observation. The bounded production journal slice contained no explicit `dataset_checkpoint` lifecycle event, but that absence alone does not prove that the owner was not created.

**Fix candidate:** draft PR [#973](https://github.com/onedayonemasterpiece/regional-knowledge-base/pull/973), branch `chatgpt/fix-dataset-checkpoint-owner-wiring-20261226`, head `277a425a879e5da55088a284b4a86804c98fe3fc`.

Changes:
1. Treat the current frozen per-run `target.json` as the authority whenever it exists for the current expected runtime, independently of whether the long-lived template contains an optional Dataset marker.
2. When that target has a Dataset checkpoint, inject its exact pin into the source restore owner and therefore activate Dataset-backed recovery/checkpoint ownership.
3. Fail closed if a Dataset-backed target has no source-restore owner config, or if a stale Dataset pin in source-service config conflicts with a non-Dataset current target. Do not silently fall back to S3.
4. Add a regression to `tests/test_kaggle_restore_startup.py`: remove `dataset_checkpoint` from the static source-service template while keeping a Dataset-backed per-run target, then assert the restarted service constructs both the restorer and `SourceDatasetCheckpoints.store` from that frozen pin.

This does not add a scheduler, increase timeouts, change the Saved boundary, or alter the Dataset publisher/readback/promotion protocol. Existing periodic maintenance remains the scheduler.

**Validation at note time:** PR #973 is open as a draft. CI run `51992647004` for exact head `277a425a879e5da55088a284b4a86804c98fe3fc` is still in progress (Python 3.12, Python 3.13, actual-metadata checks); no test pass is claimed yet. No production deployment, controller mutation, kernel stop/restart, or new Dataset publication has been performed.

**Acceptance after CI:** deploy only through the established reviewed release path; verify the exact active owner/store for the newly frozen run; then observe the complete existing save chain (native PG archive receipt, control-file writes, Dataset READY with exact file listing, exact archive/control readback, recovery-store pointer promotion, terminal `dataset_checkpoint_verified`). Require the promoted pointer's `base_sequence` to exceed 66843 and require the following frozen target to carry that higher pin. Kaggle kernel `RUNNING`, successful PG apply, an upload grant, or an isolated successful notebook backup do not satisfy this application checkpoint acceptance.

**Separate evidence:** the owner-reported manual notebook backup `RKB PG Checkpoints Backup 2026-12-26` is a distinct successful control experiment (four original files, source hashes and independent remote readback). It supports that Kaggle Dataset persistence works in the notebook path, but it does not prove the RKB MCP checkpoint owner ran or promoted a pointer. Dataset `rkb-pg-backup-20261226` version #4 remains reported Failed and is not conflated with the successful backup experiment.

**Cross-links:** checkpoint/startup discussion remains in the existing Slack thread in `#rkb-notebook-startup` (root `1798196580.003919`); OOM/restart issue remains separate under incident `inc_5f4e10379e99c863e550f9d6`.


### 18.17. Release-base reconciliation and current production identity — 2026-12-26 19:13 UTC

This section supersedes time-sensitive branch/release statements in §18.16; the causal finding and the UNKNOWN about the private live owner config are unchanged.

**Exact current source identities:**
- Production MCP service: active, MainPID **191075**, **NRestarts=1**, Started 2026-12-26 19:03:06 UTC, WorkingDirectory /home/dev/.local/share/regional-knowledge-base/releases/d7b95b14da44498efb07268217ad591ab5388f26/source.
- Production BGE controller: active, MainPID **1403**, **NRestarts=0**, Started 2026-12-26 18:01:29 UTC, WorkingDirectory /home/dev/.local/share/regional-knowledge-base/releases/9f879963396b2f069ecbda1695d3c42351283f26/source.
- Kaggle kernel zigomaro/rkb-bge-m3-cpu: official CLI status RUNNING at the latest observation. This is provider state only, not checkpoint acceptance.
- The deployed MCP SHA d7b95b14da44498efb07268217ad591ab5388f26 is an ancestor of current main 6baac843d78c26001c670147131c5e77495e1aac (main is one commit ahead, zero changed files in compare). Thus this source-owner gate is still present in deployed MCP and main.
- The older controller SHA 9f879963396b2f069ecbda1695d3c42351283f26 is an ancestor of main by 65 commits. Current main includes other recent importer/recovery-dispatch/original-intake changes; kaggle_source_owners.py remains unchanged and still has the unsafe marker gate. This checkpoint fix changes only MCP owner composition and its regression test; it does not require updating or restarting the controller.

**Fix candidate moved to the current main base:**
- PR #973 exact head is now 4442154109dff63d6d5cdb4379b76d21c6568c46, one commit ahead of current main 6baac843d78c26001c670147131c5e77495e1aac and zero commits behind.
- The previous CI run on the older PR head 277a425a879e5da55088a284b4a86804c98fe3fc passed Python 3.12 and 3.13, but that is not used as the release gate after main advanced.
- New exact-head CI run 51995012816 is running Python 3.12 and 3.13. Actual-metadata and first-book launch-envelope workflows have succeeded for this head. Do not merge/deploy until the exact-head CI matrix succeeds.

**Release safety / acceptance:**
- Use the existing versioned release mechanism; do not edit the checkout's existing unrelated dirty server.py or test file and do not switch/clean the checkout.
- Only MCP service needs the new module. Keep the active BGE controller and stable Kaggle run untouched unless a separate exact-source requirement proves otherwise.
- Before a controlled MCP release restart, preserve a receipt for the active import/control state and verify that the existing accepted-write recovery path can resume. The new release must be pinned by exact SHA, PYTHONPATH/CWD, and process environment; health alone is not source identity.
- After startup, read back the effective configured_source_service() owner composition for the active frozen Dataset target (without exposing private config contents): verify a Dataset-backed DatasetRecoveryStore and a live SourceDatasetCheckpoints owner, not S3 fallback.
- Then watch an actual checkpoint cycle end-to-end: native archive receipt; three control-file upload outcomes; Dataset READY plus exact file list; exact archive/control readback; pointer promotion; terminal dataset_checkpoint_verified. Require the verified base sequence to exceed 66843 and the following frozen target to carry the promoted pin.
- Production remains **NOT FIXED** until these runtime and persistence readbacks pass. The code merge/deployment by itself is not product acceptance.


### 18.18. Production deployment, API reconnect recovery and replacement run — 2026-12-26 19:53 UTC

This section supersedes earlier live-state snapshots. It separates code deployment, app health, worker attachment and Dataset Saved acceptance.

**First production release is deployed:**
- PR #973 merged as `9a4ad94d45c62f9970d282895247c5dc9df53db2`.
- Exact production release materialized at `/home/dev/.local/share/regional-knowledge-base/releases/9a4ad94d45c62f9970d282895247c5dc9df53db2/source`.
- MCP service is active on that release; latest observed PID **307857**. It was first started as PID 296377 at 19:46:06 UTC, then exited with systemd result `75/TEMPFAIL` at 19:49:51 UTC and was restarted by the existing unit at 19:50:21 UTC. The controller was not restarted (PID **1403**, NRestarts=0).
- The deployment's consistent SQLite backup is `/home/dev/.local/state/regional-knowledge-base/backups/story-registry/pre-story-20261226T194600Z-295519.sqlite3`, 114,794,496 bytes, SHA256 `42dd13241111930170a72f42475e039b221df0c97153276a693ad4b18ae526da`, `integrity_check=ok`, `foreign_key_check=ok`. Both local and public health checks passed.

**Reconnect incident after first MCP restart:**
- Existing Kaggle run `13082a44-b70e-454b-8835-b5ddfd7b75ff` reattached to the replacement MCP at WSS generation 2, but the channel rejected a recovery-phase `SOURCE_VECTOR_REQUEST` at `kaggle_source_vectors.py:27` with `recovery owner unavailable`. The process-local `RecoveryPhaseDispatch` had not yet been rebuilt by periodic startup maintenance. This closed the channel; `TargetServiceStartup` then continued to report `restore_current_attachment_unavailable` while the channel was absent.
- The unchanged controller subsequently provisioned a replacement Kaggle kernel version **485**. Run `32010d9c-f2d6-4bfd-a715-bebda34aa430` attached to MCP PID 307857 at WSS generation 1, and its existing recovery owner successfully queued/issued the restore `prepare` phase: job `8ac061b5-9a72-42bc-aabb-7d60472a96a6`, 8,666,624,000-byte archive ticket, dispatch 19:52:33 UTC. Heartbeat ACKs at 19:52:47 and 19:53:07 UTC show the channel remained connected. The run was still `starting`, `ready_at=null`, and the prepare job was still claimed at the last queue readback. The Dataset pointer remained version 1188/base sequence 66843; accepted sequence remained 70039.

**Reconnect hardening candidate (not yet in production):**
- PR #976 head `3bff84a32242e15e59f4764d4b1d5213e54cbe34` adds a bounded 10-second wait for the existing `RecoveryPhaseDispatch` owner to be reconstructed before a recovery-phase vector request fails. It mirrors the already existing bounded owner wait on the channel's retained-result path; no scheduler, second queue, or retry owner is introduced.
- Exact-release focused regression `test_restore_apply_waits_for_recovery_owner_after_api_restart` passed (pytest exit code 0). Exact-head full CI on Python 3.12 and 3.13 was still running at this timestamp.
- Do not roll out this second MCP restart while the replacement run's 8.67 GB `prepare` job is actively claimed. First establish the restore/READY boundary; then deploy the tested reconnect hardening at a controlled boundary if still needed.

**Acceptance remains open:**
- The deployed SHA and HTTP health do not constitute Dataset acceptance.
- Require the replacement run to remain attached, complete the native prepare/restore and reach verified READY; then require a fresh Dataset work-cycle checkpoint intent to progress through archive and control uploads, provider READY, exact file/readback, pointer promotion, and terminal `dataset_checkpoint_verified`.
- Final saved base sequence must exceed 66843, and the next frozen target must carry the promoted pin. Until those readbacks exist, production product state is **NOT YET ACCEPTED**.


### 18.19. Second MCP release and live suffix replay — 2026-12-26 20:11 UTC

This section supersedes the deployment and candidate status in §18.18.

**PR #976 is now merged and deployed:**
- PR #976 exact head `3bff84a32242e15e59f4764d4b1d5213e54cbe34`; squash merge `3441feba821c7fcc050d36981e1ada22ff670c1c`.
- Exact-head CI run `51999910334`: Python 3.12 **success**, Python 3.13 **success**; first-book launch-envelope and actual-metadata checks **success**. The focused reconnect regression passed on the materialized release; the complete `tests/test_kaggle_source_vectors.py` file passed **7/7**.
- Production MCP now runs PID **355826**, NRestarts=0, CWD and PYTHONPATH pinned to `/home/dev/.local/share/regional-knowledge-base/releases/3441feba821c7fcc050d36981e1ada22ff670c1c/source`. Local and public health passed.
- Second SQLite backup: `/home/dev/.local/state/regional-knowledge-base/backups/story-registry/pre-story-20261226T200532Z-355411.sqlite3`, **114,794,496 bytes**, `integrity_check=ok`, `foreign_key_check=ok`.
- BGE controller remains PID **1403**, NRestarts=0, unchanged. No controller restart or direct Kaggle kernel restart was performed.

**Reconnect observation (do not overstate the scope of PR #976):**
- The replacement Kaggle kernel remains run `32010d9c-f2d6-4bfd-a715-bebda34aa430`, provider version **485**. After the second MCP rollout it reattached at generation 2, restored the same durable `prepare` job ID `8ac061b5-9a72-42bc-aabb-7d60472a96a6`, then the channel logged `bge_recovery_owner_wait` and rejected generation 2 with `invalid_frame / TimeoutError` at `timeouts.py:114` about 14 seconds later.
- That event is distinct from the original immediate `recovery owner unavailable` failure in `SourceVectorCompute`. PR #976 adds the bounded wait specifically on the recovery-vector path; it does not change the separate channel-side bounded wait for a retained `RECOVERY_PHASE_RESULT`. Do not claim the entire reconnect path is fixed based on the merge alone.
- The same run automatically reattached at generation **3**. At the latest readback it remained `channel_active=1`, heartbeat current, `status=starting`, `ready_at=null`; the generation-3 journal sample shows successive `RECOVERY_PHASE_RESULT` receipts and `RESULT_ACK accepted`, with no new channel rejection/close in that sample.
- Native restore is making durable progress. Latest read-only queue summary: `prepare=done`; **431** unique `apply` phase jobs, **430 done / 1 claimed**, sequence range **66844–67274**, with no command decode errors. Routes: 267 `source.batch.v1`, 7 `source.catalog.v1`, 157 `source.stage.v1`. The control spool accepted boundary is still **70039**, so replay has not yet reached the end of the frozen suffix.

**Dataset Saved is still not accepted:**
- Dataset pointer remains version **1188**, base sequence **66843**.
- The exact checkpoint operation for the current accepted prefix remains `pending`, with `package_json=NULL` and no provider version. No new archive/control upload, Dataset READY/readback, pointer promotion or `dataset_checkpoint_verified` receipt is recorded yet.
- Accepted operations still include an APPLIED/NOT_SENT suffix through sequence **70039**; the next Dataset Saved must cover this suffix and settle the corresponding outcomes.
- The next gate is to finish the existing replay to the frozen accepted boundary, observe `ready_at` and open target routing, then confirm a fresh checkpoint intent proceeds through native archive, three control uploads, provider READY, exact readback and pointer promotion. The following frozen target must carry that promoted pin.

Production code for both PRs is deployed, and the same Kaggle run is now progressing through replay on generation 3. Product acceptance remains **NOT YET ACCEPTED** until restore reaches READY and a Dataset checkpoint with base sequence greater than 66843 is verified.


### 18.20. Retained-result wait hardening merged; third deployment deliberately held — 2026-12-26 20:33 UTC

**PR #978 is merged, but is not yet in production:**
- PR #978 exact tested head `d3f393dfd1ae32d183927fd2b837abacc0fb1037`; squash merge/current main `ec8bb825211a0d644b8a4ee90bbbc2ce7b1ec041`.
- Exact-head CI run `52002571250`: Python 3.12 **success**, Python 3.13 **success**, actual-metadata **success**, first-book launch-envelope **success**.
- Exact-release focused test `test_actual_asgi_runs_maintenance_before_ready_and_persists_receipt[True]` passed with a **10.2-second** deferred-owner reconstruction delay. This crosses the former 10-second WSS receiver limit and passes with the new 30-second bounded wait.
- Production release preflight for `ec8bb825211a0d644b8a4ee90bbbc2ce7b1ec041` passed and materialized at `/home/dev/.local/share/regional-knowledge-base/releases/ec8bb825211a0d644b8a4ee90bbbc2ce7b1ec041/source`. Only `regional-knowledge-base.service` is planned for restart.
- Do **not** apply this release while run `32010d9c-f2d6-4bfd-a715-bebda34aa430` is actively replaying. A third API restart would deliberately interrupt its current generation; hold the preflighted candidate for the next safe restore/READY boundary.

**Current production remains PR #976 release:**
- MCP PID **355826**, NRestarts=0, CWD release `3441feba821c7fcc050d36981e1ada22ff670c1c`.
- Controller PID **1403**, NRestarts=0, unchanged. Kaggle kernel version **485** and run `32010d9c-f2d6-4bfd-a715-bebda34aa430` are unchanged.
- Generation **3** remains attached and active. A fresh 15-minute journal sample contained 57 recovery/ACK events and **zero** new channel rejects, failures, closes or `restore_current_attachment_unavailable` warnings.

**Native replay progress (read-only SQLite, 20:32:44 UTC):**
- The `prepare` phase is `done`.
- **1,096** unique `apply` phase jobs cover sequence **66844–67939**; **1,095 done / 1 claimed**, zero command decode errors. Routes: 695 `source.batch.v1`, 12 `source.catalog.v1`, 2 `source.finish.v1`, 387 `source.stage.v1`.
- Frozen accepted boundary remains **70039**, so **2,100** sequence values remain beyond the latest replayed sequence.
- Run still `status=starting`, `ready_at=null`; target routing has not been accepted as READY.
- Dataset pointer remains version **1188 / base 66843**. The current checkpoint intent remains `pending`, `package_json=NULL`, no publication version.

Both reconnect waits now have separately tested code fixes merged, but only the first two are deployed. Generation 3 has remained stable and is replaying durable work. Do not equate that with product acceptance: require replay through 70039, verified READY, then a newly published/read-back/promoted Dataset checkpoint with base sequence greater than 66843 and the promoted pin in the next frozen target.


### 18.21. Later restore queue readback — 2026-12-26 20:34 UTC

This is a later append-only queue snapshot; it supersedes the numeric replay count in §18.20 but does not change the acceptance criteria.

- Same current run `32010d9c-f2d6-4bfd-a715-bebda34aa430`, provider version **485**, generation **3**, `channel_active=1`, heartbeat current.
- `prepare=done`. Recovery `apply` queue: **1,185 unique jobs**, **1,184 done / 1 claimed**, sequence range **66844–68028**, zero decode errors. Routes: 750 `source.batch.v1`, 15 `source.catalog.v1`, 2 `source.finish.v1`, 418 `source.stage.v1`.
- Accepted boundary remains **70039**; the replay has not yet reached it. Run remains `starting`, `ready_at=null`.
- Dataset pointer remains version **1188 / base 66843**. Current checkpoint intent still has `state=pending`, `package_json=NULL`, no version.
- PR #978 (`ec8bb825211a0d644b8a4ee90bbbc2ce7b1ec041`) is merged and exact-head CI is green on Python 3.12 and 3.13, but its release is only materialized/preflighted; it is not deployed. Keep the current generation alive and defer that third restart until a safe boundary.


### 18.22. Generation-3 replay progress — 2026-12-26 21:01 UTC

This is a later append-only queue snapshot; it supersedes the replay counters in §18.21.

- Current run remains `32010d9c-f2d6-4bfd-a715-bebda34aa430`, provider kernel version **485**, WSS generation **3**, `channel_active=1`, heartbeat and claimed-job lease fresh.
- `prepare=done`. Recovery `apply` queue: **2,150 unique jobs**, **2,149 done / 1 claimed**, sequence range **66844–68993**, zero decode errors. Routes: 1,355 `source.batch.v1`, 32 `source.catalog.v1`, 3 `source.finish.v1`, 760 `source.stage.v1`.
- Frozen accepted boundary remains **70039**, so at least 1,046 sequence positions remain after the latest applied sequence.
- Run still `status=starting`, `ready_at=null`; target routing is not yet READY.
- Dataset pointer remains version **1188 / base 66843**. The latest Dataset checkpoint intent is still `pending`, with no publication package or provider version.
- Latest 10-minute MCP journal sample: 56 retained recovery/ACK events, **zero** `bge_channel_rejected`, `bge_channel_failed`, `bge_channel_closed`, `TimeoutError` or `restore_current_attachment_unavailable` events.
- PR #978 (`ec8bb825211a0d644b8a4ee90bbbc2ce7b1ec041`) remains merged and full CI green; its versioned production release is materialized/preflighted but intentionally not deployed while generation 3 is replaying.

Production contains the first two reconnect fixes (#973 and #976). Product acceptance remains open: require replay through 70039, verified READY, and a new Dataset checkpoint promotion beyond base 66843; only then should the next frozen target carry the promoted pin.


### 18.23. Checkpoint journal publication memory bound — 2026-12-26 23:35 UTC

This append records the current repair candidate. It does **not** close the Dataset checkpoint incident.

**Failure boundary carried forward from the last checkpoint readback (not re-observed as a new receipt in this section):**
- Native PostgreSQL physical snapshot had completed and produced an **8,899,655,680-byte** archive receipt with `applied_sequence=70039`; the recorded PostgreSQL/runtime versions matched the expected target versions.
- The corresponding `rkb_dataset_seed` row remained `state=pending`, `package_json=NULL`; the Dataset recovery pointer remained **v1188 / base_sequence=66843**. There was no `dataset_checkpoint_verified` receipt, no new Dataset version, and no pointer promotion.
- The successful manually-triggered backup Dataset experiment is a separate control case. It does not prove that the RKB MCP owner completed the same publication lifecycle.

**Source-level checkpoint-path finding:**
- In the previous `SourceDatasetSeed._journal_control()`, the publisher first accumulated all S3 object keys in a Python list, then all records including base64 copies of each object's data, then produced a final canonical JSON byte string. Those representations coexisted in MCP memory.
- `capture_once()` calls this method after the physical PG capture receipt is returned and before uploading `journal-control.json`, before writing `package_json`, and before Dataset finalization. Thus the allocation-heavy serializer is on the exact code path between the completed PG archive and the missing publication intent.
- The observed production MCP OOM-kills are real and recurring: systemd recorded OOM-kills on 2026-12-26 at **22:55:10 UTC** and **23:11:08 UTC**, with recorded process peaks around **1.6 GiB RAM** plus swap. At **23:30:09 UTC**, the production MCP service was in `auto-restart`, `NRestarts=22`, on release `3441feba821c7fcc050d36981e1ada22ff670c1c`; its immediately preceding process had been SIGKILLed at 23:29:47 UTC.
- These facts make the in-memory journal serializer a strong, directly located checkpoint-path memory-amplification candidate. They do **not** yet prove that this exact method caused any one recorded OOM kill; other unbounded MCP import/read state remains tracked separately in OOM incident `inc_5f4e10379e99c863e550f9d6`. Do not merge the two RCAs.

**Repair candidate — PR #979:**
- PR: https://github.com/onedayonemasterpiece/regional-knowledge-base/pull/979
- Branch: `chatgpt/fix-dataset-checkpoint-oom-20261227`
- Exact head: `6a1d4fdafaf527ec46a13b1146ebef11e866cb9a`
- `journal-control.json` is now constructed incrementally in a private disk-backed spool. Memory held by the serializer is bounded to one object/record plus a 1 MiB spool threshold; byte count and SHA-256 are calculated as chunks are written.
- S3-compatible listing order is **not assumed**. A disk-backed SQLite index preserves the old canonical `sorted(keys)` ordering across and within pages; object data is read and serialized in that order. This avoids relying on AWS-specific ordering semantics from the configured generic S3-compatible endpoint.
- The existing signed control-file upload now streams the prepared spool in 1 MiB chunks. Its precomputed size/SHA must match the upload grant. The spool is closed in a `finally` block around the complete control-upload sequence, before `package_json` is persisted.
- The existing bytes compatibility path remains; hashing it is kept off the asyncio event loop. No new scheduler, queue, service, timeout, controller state, or recovery protocol has been added.
- The regression tests feed reverse-ordered S3 keys, exercise pagination beyond 10,000 objects, and compare the resulting journal bytes to the old canonical `encode()` format.

**Local verification on the exact candidate worktree:**
- `test_kaggle_dataset_seed.py`, `test_kaggle_dataset_checkpoint.py`, `test_kaggle_dataset_publisher.py`, `test_kaggle_dataset_tickets.py`, `test_dataset_recovery_store.py`: **91 passed**.
- `test_recovery_s3.py`, `test_kaggle_source_owners.py`, `test_kaggle_snapshot_startup.py`: **47 passed**.
- `test_kaggle_snapshot_io.py`, `test_pg_snapshot_recovery.py`, `test_kaggle_restore_startup.py`: **57 passed**.
- A separate local `test_kaggle_target_runtime.py` subset had three failures because this host's isolated Python 3.14 environment lacks `psycopg` and `PyMuPDF`; the failure traces are missing dependency imports, not assertions in the changed checkpoint code. This is recorded as an environment limitation, not a pass.
- Exact-head GitHub Actions for PR #979 were still pending at the last read: CI run **52025325782** (Python 3.12 and 3.13 jobs queued) and the companion actual-metadata / launch-envelope checks were in progress. No merge or deployment is claimed.

**Production state and safety:**
- This candidate has **not** been merged or deployed. Production MCP still reports release `3441feba821c7fcc050d36981e1ada22ff670c1c`; the active service restart loop remains a separate operational risk. BGE controller was not restarted by this work.
- No Kaggle kernel was stopped, cancelled, pushed, or restarted by this repair attempt. Keep the existing run and its durable replay state; do not cancel it to deploy this MCP-only change.
- Last known Dataset pointer remains v1188 / base sequence 66843. A newer pointer/readback has not been demonstrated by this section.

**Next discriminating steps:**
1. Require exact-head PR #979 CI success on Python 3.12 and 3.13; resolve only failures attributable to this patch, not unrelated missing dependencies in the local Python 3.14 environment.
2. Run the existing versioned MCP release preflight and deploy only the MCP service at a safe existing lifecycle boundary. Verify exact release SHA, PID/CWD/PYTHONPATH, owner composition, and that the current Kaggle WSS generation reattaches without restarting the notebook/controller.
3. Observe one full checkpoint attempt on the same live target. Require all three control uploads, `package_json` persisted, Dataset READY, exact archive/control file listing and remote byte/SHA readback, pointer promotion above base_sequence 66843, and terminal `dataset_checkpoint_verified`. Require the next frozen target to carry the promoted pin.

Until those readbacks exist, production checkpoint status remains **NOT FIXED / NOT ACCEPTED**.


### 18.24. Async SQLite index refinement and exact-head CI restart — 2026-12-26 23:36 UTC

This append supersedes only the candidate commit/test/CI status in §18.23. It does not change production acceptance status or claim a root cause for any individual OOM kill.

- A final code review found that SQLite key-index insert/commit/fetch operations in the disk-backed journal serializer were still synchronous on the asyncio event loop. They are now executed via `asyncio.to_thread`; operations remain serialized and awaited sequentially.
- Final branch head: `f4bce0005dc4abad62503ac645a4fc04a469bec8` (second PR commit after `6a1d4fd...`); PR #979 remains open, draft and mergeable. Scope remains three files.
- Re-ran the 5 checkpoint/publisher/recovery-store modules on the latest source: **91 passed**.
- Re-ran six recovery-S3/source-owner/snapshot-startup/snapshot-I/O/PG-recovery/restore-startup modules on the latest source: **pytest exit 0**.
- Exact-head GitHub Actions for `f4bce000...`: Python 3.12 and 3.13 tests in progress; actual-metadata succeeded. The launch-envelope workflow is also running. Prior SHA checks are not valid for this head.
- Latest host observation in this continuation: MCP active/running at PID **788468**, `NRestarts=23`, still on old release `3441feba821c7fcc050d36981e1ada22ff670c1c`. Same Kaggle run `32010d9c-f2d6-4bfd-a715-bebda34aa430` was exchanging accepted recovery receipts on WSS generation **26**. BGE controller remained active PID **1403**, `NRestarts=0`. These are service/runtime observations, not checkpoint acceptance.
- No production release, Kaggle kernel push/cancel/restart, Dataset publication or pointer mutation was performed in this continuation.

Production remains **NOT FIXED / NOT ACCEPTED**. Keep the existing worker run alive. Require exact-head CI, then existing versioned MCP-only rollout, followed by Dataset READY, exact remote archive/control readback, pointer promotion above base_sequence 66843, terminal `dataset_checkpoint_verified`, and the next target carrying the promoted pin.


### 18.25. Verify actual streamed control-file bytes — 2026-12-26 23:42 UTC

This append supersedes only the repair candidate SHA and local test status in §§18.23–18.24.

- Final candidate head is now `648e0cc4e32b6cb20606b6a13aa144fad338c9e3` (third commit in PR #979).
- Review added a second integrity check on the disk-backed path: `_put_control()` now re-computes size and SHA-256 from the actual spool chunks as they are consumed by the HTTP upload generator. It rejects a truncated, extended, or altered spool even when the prepared-file metadata still matches the signed grant. This preserves the prior exact-byte validation without reading the full journal into RAM.
- A regression test deliberately changes the spool bytes after metadata creation; the streaming upload generator rejects the mismatch and closes the connection.
- Re-ran core checkpoint/publisher/recovery-store modules on this head: **91 passed**.
- Re-ran six recovery-S3/source-owner/snapshot-startup/snapshot-I/O/PG-recovery/restore-startup modules on this head: **pytest exit 0**.
- GitHub CI has restarted on exact head `648e0cc4...`: Python 3.12 and 3.13 tests are in progress; actual-metadata and first-book launch-envelope succeeded. No checks from older PR heads count toward this head.
- PR #979 remains open, draft, unmerged; PR #970 remains the documentation handoff. No production deploy occurred; the live service is still on the previous MCP release.
- No Kaggle kernel was stopped, cancelled, pushed, or restarted. The last host observation still showed the existing restore run accepting recovery receipts, and the controller was active. No new Dataset version, remote readback, pointer promotion or `dataset_checkpoint_verified` has been observed.

Production checkpoint remains **NOT FIXED / NOT ACCEPTED** until the full post-deploy Dataset publication/readback/pointer/pin gates are satisfied.


### 18.26. Periodic WorkCycle still bypasses the merged streaming seed fix — 2026-12-27 00:09 UTC

This append records a newly confirmed source-level bypass and a local regression fix candidate. It supersedes the PR #979 status in §18.25, but it does not mark the production Dataset checkpoint accepted.

**PR #979 merge and the remaining production path:**
- PR #979 was merged into main on 2026-12-26; merge commit **`b2fad8dc0ae90043463631a7a281c2c9ddb9a73e`**. Its exact source head remains **`648e0cc4e32b6cb20606b6a13aa144fad338c9e3`**. The previously reported Python 3.12 and 3.13 CI checks on that exact PR head succeeded.
- PR #979 improved the base `SourceDatasetSeed._journal_control()` path. A separate production path remained: `SourceDatasetCheckpoints → _WorkCycleCapture`. `_WorkCycleCapture._journal_control()` overrides the base method and still called `DatasetRecoveryStore.export_control()` directly.
- The pre-fix `DatasetRecoveryStore.export_control()` built the entire canonical `rkb.dataset-journal.v1` document in `BytesIO`, including base64 copies of each row, and then returned the final full `bytes` value. Consequently, the periodic work-cycle publisher did not inherit the bounded disk-spool implementation merged in PR #979.
- This is a **confirmed source-level bypass** of the merged fix. It is strongly aligned with the observed PG-snapshot-complete / Dataset-seed-pending boundary, but this section does not claim that it is the sole cause of a particular process kill or that a live request was observed entering this exact method.

**New local repair candidate (not yet committed or deployed at this observation):**
- Worktree branch: `chatgpt/fix-dataset-checkpoint-oom-20261227`, base/head before this additional change: `648e0cc4e32b6cb20606b6a13aa144fad338c9e3`.
- `DatasetRecoveryStore.prepare_control()` now writes the same canonical ordered JSON stream into a private `SpooledTemporaryFile`, fetching one SQLite row at a time and calculating exact byte count and SHA-256 incrementally. The existing `export_control()` bytes API remains for compatibility.
- `_WorkCycleCapture._journal_control()` now selects `prepare_control()`, so the periodic production path returns the existing `PreparedControlFile` abstraction. The inherited `capture_once()` cleanup closes that prepared file after the existing upload lifecycle; no new queue, scheduler, service, timeout or protocol was added.
- The new regression creates a recovery journal larger than 8 MiB and asserts disk rollover, byte-for-byte equality with the old canonical JSON encoding, exact SHA-256/size, and peak Python allocations below 4 MiB. The existing work-cycle upload fixtures now consume `PreparedControlFile.chunks()` as the real upload path does.
- Local focused verification on the source worktree passed with pytest exit code 0 for `tests/test_kaggle_dataset_checkpoint.py`, `tests/test_dataset_recovery_store.py`, `tests/test_checkpoint_memory.py`, and `tests/test_kaggle_dataset_seed.py`. This was the host Python 3.14 environment. Full exact-head Python 3.12/3.13 CI has not yet been run for this additional change.

**Fresh read-only production observations (2026-12-27 00:08–00:09 UTC):**
- The existing Kaggle run remains `32010d9c-f2d6-4bfd-a715-bebda34aa430`. Its recovery `snapshot_status` job `81cb2b9c-9cbe-4806-8b22-298d1c4a399c` is terminal `done` with `status=complete`, `applied_sequence=70039`, and the same `database_generation=rkb-v4-587309a3-a972-4084-89c3-f0f7ef54fe50`. The corresponding capture job `bbe74575-5ed2-4806-9f03-d765a34874d0` is terminal at the job layer but its returned value is still `status=pending`.
- Read-only `queue.sqlite` reconciliation shows `rkb_control_spool_meta.sequence=70040`, `accepted_sequence=70039`; the three most recent `dataset-checkpoint:…` seed intents still have `state=pending`. This confirms the current saved boundary has not advanced from the pending seed state; this probe did not reread `package_json` contents or the provider's current latest pointer.
- Latest previously verified pointer in §18.25 remains **v1188 / base_sequence=66843**; a newer Dataset READY/readback/promotion receipt was not present in the new read-only evidence.
- At **00:09:02 UTC**, the MCP user service was `activating / auto-restart`, `MainPID=0`, `NRestarts=2`. Its latest configured CWD and `PYTHONPATH` point to the merged main release `b2fad8dc…`; the previous process started at 00:04:57 UTC and systemd reported `code=killed, status=9/KILL` at 00:08:44 UTC. The service had not returned to a stable running state at the probe.
- The BGE controller remained active, PID **1403**, `NRestarts=0`, on release `9f879963…`. The MCP journal through 00:08:21 UTC shows continued `SOURCE_READ` traffic for the same run on WSS generation **38**; cumulative read telemetry at that point reported **11,615 emitted / 86 dropped / 0 failed**.
- Host memory at 00:09:08 UTC showed approximately **817 MB MemAvailable** and **464 MB SwapFree**. The MCP process exit is an exact SIGKILL observation, but no kernel/cgroup OOM-kill receipt was available in this read plane. Do not label this specific kill an OOM as proven. Keep the broader MCP memory-retention investigation separate (incident `inc_5f4e10379e99c863e550f9d6`).

**Unknowns / current acceptance:**
- It remains UNKNOWN whether the live capture request reached `_WorkCycleCapture._journal_control()` before the MCP process was killed; no per-call receipt for that method was present in the observed journal.
- Exact current `package_json` value, latest provider Dataset version/file inventory, exact archive/control readback hashes, recovery pointer promotion, and `dataset_checkpoint_verified` remain unobserved in this readback.
- The local repair candidate is **not yet committed, PR-reviewed, CI-verified on Python 3.12/3.13, merged, or deployed**. The MCP service is currently unstable on the merged PR #979 release, so a further rollout must wait for a stable and safe lifecycle boundary; do not restart/cancel the existing Kaggle notebook as a shortcut.

**Next gates (unchanged Saved contract):**
1. Commit and open a separate PR for the periodic `_WorkCycleCapture → prepare_control()` fix; run exact-head CI on Python 3.12 and 3.13 and review the complete diff.
2. Reconcile and stabilize the current MCP service / active run without deleting pending seed intent or interrupting the existing Kaggle writer.
3. At an approved existing lifecycle boundary, use the normal versioned MCP release preflight/deploy and verify exact serving release SHA, PID/CWD/PYTHONPATH, owner composition and WSS reconnect.
4. Observe the same live target complete archive upload, all three control uploads, `package_json` persistence, provider Dataset READY, exact remote file listing and byte/SHA readback, pointer promotion above base_sequence 66843, and terminal `dataset_checkpoint_verified`.
5. Verify the following frozen target actually carries the newly promoted Dataset pin.

Until those readbacks exist, production checkpoint status remains **NOT FIXED / NOT ACCEPTED**.


### 18.27. WorkCycle bypass repair is now a separate PR — 2026-12-27 00:20 UTC

- The source fix described in §18.26 is now committed in draft PR [#980](https://github.com/onedayonemasterpiece/regional-knowledge-base/pull/980), branch `chatgpt/fix-workcycle-dataset-checkpoint-20261227`, exact head **`e523b14c9a826a81ea3f91c0a114eb95801ccb3e`**.
- The branch is based directly on current main **`b2fad8dc0ae90043463631a7a281c2c9ddb9a73e`**. GitHub compare reports three commits ahead, zero behind, and exactly three changed files: `dataset_recovery_store.py`, `kaggle_dataset_checkpoint.py`, and `test_kaggle_dataset_checkpoint.py`. The branch therefore does not re-submit the already merged PR #979 changes.
- Local focused verification remains pytest exit 0 for the four modules listed in §18.26. Exact-head GitHub Actions were started for commit `e523b14c...`: CI run **52030571335** has Python 3.12 job **160875783880** and Python 3.13 job **160875783550**; launch-envelope / actual-metadata run **52030571371** job **160875783138**. At the latest check all three jobs were **in_progress**; there is no green CI result yet.
- PR #980 remains draft and unmerged. No production deployment or Kaggle kernel mutation has been made by this repair.
- Last production service observation remains the one in §18.26: MCP was in `auto-restart` with `MainPID=0`, `NRestarts=2`, last process `status=9/KILL`; BGE controller was active. Cause of that SIGKILL is still not established by a kernel/cgroup OOM receipt.
- Next action: wait for terminal exact-head CI, resolve any test regression, review the three-file diff, and only then proceed to the existing safe rollout procedure after the live MCP/Kaggle boundary is stable. Keep the saved Dataset acceptance gates unchanged.


### 18.28. PR #980 is canonical; duplicate candidate closed — 2026-12-27 00:23 UTC

This append records delivery bookkeeping after §18.27. It does not change production acceptance.

- The periodic WorkCycle fix is tracked by **PR #980**, branch `chatgpt/fix-workcycle-dataset-checkpoint-20261227`, exact head `e523b14c9a826a81ea3f91c0a114eb95801ccb3e`, base `b2fad8dc0ae90043463631a7a281c2c9ddb9a73e`.
- A second branch/PR #981 was created during parallel continuation with the same three-file functional fix plus an additional spool log marker. The diff was equivalent in the core behaviour; to avoid competing implementations and duplicate CI, **PR #981 was closed as duplicate**. PR #980 remains the sole candidate.
- Exact-head CI for PR #980: run **52030571335**. Python 3.12 job **160875783880** and Python 3.13 job **160875783550** are still `in_progress`; `actual-metadata` run **52030571371** is `success`; `rkb-first-book-launch-envelope` is `success`. No full-matrix pass is claimed yet.
- Production release remains the merged PR #979 SHA `b2fad8dc0ae90043463631a7a281c2c9ddb9a73e`, which still has the periodic `_WorkCycleCapture → export_control() → BytesIO` bypass. No deploy of the WorkCycle fix has occurred.
- The DevCoveer tunnel client stopped polling and then reported not seen for 300 seconds. This prevents a fresh production host/service probe and any safe versioned MCP rollout from this continuation. It is an operations connectivity blocker, not evidence that the Kaggle notebook stopped or that a deployment succeeded.
- Keep the existing Kaggle worker and controller untouched. Do not retry a host action without first restoring the tunnel and reconciling operation state.

**Next gates:** exact-head Python 3.12/3.13 CI success on PR #980 → merge → restore and verify DevCoveer host/tunnel operations → versioned MCP-only preflight/deploy and exact PID/CWD/PYTHONPATH/release-marker readback → same Kaggle run WSS reconnect → observe `dataset_recovery_control_spooled` → all three control uploads and `package_json` → Dataset READY and exact archive/control file/hash readback → pointer promotion above base_sequence 66843 → `dataset_checkpoint_verified` → next frozen target carries the promoted pin.

Until those readbacks exist, production checkpoint remains **NOT FIXED / NOT ACCEPTED**.


### 18.29. Architecture review: Dataset upload path and recovery-journal necessity — 2026-12-27 morning

This review was prompted by the owner questioning whether the monolithic `journal-control.json` needs to be streamed at all, whether it can be attached directly through the Kaggle Dataset API, or whether the journal should live in a separate Dataset. No production architecture or data contract was changed by this review.

**Exact current CI status for the narrow WorkCycle repair:**
- PR #980 exact head remains `e523b14c9a826a81ea3f91c0a114eb95801ccb3e`.
- GitHub Actions run **52030571335** completed **success**: Python 3.12 job **160875783880** and Python 3.13 job **160875783550** both terminal success.
- Launch-envelope / actual-metadata run **52030571371** also completed **success**.
- PR #980 remains draft/unmerged/undeployed. Green CI proves this exact source head passed the configured CI; it does not prove production Dataset publication or a new saved checkpoint.

**What actually moves, and where:**
1. The large PG physical archive is produced by the Kaggle worker. The existing `DatasetSnapshotTicketIssuer.issue_upload()` obtains a signed Kaggle blob upload grant. `NativeSnapshotTransfer.upload()` streams the local PG archive from the notebook directly to its signed provider-storage URL in 1 MiB chunks, checking exact local size/SHA and the provider response receipt. It is not routed through MCP RAM and is not streamed back into the notebook.
2. `journal-control.json` is constructed on the RKB MCP/controller side from the private local SQLite-backed `DatasetRecoveryStore`. The control-file grant is reserved via the Kaggle SDK, then `_put_control()` streams the prepared file directly to its signed Kaggle/GCS storage URL. The journal file is not sent to the notebook as an upload input.
3. `KaggleDatasetPublisher.finalize()` then calls the official Kaggle `create_dataset_version` endpoint with the pre-uploaded blob tokens and descriptions. The PG archive, base manifest, source control and journal control are attached to one immutable Dataset version, which keeps the PG base and its recovery state atomically bound.

**Why the journal file exists — it is not disposable upload metadata:**
- On a fresh control host, `DatasetRecoveryStore.__init__()` reads the exact pinned `checkpoint.journal` file from the published Dataset version with `publisher.read_control()`.
- `DatasetRecoveryStore._import()` validates the journal codec, manifest/control bindings, object keys, per-object size and tokens, then reconstructs `rkb_dataset_recovery_objects` in the new host's private SQLite queue.
- This is how the RKB recovery/control state is reconstructed after loss/replacement of the local control disk. Removing the journal artifact without replacing that durability source would lose operation/outcome/control state on a new host.
- The current operational contract says Kaggle Dataset is the primary versioned PG/recovery baseline and Yandex is the independent weekly backup; the historical S3 snapshot/recovery path is a legacy adapter, not permission to silently move the primary recovery journal back to online S3. Weekly Yandex is not an adequate replacement for the current Dataset checkpoint boundary.

**Why the obvious “just add the file through the API” shortcut is not a free bypass:**
- Kaggle's current API exposes `create_dataset_version` with file `content` bytes, while the supported CLI version command takes a local folder containing the updated files and metadata. References: [Kaggle API Dataset methods](https://www.kaggle.com/docs/mcp) and [official Kaggle CLI Dataset commands](https://github.com/Kaggle/kaggle-cli/blob/main/docs/datasets.md).
- RKB already uses the direct official SDK `create_dataset_version` path. It first uploads large bytes to Kaggle's signed blob URL and then attaches the returned opaque tokens. Using inline content bytes would still transfer the same bytes to Kaggle and may materialize them in the MCP/API request; it does not eliminate the data movement. Using the CLI would require the files to exist in a local upload directory and must not cause the 8.9 GB PG archive to be downloaded from the notebook to MCP merely to re-upload it.
- A separate Dataset is possible, but it would split one currently atomic recovery checkpoint into two provider resources. A safe design would need a composite pin `(pg_dataset_ref, pg_version, journal_dataset_ref, journal_version, journal_manifest_sha)`; publish and read back the journal version first, publish the PG version referencing that exact journal version second, and only promote the composite pointer after both are READY and exact-readback verified. Crashes can leave orphan journal versions (safe but requiring retention), and mismatched pins must never be treated as Saved. A separate Dataset does not by itself reduce bytes or memory; it only helps if journal and PG checkpoint lifecycles are deliberately decoupled.
- Therefore, the preferred immediate consistency model remains **one Dataset version per saved checkpoint**, unless measured size/cadence demonstrates a compelling reason to split it.

**A further memory issue found beyond PR #980:**
- `KaggleDatasetPublisher.read_control()` downloads a complete control file into `BytesIO` and returns `getvalue()`.
- Fresh-host `DatasetRecoveryStore.__init__()` then holds the complete journal bytes and `_import()` uses `json.loads()` and builds an in-memory object dictionary before inserting into SQLite.
- The promotion path also calls `read_control(checkpoint.journal)` for the whole file and parses/inspects its contents before advancing the local recovery pointer.
- Consequently, PR #980 fixes the periodic writer's bypass of the original streaming serializer, but it does not yet establish a bounded-memory guarantee for the complete lifecycle `build → upload → Dataset version → readback → import/promote`. It must remain a narrow fix candidate, not be labelled full production repair.

**Recommended architecture direction for the next implementation:**
1. Keep one atomic Dataset version binding the PG archive, base manifest, source control and recovery state.
2. Replace the monolithic JSON recovery export with a streamable, disk-backed recovery artifact: first candidate is a minimal standalone SQLite snapshot (or bounded framed/chunked records) containing only the exact recovery objects/tokens needed for the pinned checkpoint. Do not copy the whole live RKB control DB.
3. Build that artifact row-by-row from the existing SQLite queue; stream upload to the existing signed Kaggle blob URL; read it back to a private temp file with incremental size/SHA verification; validate schema/integrity; import into the destination SQLite queue with bounded batches/transactions. Promotion must compare exact rows/tokens/coverage without `BytesIO`, `json.loads(whole_file)`, or building a second full in-memory dictionary.
4. Keep the existing immutable checkpoint identity, exact PG sequence/generation binding, writer fencing, publication intent, remote readback and pointer promotion. A format change must be versioned and backward-compatible with existing `rkb.dataset-journal.v1` checkpoints.
5. Consider immutable delta/segment files or a separate journal Dataset only after measuring real journal bytes, row count, growth rate, upload/readback time and peak RSS. Any delta chain must have a bounded compaction/recovery path and exact pinned predecessor chain; any separate Dataset needs the composite two-resource promotion described above.

**What is still UNKNOWN / not measured:**
- The current live journal-control file's actual size, object count and per-object size distribution were not obtained in this review. A direct Kaggle `datasets.get` call was denied by the connected Kaggle app (`datasets.get` permission); the DevCoveer host tunnel also remained unavailable from the preceding window. Do not invent a current file size or claim the local queue is measured.
- We have not run a real Kaggle proof that file-only Dataset version updates preserve untouched files across versions; do not rely on that assumption for a delta-file design until verified with a disposable private test Dataset and exact file listing/readback.
- No production code, Dataset version, recovery pointer, Kaggle notebook, controller or live run was changed by this architecture review.

**Decision for the immediate work:** keep PR #980 open as a tested narrow WorkCycle writer fix, but leave it draft and do not deploy it as the whole solution. The next code change should target the complete bounded journal artifact lifecycle, after obtaining the missing size/cadence inventory from the restored host. Production remains **NOT FIXED / NOT ACCEPTED** until the same-run Dataset version is READY, its exact archive and recovery artifact bytes/SHA are read back, the recovery pointer is promoted beyond base_sequence 66843, `dataset_checkpoint_verified` is emitted, and the next frozen target uses that promoted pin.
