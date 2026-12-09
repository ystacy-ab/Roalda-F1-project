# Розгортання застосунку в Databricks Apps

Відповідальна: Дарина. Почати можна лише після того, як Анастасія Я. зробить `bundle deploy` і перший успішний прогін job:
застосунок читає таблиці, які створює job.

## Що вже перевірено локально

- Усі 7 сторінок працюють у двох режимах: із локальних Delta-файлів і через SQL так, як це робитиме warehouse
  (SQL-warehouse емулювався DuckDB над тими самими таблицями). Перевірено 190 гонок у Tyre degradation,
  32 траси, 178 гонок у Strategy simulator і Race review, усі сесії в Driver duel. Помилок 0.
- `app/data.py` готовий до повних даних:
  - одне з'єднання з warehouse на весь процес із перепідключенням;
  - екранування рядків у SQL;
  - `exists()` справді перевіряє таблиці через `SHOW TABLES` (раніше завжди повертав `True`);
  - нові `distinct=True` і `count_by()`, щоб агрегувати на стороні warehouse.
- Driver duel тягне з `silver.telemetry` лише два вибрані кола і 8 потрібних колонок. Раніше тягнув усі кола обох
  пілотів у всіх 19 колонках: на кваліфікації це в ~8 разів менше рядків, на гонці в ~50 разів.
- Tyre degradation, Race review і Data quality більше не читають великі таблиці повністю.
- Streamlit закріплено на `<1.69`: новіші версії прибирають `use_container_width`, який використовують сторінки.

## Кроки

1. **SQL warehouse.** У Databricks: SQL → SQL Warehouses → Create (Serverless, розмір 2X-Small або Small,
   auto-stop 10 хв). Скопіювати його ID з URL або зі сторінки Connection details.
2. **ID у бандл.** Передати ID під час розгортання (не комітити):
   ```bash
   databricks bundle deploy -t dev --var="warehouse_id=<ID>"
   ```
   Звідти ID потрапляє в ресурс `warehouse` (`resources/f1lab_app.app.yml`), а `app.yaml` передає його в
   `DATABRICKS_WAREHOUSE_ID`.
3. **Запуск застосунку.**
   ```bash
   databricks bundle run f1lab_app -t dev
   ```
   Або в UI: Compute → Apps → f1-strategy-lab → Deploy.
4. **Права для сервісного принципала застосунку.** Цей крок найчастіше пропускають. На сторінці застосунку є
   Service principal (його application ID). Виконати в SQL editor:
   ```sql
   GRANT USE CATALOG ON CATALOG f1lab TO `<app-service-principal-id>`;
   GRANT USE SCHEMA, SELECT ON SCHEMA f1lab.gold     TO `<app-service-principal-id>`;
   GRANT USE SCHEMA, SELECT ON SCHEMA f1lab.silver   TO `<app-service-principal-id>`;  -- Driver duel: silver.telemetry
   GRANT USE SCHEMA, SELECT ON SCHEMA f1lab.bronze   TO `<app-service-principal-id>`;  -- кольори команд: bronze.drivers
   GRANT USE SCHEMA, SELECT ON SCHEMA f1lab.ml       TO `<app-service-principal-id>`;
   GRANT USE SCHEMA, SELECT ON SCHEMA f1lab.analysis TO `<app-service-principal-id>`;
   GRANT USE SCHEMA, SELECT ON SCHEMA f1lab.ops      TO `<app-service-principal-id>`;
   ```
   Без цього сторінки показують «Run the … task first» або помилку доступу, хоча таблиці є.
5. **Перевірка.** Відкрити URL застосунку і пройти всі 7 сторінок. Готово, коли кожна сторінка показує дані з
   Unity Catalog. На Home має бути більше сезонів і кіл, ніж локально.

## Швидкість Driver duel на повній телеметрії

`silver.telemetry` партиціонована за `season, round`, тож warehouse читає одну подію. Щоб він не сканував усю подію
заради двох кіл, попросити Анастасію Л. додати після запису silver-телеметрії (або виконати разово):

```sql
OPTIMIZE f1lab.silver.telemetry ZORDER BY (session, driver, lap_number);
```

Як перевірити: вибрати практику 2018 року, гонку 2022 і кваліфікацію 2026. Перше завантаження кола має тривати
кілька секунд, повторне миттєве (спрацьовує кеш на 10 хв). Якщо повільно, подивитися в Query History warehouse,
скільки файлів прочитано.

## Strategy simulator і Race review на повних даних

Після повного прогону задачі `strategy` перевірити гонки 2018, 2022 і 2026. Що помітно вже на поточних даних
(передати Тетяні й Анастасії Л., на демо цих гонок уникати):

- **Червоний прапор рахується як піт-стоп.** Приклад: British GP 2022, де всі змінили шини на 1-му колі під червоним
  прапором. Через це «вартість» фактичних стратегій роздута на 25–40 с.
- **Модель не враховує, що в Монако неможливо обганяти.** Приклад: Monaco 2019, де за моделлю переможець Hamilton
  «втратив» 168 с.
- **У більшості гонок жоден пілот не їде за рекомендованою послідовністю компаундів.** Це треба вміти пояснити на
  захисті.

## Запасний варіант

Якщо Databricks недоступний, запустити локально з репозиторію:

```bash
pip install -e ".[app]"
streamlit run app/Home.py
```

Без `DATABRICKS_WAREHOUSE_ID` застосунок читає `data/lake`. Перевірити це на ноутбуці, з якого буде демо,
**за день до захисту**.
