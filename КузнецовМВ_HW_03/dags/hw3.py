import logging
from datetime import datetime
from pathlib import Path

from airflow.sdk import DAG, Connection
from airflow.providers.standard.operators.python import PythonOperator
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as f


DATA = '/tmp/data_files'

reports = {
    'query_1': ['q1_1_avg_nights_by_month', 'q1_2_moving_avg_3m',
                'q1_3_max_min_month', 'q1_4_avg_nights_by_room_type'],
    'query_2': ['q2_top3_cancel_months_2025'],
    'query_3': ['q3_1_avg_lead_time_by_month', 'q3_2_lead_time_by_segment'],
    'query_4': ['q4_1_avg_revenue_by_month', 'q4_2_pivot_avg_revenue'],
    'query_5': ['q5_1_repeated_guests_total', 'q5_2_top5_bookings', 'q5_3_top5_vs_avg_median'],
    'query_6': ['q6_1_min_max_date', 'q6_4_daily_occupancy', 'q6_5_summary', 'q6_6_top5_max_min_days']
}


# Шаг 1. Создать Airflow DAG, который будет ежедневно выполнять перечисленные действия
def prepare_data(spark, folder):
    def read_csv(name):
        logging.info(f'Читаем {name}.csv')
        return spark.read.csv(f'{folder}/{name}.csv', header=True, inferSchema=True)

    df = read_csv('bookings')
    df = df.join(read_csv('clients'), 'client_ID', 'left')
    df = df.join(read_csv('meal_plans'), 'meal_plan_id', 'left')
    df = df.join(read_csv('room_types'), 'room_type_id', 'left')

    # Обогащение
    df = df.withColumn('total_nights', f.col('weekend_nights') + f.col('week_nights'))  # Общее количество ночей
    df = df.withColumn('booking_date', f.make_date('year', 'month', 'date'))  # Дата бронирования
    df = df.withColumn('checkin_date', f.date_add('booking_date', f.col('lead_time')))  # Дата заезда
    df = df.withColumn('checkout_date', f.date_add('checkin_date', f.col('total_nights')))  # Дата выезда
    df = df.withColumn('total_guests', f.col('n_adults') + f.col('n_children'))  # Общее количество гостей

    meals = f.col('n_adults') * f.col('price_per_adult') + f.col('n_children') * f.col('price_per_child')
    df = df.withColumn('meal_cost_per_night', meals)  # Стоимость питания за ночь
    price = f.col('avg_room_price') + f.col('meal_cost_per_night') + f.col('car_parking_space')
    df = df.withColumn('total_revenue', price * f.col('total_nights'))  # Общая выручка

    df = df.withColumn('is_canceled', f.when(f.col('status') == 'Canceled', 1).otherwise(0))  # Флаг отмены
    df = df.withColumn('is_not_canceled', f.when(f.col('status') == 'Not_Canceled', 1).otherwise(0))  # Флаг подтверждения
    df = df.withColumn('year_month', f.date_format('booking_date', 'yyyy-MM'))  # Год-месяц
    return df


# Шаг 2. Реализовать аналитические запросы на PySpark

# Запрос 1. Анализ средней продолжительности пребывания
def query_1(df):
    # 1.1. Среднее количество ночей для каждого месяца в разрезе по годам.
    monthly = df.groupBy('year', 'month').agg(f.avg('total_nights').alias('avg_nights'))
    monthly = monthly.orderBy('year', 'month')

    # 1.2. Скользящее среднее за последние 3 месяца для каждого года.
    window = Window.partitionBy('year').orderBy('month').rangeBetween(-2, 0)
    moving = monthly.withColumn('moving_avg_3m', f.round(f.avg('avg_nights').over(window), 2))

    # 1.3. Месяцы с максимальной и минимальной средней продолжительностью за все время
    longest = monthly.orderBy(f.desc('avg_nights'), 'year', 'month').limit(1)
    shortest = monthly.orderBy('avg_nights', 'year', 'month').limit(1)
    extremes = longest.withColumn('type', f.lit('max')).union(shortest.withColumn('type', f.lit('min')))

    # 1.4. Средняя продолжительность бронирования в разрезе типов номеров
    rooms = df.groupBy('room_type').agg(f.round(f.avg('total_nights'), 2).alias('avg_nights'))
    return [monthly, moving, extremes, rooms]


# Запрос 2. ТОП-3 месяца с наибольшим процентом отмененных бронирований в 2025 году
def query_2(df):
    months = df.filter('year = 2025').groupBy('month').agg(
        f.count('*').alias('total_bookings'),
        f.sum('is_canceled').alias('canceled_bookings')
    )

    percent = 100 * f.col('canceled_bookings') / f.col('total_bookings')
    top = months.orderBy(percent.desc(), 'month').limit(3)
    return [top.withColumn('cancel_pct', f.round(percent, 2))]


# Запрос 3. Lead Time
def query_3(df):
    # 3.1. Средний Lead Time для каждого месяца в разрезе по годам
    avg_time = f.round(f.avg('lead_time'), 2).alias('avg_lead_time')
    monthly = df.groupBy('year', 'month').agg(avg_time).orderBy('year', 'month')

    # 3.2. Статистика Lead Time для каждого рыночного сегмента.
    segments = df.groupBy('market_segment').agg(
        f.count('*').alias('bookings'),
        avg_time,
        f.min('lead_time').alias('min_lead_time'),
        f.max('lead_time').alias('max_lead_time')
    )
    return [monthly, segments]


# Запрос 4. Отчет по средней выручке от подтвержденных бронирований
def query_4(df):
    # 4.1. Средняя выручка для каждого месяца в разрезе каждого года.
    avg_revenue = f.round(f.avg('total_revenue'), 2)
    monthly = df.groupBy('year', 'month').agg(avg_revenue.alias('avg_revenue'))

    # 4.2. PIVOT-таблица, где строки = годы, столбцы = месяцы (1–12), значения = средняя выручка за месяц.
    months = list(range(1, 13))
    pivot = df.groupBy('year').pivot('month', months).agg(avg_revenue)
    pivot = pivot.withColumn('year', f.col('year').cast('string'))
    total = df.groupBy().pivot('month', months).agg(avg_revenue)
    total = total.withColumn('year', f.lit('Итого'))
    return [monthly.orderBy('year', 'month'), pivot.orderBy('year').unionByName(total)]


# Запрос 5. Анализ наиболее ценных постоянных гостей отеля с точки зрения генерации выручки и их доли в общем доходе.
def query_5(df):
    # 5.1. Количество бронирований и общая выручка по постоянным гостям (repeated_guest = 1).
    repeated = df.filter('repeated_guest = 1')
    stats = repeated.agg(
        f.count('*').alias('total_bookings'),
        f.round(f.sum('total_revenue'), 2).alias('revenue_sum'),
        f.round(f.avg('total_revenue'), 2).alias('avg_revenue'),
        f.round(f.median('total_revenue'), 2).alias('median_revenue')
    )
    total = stats.select('total_bookings', f.col('revenue_sum').alias('total_revenue'))

    # 5.2. Топ-5 бронирований с наибольшей выручкой и их доля.
    top = repeated.orderBy(f.desc('total_revenue'), 'ID').limit(5)
    top = top.select('ID', 'client_ID', 'client_name', f.round('total_revenue', 2).alias('total_revenue'))
    values = stats.first()
    top = top.withColumn('revenue_sum', f.lit(values['revenue_sum']))
    top = top.withColumn('avg_revenue', f.lit(values['avg_revenue']))
    top = top.withColumn('median_revenue', f.lit(values['median_revenue']))
    share = f.col('total_revenue') / f.col('revenue_sum') * 100
    bookings = top.select('ID', 'client_ID', 'client_name', 'total_revenue', f.round(share, 2).alias('share_pct'))

    # 5.3. Выручка у топ-5 со средними и медианными значениями
    comparison = top.select('ID', 'total_revenue', 'avg_revenue', 'median_revenue')
    comparison = comparison.withColumn('times_avg', f.round(f.col('total_revenue') / f.col('avg_revenue'), 2))
    comparison = comparison.withColumn('times_median', f.round(f.col('total_revenue') / f.col('median_revenue'), 2))
    return [total, bookings, comparison]


# Запрос 6. Ежедневный отчет о занятости отеля, включая дни с нулевой загрузкой, с расчетом процента заполняемости
def query_6(df):
    # 6.1. Минимальная и максимальная дата в данных
    dates = df.agg(f.min('checkin_date').alias('min_date'), f.max('checkout_date').alias('max_date'))

    # 6.2. Таблица, которая будет состоять из всех дат с 2022-01-01 по 2026-12-12.
    calendar = df.sparkSession.sql("""
        SELECT explode(sequence(DATE '2022-01-01', DATE '2026-12-12')) AS day
    """)

    # 6.3. Количество гостей на каждый день.
    nights = f.sequence('checkin_date', f.date_sub('checkout_date', 1))
    guests = df.filter('total_nights > 0').withColumn('day', f.explode(nights))
    guests = guests.groupBy('day').agg(f.sum('total_guests').alias('guests'))
    daily = calendar.join(guests, 'day', 'left').fillna({'guests': 0})

    # 6.4. Процент загрузки для каждого дня, если известно, что общая вместимость отеля 300 человек.
    daily = daily.withColumn('occupancy_pct', f.round(f.col('guests') * 100 / 300, 2))

    # 6.5. Агрегированные показатели за весь период
    summary = daily.agg(
        f.round(f.avg('guests'), 2).alias('avg_guests_per_day'),
        f.round(f.avg('guests') * 100 / 300, 2).alias('avg_occupancy_pct'),
        f.max('guests').alias('max_guests'),
        f.min('guests').alias('min_guests'),
        f.sum(f.when(f.col('guests') == 0, 1).otherwise(0)).alias('empty_days')
    )

    # 6.6. Дни с максимальной и минимальной загрузкой
    occupied = daily.filter('guests > 0')
    high = occupied.orderBy(f.desc('guests'), 'day').limit(5).withColumn('type', f.lit('max'))
    low = occupied.orderBy('guests', 'day').limit(5).withColumn('type', f.lit('min'))
    return [dates, daily.orderBy('day'), summary, high.union(low)]


def run_job(spark, job, folder):
    prepared = f'{folder}/output/prepared_bookings'

    if job == 'prepare_data':
        df = prepare_data(spark, folder)
        df.write.mode('overwrite').csv(prepared, header=True)
        logging.info(f'Бронирования сохранены в {prepared}')
        return

    df = spark.read.csv(prepared, header=True, inferSchema=True)
    confirmed = df.filter('is_not_canceled = 1')  # Только подтвержденные

    if job == 'query_1':
        tables = query_1(confirmed)
    elif job == 'query_2':
        tables = query_2(df)
    elif job == 'query_3':
        tables = query_3(confirmed)
    elif job == 'query_4':
        tables = query_4(confirmed)
    elif job == 'query_5':
        tables = query_5(df)
    elif job == 'query_6':
        tables = query_6(confirmed)

    # Шаг 2. Сохраняем каждую таблицу в отдельный CSV.
    for i in range(len(tables)):
        name = reports[job][i]
        path = f'{folder}/output/{job}/{name}'

        tables[i].coalesce(1).write.mode('overwrite').csv(path, header=True)

        logging.info(f'Сохранён отчёт {name}')


# Шаг 3. Проверяем, что в каждом отчёте есть строки
def has_data(folder):
    for path in folder.glob('part-*.csv'):
        with open(path, encoding='utf-8') as file:
            file.readline()
            if file.readline().strip():
                return True
    return False


def check_results():
    errors = []

    for query, names in reports.items():
        for name in names:
            report = f'{query}/{name}'
            folder = Path(DATA) / 'output' / report

            if has_data(folder):
                logging.info(f'{report} - данные есть')
            else:
                logging.error(f'{report} - нет файла или строк')
                errors.append(report)

    if errors:
        logging.info('Нет данных: ' + ', '.join(errors))
        raise

    logging.info('Все отчёты проверены')


# Шаг 4. Записываем в лог итоговый статус запуска DAG.
def success(context):
    logging.info(f"hotel_bookings успешно завершён, запуск {context['run_id']}")


def failure(context):
    logging.error(f"hotel_bookings завершён с ошибкой, запуск {context['run_id']}")

# Создание SparkSession
def run_spark(**context):
    job = context['task'].task_id
    connection = Connection.get('spark_default')

    spark = SparkSession.builder \
        .appName(job) \
        .master(connection.host) \
        .getOrCreate()

    logging.info(f'Запуск задачи {job}')

    try:
        run_job(spark, job, DATA)
        logging.info(f'Задача {job} выполнена успешно')
    except Exception:
        logging.error(f'Ошибка при выполнении задачи {job}')
        raise
    finally:
        spark.stop()

default_args = {
    'owner': 'airflow',
    'retries': 1
}

with DAG(
    dag_id='hotel_bookings',
    default_args=default_args,
    description='Анализ бронирований отеля',
    start_date=datetime(2026, 12, 18),
    schedule='@daily',
    catchup=False,
    max_active_runs=1,
    on_success_callback=success,
    on_failure_callback=failure
) as dag:

    # Подготовка данных
    prepare = PythonOperator(
        task_id='prepare_data',
        python_callable=run_spark
    )

    # Запуск шести параллельных задач
    queries = []

    for name in reports:
        queries.append(PythonOperator(
            task_id=name,
            python_callable=run_spark
        ))

    check = PythonOperator(
        task_id='check_results',
        python_callable=check_results
    )

    prepare >> queries >> check
