import requests
import psycopg2
import ast
import logging
import datetime
import os
import glob
import gspread
import smtplib
import ssl

from email.message import EmailMessage



# ==============================
# 1. НАСТРОЙКА ЛОГИРОВАНИЯ
# ==============================

log_dir = 'logs'
os.makedirs(log_dir, exist_ok=True)

today = datetime.date.today()
log_file = os.path.join(log_dir, f'log_{today}.txt')

# Удаляем логи старше 3 дней
for file in glob.glob(os.path.join(log_dir, 'log_*.txt')):
    filename = os.path.basename(file)

    try:
        file_date = datetime.datetime.strptime(
            filename.replace('log_', '').replace('.txt', ''),
            '%Y-%m-%d'
        ).date()

        if file_date < today - datetime.timedelta(days=2):
            os.remove(file)

    except ValueError:
        continue


logging.basicConfig(
    filename=log_file,
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S',
    encoding='utf-8'
)


# ==============================
# 2. ПОЛУЧЕНИЕ ДАННЫХ ИЗ API
# ==============================

url = "https://api.itresume.ru/statistics/"

params = {
    'client': 'Skillfactory',
    'client_key': 'M2MGWS',
    'start': datetime.datetime(2023, 4, 1).strftime('%Y-%m-%d %H:%M:%S'),
    'end': datetime.datetime(2023, 4, 3).strftime('%Y-%m-%d %H:%M:%S')
}

logging.info('Начато скачивание данных из API')

try:
    resp = requests.get(url, params=params, timeout=30)
    resp.raise_for_status()

    logging.info('Скачивание данных из API завершено')

except requests.exceptions.HTTPError:
    logging.error(
        f'Ошибка доступа к API. Status_code: {resp.status_code}'
    )
    raise

except requests.exceptions.RequestException:
    logging.exception('Ошибка при обращении к API')
    raise


# ==============================
# 3. ОБРАБОТКА JSON
# ==============================

try:
    jresp = resp.json()

    jresplst = []

    for x in jresp:

        if 'lti_user_id' not in x or not isinstance(x['lti_user_id'], str):
            continue

        if 'passback_params' not in x:
            continue

        try:
            passback = ast.literal_eval(x['passback_params'])
        except (ValueError, SyntaxError):
            continue

        if not isinstance(passback, dict):
            continue

        if 'oauth_consumer_key' not in passback or not isinstance(passback['oauth_consumer_key'], str):
            continue

        if 'lis_result_sourcedid' not in passback or not isinstance(passback['lis_result_sourcedid'], str):
            continue

        if 'lis_outcome_service_url' not in passback or not isinstance(passback['lis_outcome_service_url'], str):
            continue

        if 'attempt_type' not in x or not isinstance(x['attempt_type'], str):
            continue

        if 'created_at' not in x or not isinstance(x['created_at'], str):
            continue

        if 'is_correct' not in x:
            continue

        jresplst.append({
            'user_id': x['lti_user_id'],
            'oauth_consumer_key': passback['oauth_consumer_key'],
            'lis_result_sourcedid': passback['lis_result_sourcedid'],
            'lis_outcome_service_url': passback['lis_outcome_service_url'],
            'is_correct': x['is_correct'],
            'attempt_type': x['attempt_type'],
            'created_at': x['created_at']
        })

    logging.info(
        f'Обработка JSON завершена. Получено записей: {len(jresplst)}'
    )

except Exception:
    logging.exception('Ошибка при обработке JSON')
    raise


# ==============================
# 4. ПОДКЛЮЧЕНИЕ К POSTGRESQL
# ==============================

connect = None
cursor = None

try:
    connect = psycopg2.connect(
        dbname="_mydb",
        user="user",
        password="1234qwer",
        host="127.0.0.1",
        port="5432"
    )

    cursor = connect.cursor()

    cursor.execute("""
        CREATE TABLE IF NOT EXISTS _MY_TBL (
            user_id varchar(100) not null,
            oauth_consumer_key varchar(500),
            lis_result_sourcedid varchar(500),
            lis_outcome_service_url varchar(500),
            is_correct varchar(50),
            attempt_type varchar(50),
            created_at timestamp
        )
    """)

    connect.commit()

    logging.info('Начато заполнение базы данных')

    insert = '''
        INSERT INTO _MY_TBL (
            user_id,
            oauth_consumer_key,
            lis_result_sourcedid,
            lis_outcome_service_url,
            is_correct,
            attempt_type,
            created_at
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s::timestamp)
    '''

    data = [
        (
            x['user_id'],
            x['oauth_consumer_key'],
            x['lis_result_sourcedid'],
            x['lis_outcome_service_url'],
            x['is_correct'],
            x['attempt_type'],
            x['created_at']
        )
        for x in jresplst
    ]

    cursor.executemany(insert, data)

    connect.commit()

    logging.info(
        f'Заполнение базы данных завершено. Добавлено записей: {len(data)}'
    )

    # ==============================
    # 5. SQL-АГРЕГАЦИЯ
    # ==============================

    cursor.execute("""
        SELECT
            created_at::date AS attempt_date,

            COUNT(*) FILTER (
                WHERE attempt_type = 'submit'
            ) AS total_attempts,

            COUNT(*) FILTER (
                WHERE attempt_type = 'submit'
                  AND is_correct = '1'
            ) AS successful_attempts,

            ROUND(
                100.0 * COUNT(*) FILTER (
                    WHERE attempt_type = 'submit'
                      AND is_correct = '1'
                )
                / NULLIF(
                    COUNT(*) FILTER (
                        WHERE attempt_type = 'submit'
                    ), 0
                ),
                2
            ) AS success_percent,

            COUNT(DISTINCT user_id) FILTER (
                WHERE attempt_type = 'submit'
            ) AS unique_users,

            COUNT(*) FILTER (
                WHERE attempt_type = 'run'
            ) AS total_runs

        FROM _my_tbl

        GROUP BY created_at::date

        ORDER BY attempt_date
    """)

    headers = [column[0] for column in cursor.description]

    uniqres = cursor.fetchall()

    logging.info('SQL-запрос успешно выполнен')

except Exception:
    if connect:
        connect.rollback()

    logging.exception('Ошибка при работе с PostgreSQL')
    raise

finally:
    if cursor:
        cursor.close()

    if connect:
        connect.close()


# ==============================
# 6. ВЫГРУЗКА В GOOGLE SHEETS
# ==============================

try:
    filename = 'mypyproject-517312-2499137cd9a4.json'

    gc = gspread.service_account(
        filename=filename
    )

    url = 'https://docs.google.com/spreadsheets/d/1K-9OYysWjwnhRbpLaekrIh-pjZMhb7bRgFqfQxt-VYA/edit?gid=0#gid=0'

    spreadsheet = gc.open_by_url(url)

    worksheet = spreadsheet.worksheet('Sheet1')

    data = [headers]

    for x in uniqres:
        data.append([
            str(value) if value is not None else ''
            for value in x
        ])

    worksheet.clear()

    worksheet.update(
        range_name='A1',
        values=data
    )

    logging.info('Данные успешно выгружены в Google Sheets')

    print('Данные успешно записаны!')

except Exception:
    logging.exception('Ошибка при выгрузке данных в Google Sheets')
    raise


# ==============================
# 7. ОТПРАВКА EMAIL
# ==============================

print('Введи свою почту')
_mail = input()

print('Введи пароль')
_mail_pass = input()

print('Введи почту получателя')
_rec = input()

smtp_server = "smtp.mail.ru"
port = 465

sender_email = _mail
password = _mail_pass
receiver_email = _rec

msg = EmailMessage()

msg['Subject'] = "Отчет по выгрузке"
msg['From'] = sender_email
msg['To'] = receiver_email

msg.set_content(
    "Привет! Я успешно загрузил данные из API "
    "в базу данных и Google Sheets. Все работает!"
)

context = ssl.create_default_context()

try:
    with smtplib.SMTP_SSL(
        smtp_server,
        port,
        context=context
    ) as server:

        server.login(sender_email, password)
        server.send_message(msg)

    logging.info('Email успешно отправлен')

    print('Письмо успешно отправлено!')

except Exception:
    logging.exception('Ошибка при отправке Email')
    print('Ошибка при отправке письма')