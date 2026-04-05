# Практическая работа 1. Обработка и анализ данных с использованием Apache Spark

## Вариант 13: Анализ оттока подписчиков (Churn Analysis)

### Описание задачи
Анализ данных подписчиков сервиса для выявления факторов оттока клиентов, расчета метрик LTV (Lifetime Value) по когортам и построения воронки конверсии.

### Бизнес-цель
Определить основные причины оттока подписчиков и разработать рекомендации по удержанию клиентов на основе анализа их поведения и характеристик.

### Источник данных
Датасет: Telco Customer Churn Dataset
- Источник: [Kaggle - Telco Customer Churn](https://www.kaggle.com/datasets/blastchar/telco-customer-churn)
- Описание: Данные о клиентах телекоммуникационной компании с информацией об услугах, демографии и факте оттока

**Как получить данные:**
1. Скачайте датасет с Kaggle по ссылке выше
2. Переименуйте файл в `telco_churn.csv`
3. Поместите в папку `data/`
4. Или запустите скрипт генерации: `python scripts/generate_sample_data.py`

### Структура проекта
```
7134056/
├── README.md                 # Описание проекта
├── data/                     # Данные
│   └── telco_churn.csv      # Исходный датасет
├── notebooks/
│   └── lab_01.ipynb         # Основной Jupyter Notebook с решением
├── scripts/
│   └── hdfs_setup.sh        # Скрипты для настройки HDFS
├── screenshots/             # Скриншоты выполнения
└── Report.md                # Отчет о выполнении работы
```

### Технологический стек
- Apache Hadoop 3.x (HDFS)
- Apache Spark 3.4.3
- PySpark
- Python 3.12+
- Jupyter Notebook
- Matplotlib, Seaborn для визуализации

### Инструкция по запуску

#### 1. Подготовка окружения
```bash
# Вход под пользователем hadoop
sudo su - hadoop

# Запуск кластера Hadoop
start-dfs.sh
start-yarn.sh

# Проверка запуска
jps
```

#### 2. Настройка HDFS
```bash
# Создание директорий
hdfs dfs -mkdir -p /user/hadoop/lab_01/input
hdfs dfs -chmod 775 /user/hadoop/lab_01

# Загрузка данных
hdfs dfs -put data/telco_churn.csv /user/hadoop/lab_01/input/

# Проверка
hdfs dfs -ls /user/hadoop/lab_01/input/
```

#### 3. Запуск анализа
```bash
# Запуск Jupyter Notebook
jupyter notebook notebooks/lab_01.ipynb
```

#### 4. Завершение работы
```bash
stop-yarn.sh
stop-dfs.sh
```

### Веб-интерфейсы мониторинга
- HDFS NameNode: http://localhost:9870
- YARN ResourceManager: http://localhost:8088

### Выполненные задания

#### Задание 1: HDFS + Spark Core
- Загрузка данных в HDFS
- Очистка данных (обработка NULL, дубликатов)
- Разделение на активных и ушедших клиентов
- Базовая агрегация по группам

#### Задание 2: Spark SQL
- Расчет LTV (Lifetime Value) для когорт пользователей
- Анализ факторов оттока
- Сегментация клиентов по характеристикам
- Расчет метрик удержания (Retention Rate)

#### Задание 3: Визуализация
- Воронка конверсии и оттока подписчиков (Funnel chart)
- Распределение LTV по когортам
- Факторы влияния на отток
- Временные тренды оттока

## Дополнительные материалы

- [QUICKSTART.md](QUICKSTART.md) - Быстрый старт для начала работы
- [COMMANDS.md](COMMANDS.md) - Справочник всех команд Hadoop/Spark
- [TIPS.md](TIPS.md) - Советы по выполнению и решение проблем
- [PROJECT_STRUCTURE.md](PROJECT_STRUCTURE.md) - Подробная структура проекта
- [EXPECTED_RESULTS.md](EXPECTED_RESULTS.md) - Ожидаемые результаты для самопроверки

## Автор
Студент группы [номер группы]  
Дата выполнения: Апрель 2026

## Лицензия
Этот проект создан в образовательных целях для выполнения практической работы по курсу "Бизнес-информатика".
