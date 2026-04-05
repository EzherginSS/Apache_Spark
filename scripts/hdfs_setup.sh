#!/bin/bash

# Скрипт для настройки HDFS и загрузки данных
# Практическая работа 1 - Вариант 13

echo "=== Настройка HDFS для лабораторной работы 1 ==="
echo ""

# Проверка, что мы под пользователем hadoop
if [ "$USER" != "hadoop" ]; then
    echo "Ошибка: Скрипт должен выполняться от пользователя hadoop"
    echo "Выполните: sudo su - hadoop"
    exit 1
fi

# Запуск кластера Hadoop
echo "1. Запуск кластера Hadoop..."
start-dfs.sh
sleep 5
start-yarn.sh
sleep 5

# Проверка запуска
echo ""
echo "2. Проверка запущенных процессов:"
jps

# Создание директорий в HDFS
echo ""
echo "3. Создание директорий в HDFS..."
hdfs dfs -mkdir -p /user/hadoop/lab_01/input
hdfs dfs -mkdir -p /user/hadoop/lab_01/output

# Настройка прав доступа
echo ""
echo "4. Настройка прав доступа..."
hdfs dfs -chmod 775 /user/hadoop/lab_01

# Проверка созданных директорий
echo ""
echo "5. Проверка структуры директорий:"
hdfs dfs -ls /user/hadoop/

# Загрузка данных (если файл существует)
DATA_FILE="../data/telco_churn.csv"
if [ -f "$DATA_FILE" ]; then
    echo ""
    echo "6. Загрузка данных в HDFS..."
    hdfs dfs -put $DATA_FILE /user/hadoop/lab_01/input/
    echo "Данные загружены успешно!"
else
    echo ""
    echo "6. Файл данных не найден: $DATA_FILE"
    echo "Скачайте датасет и поместите его в папку data/"
fi

# Проверка загруженных данных
echo ""
echo "7. Проверка загруженных данных:"
hdfs dfs -ls /user/hadoop/lab_01/input/

echo ""
echo "=== Настройка завершена ==="
echo ""
echo "Веб-интерфейсы:"
echo "  HDFS NameNode: http://localhost:9870"
echo "  YARN ResourceManager: http://localhost:8088"
echo ""
echo "Для остановки кластера выполните:"
echo "  stop-yarn.sh"
echo "  stop-dfs.sh"
