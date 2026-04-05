#!/usr/bin/env python3
"""
Скрипт для генерации синтетических данных о клиентах
Используется как альтернатива, если нет доступа к Kaggle
"""

import pandas as pd
import numpy as np
from datetime import datetime

# Установка seed для воспроизводимости
np.random.seed(42)

# Количество записей
n_records = 7043

print("Генерация синтетических данных о клиентах...")

# Генерация данных
data = {
    'customerID': [f'{i:04d}-ABCDE' for i in range(1, n_records + 1)],
    'gender': np.random.choice(['Male', 'Female'], n_records),
    'SeniorCitizen': np.random.choice([0, 1], n_records, p=[0.84, 0.16]),
    'Partner': np.random.choice(['Yes', 'No'], n_records, p=[0.48, 0.52]),
    'Dependents': np.random.choice(['Yes', 'No'], n_records, p=[0.30, 0.70]),
    'tenure': np.random.randint(0, 73, n_records),
    'PhoneService': np.random.choice(['Yes', 'No'], n_records, p=[0.90, 0.10]),
    'MultipleLines': np.random.choice(['Yes', 'No', 'No phone service'], n_records, p=[0.42, 0.48, 0.10]),
    'InternetService': np.random.choice(['DSL', 'Fiber optic', 'No'], n_records, p=[0.34, 0.44, 0.22]),
    'OnlineSecurity': np.random.choice(['Yes', 'No', 'No internet service'], n_records, p=[0.28, 0.50, 0.22]),
    'OnlineBackup': np.random.choice(['Yes', 'No', 'No internet service'], n_records, p=[0.34, 0.44, 0.22]),
    'DeviceProtection': np.random.choice(['Yes', 'No', 'No internet service'], n_records, p=[0.34, 0.44, 0.22]),
    'TechSupport': np.random.choice(['Yes', 'No', 'No internet service'], n_records, p=[0.29, 0.49, 0.22]),
    'StreamingTV': np.random.choice(['Yes', 'No', 'No internet service'], n_records, p=[0.38, 0.40, 0.22]),
    'StreamingMovies': np.random.choice(['Yes', 'No', 'No internet service'], n_records, p=[0.39, 0.39, 0.22]),
    'Contract': np.random.choice(['Month-to-month', 'One year', 'Two year'], n_records, p=[0.55, 0.21, 0.24]),
    'PaperlessBilling': np.random.choice(['Yes', 'No'], n_records, p=[0.59, 0.41]),
    'PaymentMethod': np.random.choice(
        ['Electronic check', 'Mailed check', 'Bank transfer (automatic)', 'Credit card (automatic)'],
        n_records, p=[0.34, 0.23, 0.22, 0.21]
    ),
}

# Генерация MonthlyCharges (зависит от услуг)
base_charge = 20
data['MonthlyCharges'] = base_charge + np.random.uniform(0, 80, n_records)
data['MonthlyCharges'] = np.round(data['MonthlyCharges'], 2)

# Генерация TotalCharges (зависит от tenure и MonthlyCharges)
data['TotalCharges'] = data['MonthlyCharges'] * np.array(data['tenure'])
data['TotalCharges'] = np.round(data['TotalCharges'], 2)

# Для новых клиентов (tenure=0) TotalCharges может быть пустым
for i in range(n_records):
    if data['tenure'][i] == 0:
        data['TotalCharges'][i] = ' '  # Имитация пропущенных значений

# Генерация Churn (зависит от tenure и контракта)
churn_prob = []
for i in range(n_records):
    prob = 0.5  # базовая вероятность
    
    # Влияние tenure
    if data['tenure'][i] < 12:
        prob += 0.2
    elif data['tenure'][i] > 48:
        prob -= 0.3
    
    # Влияние контракта
    if data['Contract'][i] == 'Month-to-month':
        prob += 0.15
    elif data['Contract'][i] == 'Two year':
        prob -= 0.25
    
    # Влияние способа оплаты
    if data['PaymentMethod'][i] == 'Electronic check':
        prob += 0.1
    
    churn_prob.append(max(0, min(1, prob)))  # ограничение [0, 1]

data['Churn'] = np.random.choice(['Yes', 'No'], n_records, p=[
    [p, 1-p] for p in churn_prob
])

# Создание DataFrame
df = pd.DataFrame(data)

# Сохранение в CSV
output_path = '../data/telco_churn.csv'
df.to_csv(output_path, index=False)

print(f"Данные успешно сгенерированы: {output_path}")
print(f"Количество записей: {len(df)}")
print(f"Процент оттока: {(df['Churn'] == 'Yes').sum() / len(df) * 100:.2f}%")
print("\nПервые 5 строк:")
print(df.head())
