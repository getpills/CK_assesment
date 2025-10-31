
# Инструкция по запуску:

## Создать kafka топики:
new_scenarios, runner_tasks2(количество партиций = количество раннеров), inference_frames

## Postgres
Запустить postgres-контейнер с данными как в init_sql.py    
Запустить init_sql.py для создания таблицы

## Установить зависимости
pip install -r requirements.txt

## Загрузить resnet-18 
Скачать https://download.pytorch.org/models/resnet18-f37072fd.pth 
и положить в папку с проектом.


## Запустить каждый файл 
api.py, orchestra.py, runner1.py, runner2.py (runnerов можно больше, главное выделить партиции в топике runner_tasks2), inference.py

