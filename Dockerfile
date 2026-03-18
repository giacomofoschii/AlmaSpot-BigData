FROM python:3.9-slim
WORKDIR /app
RUN pip install pandas numpy faker tqdm
COPY src/ /app/src/
ENV PYTHONUNBUFFERED=1
CMD ["sh", "-c", "if [ ! -f datasets/wifi_logs.csv ]; then python src/main/python/generator/data_generator.py; else echo 'File CSV already in ./datasets!'; fi"]
