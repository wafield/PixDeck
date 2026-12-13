FROM python:3.12-slim

ENV TZ=America/Los_Angeles \
    PYTHONUNBUFFERED=1 \
    PYTHONUTF8=1

WORKDIR /app
COPY . /app

EXPOSE 8099

CMD ["python", "-X", "utf8", "-u", "pixbar_panel.py", "--host", "0.0.0.0", "--port", "8099"]
