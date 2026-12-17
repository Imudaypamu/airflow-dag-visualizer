import pendulum
from airflow.decorators import dag, task


@dag(schedule="@hourly", start_date=pendulum.datetime(2024, 1, 1, tz="UTC"), catchup=False, tags=["clickstream"])
def clickstream_hourly():
    @task
    def extract(source: str) -> list:
        return []

    @task
    def merge(a: list, b: list) -> list:
        return a + b

    @task(retries=3)
    def transform(rows: list) -> list:
        return rows

    @task.branch
    def has_data(rows: list) -> str:
        return "load" if rows else "skip"

    @task
    def load(rows: list) -> None:
        pass

    @task
    def skip() -> None:
        pass

    web = extract.override(task_id="extract_web")("web")
    app = extract.override(task_id="extract_app")("app")
    rows = transform(merge(web, app))
    branch = has_data(rows)
    branch >> [load(rows), skip()]


clickstream_hourly()
