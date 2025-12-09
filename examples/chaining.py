"""Task chaining example for ap-taskqueue."""

from taskqueue import TaskQueue

tq = TaskQueue(broker_url="redis://localhost:6379/0")


@tq.task()
def fetch_data(url: str) -> dict:
    print(f"Fetching data from {url}")
    return {"url": url, "data": [1, 2, 3]}


@tq.task()
def transform(data: dict) -> dict:
    print(f"Transforming: {data}")
    data["transformed"] = True
    return data


@tq.task()
def save(data: dict) -> str:
    print(f"Saving: {data}")
    return "saved"


if __name__ == "__main__":
    # Chain: fetch_data -> transform -> save
    # Each task's result is prepended to the next task's args
    chain = fetch_data.s("https://api.example.com/data") | transform.s() | save.s()
    result = chain.delay()
    print(f"Chain started, first task ID: {result.task_id}")
