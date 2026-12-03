import json
from decimal import Decimal
from time import sleep

import pendulum
import requests
from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.python import get_current_context
from sqlalchemy import text


API_BASE_URL = "https://fakestoreapi.com"


def fetch_rows(resource: str) -> list[dict]:
    delay = get_current_context()["params"]["capture_delay_seconds"]
    if delay:
        sleep(delay)

    with requests.get(f"{API_BASE_URL}/{resource}", timeout=(5, 20)) as response:
        response.raise_for_status()
        rows = response.json(parse_float=Decimal)

    if not isinstance(rows, list):
        raise ValueError(f"Esperava uma lista de registros para /{resource}.")

    return rows


def write_rows(statement: str, rows: list[dict]) -> int:
    from airflow.settings import engine

    if rows:
        with engine.begin() as connection:
            connection.execute(text(statement), sorted(rows, key=lambda row: row["id"]))

    return len(rows)


@dag(
    dag_id="marketplace_pipeline",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 2, tz="America/Sao_Paulo"),
    catchup=False,
    max_active_runs=5,
    max_active_tasks=15,
    params={"capture_delay_seconds": Param(0, type="integer", minimum=0)},
)
def marketplace_pipeline():
    @task
    def load_users() -> int:
        rows = [
            {"id": user["id"], "username": user["username"]}
            for user in fetch_rows("users")
        ]
        return write_rows(
            """
            INSERT INTO marketplace.users (id, username)
            VALUES (:id, :username)
            ON CONFLICT (id) DO UPDATE SET username = EXCLUDED.username
            """,
            rows,
        )

    @task
    def load_products() -> int:
        rows = [
            {
                "id": product["id"],
                "title": product["title"],
                "category": product["category"],
                "price": product["price"],
            }
            for product in fetch_rows("products")
        ]
        return write_rows(
            """
            INSERT INTO marketplace.products (id, title, category, price)
            VALUES (:id, :title, :category, :price)
            ON CONFLICT (id) DO UPDATE SET
                title = EXCLUDED.title,
                category = EXCLUDED.category,
                price = EXCLUDED.price
            """,
            rows,
        )

    @task
    def load_carts() -> int:
        rows = [
            {
                "id": cart["id"],
                "user_id": cart["userId"],
                "cart_date": cart["date"],
                "items": json.dumps([
                    {"productId": item["productId"], "quantity": item["quantity"]}
                    for item in cart["products"]
                ]),
            }
            for cart in fetch_rows("carts")
        ]
        return write_rows(
            """
            INSERT INTO marketplace.carts (id, user_id, cart_date, items)
            VALUES (:id, :user_id, :cart_date, CAST(:items AS jsonb))
            ON CONFLICT (id) DO UPDATE SET
                user_id = EXCLUDED.user_id,
                cart_date = EXCLUDED.cart_date,
                items = EXCLUDED.items
            """,
            rows,
        )

    load_users()
    load_products()
    load_carts()


marketplace_pipeline()
