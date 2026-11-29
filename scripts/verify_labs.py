#!/usr/bin/env python3
"""
Автоматизированный скрипт проверки лабораторных работ №2-7
против запущенного стека Docker Compose (http://localhost).
"""

import json
import sys
import time
import urllib.error
import urllib.request

BASE_URL = "http://localhost"


def request(method: str, path: str, body=None, headers=None):
    url = f"{BASE_URL}{path}"
    hdrs = {"Content-Type": "application/json"}
    if headers:
        hdrs.update(headers)
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            raw = resp.read().decode("utf-8")
            parsed = json.loads(raw) if raw.startswith("{") or raw.startswith("[") else raw
            return resp.status, dict(resp.headers), parsed
    except urllib.error.HTTPError as err:
        raw = err.read().decode("utf-8")
        try:
            parsed = json.loads(raw)
        except Exception:
            parsed = raw
        return err.code, dict(err.headers), parsed


def main():
    suffix = str(int(time.time()))
    user_email = f"user_{suffix}@example.com"
    admin_email = f"admin_{suffix}@example.com"

    print("=== [Lab 7 & Lab 2] Регистрация и вход (user + admin) ===")
    status, _, _ = request("POST", "/auth/register", {
        "email": user_email,
        "username": f"user_{suffix}",
        "password": "userpass123",
        "role": "user",
    })
    assert status == 201, f"User register failed: {status}"

    status, _, _ = request("POST", "/auth/register", {
        "email": admin_email,
        "username": f"admin_{suffix}",
        "password": "adminpass123",
        "role": "admin",
    })
    assert status == 201, f"Admin register failed: {status}"

    status, hdrs, login_user = request("POST", "/auth/login", {
        "email": user_email,
        "password": "userpass123",
    })
    assert status == 200 and "access_token" in login_user, f"User login failed: {status}"
    user_token = login_user["access_token"]
    user_id = login_user["user"]["id"]
    print("RateLimit headers on login:", {k: v for k, v in hdrs.items() if "RateLimit" in k})

    status, _, login_admin = request("POST", "/auth/login", {
        "email": admin_email,
        "password": "adminpass123",
    })
    assert status == 200 and "access_token" in login_admin, f"Admin login failed: {status}"
    admin_token = login_admin["access_token"]

    # Lab 2: /me & Lab 7: 401 check
    status, _, _ = request("GET", "/auth/me")
    assert status == 401, f"Expected 401 without token, got {status}"
    status, _, me = request("GET", "/auth/me", headers={"Authorization": f"Bearer {user_token}"})
    assert status == 200 and me["id"] == user_id, f"/auth/me failed: {status}"

    # Lab 7: RBAC checks (403 for user, 200 for admin)
    status, _, _ = request(
        "POST",
        "/catalog/products",
        {"name": "Forbidden Item", "price": 99.0},
        headers={"Authorization": f"Bearer {user_token}"},
    )
    assert status == 403, f"Expected 403 for user creating product, got {status}"

    status, _, created_prod = request(
        "POST",
        "/catalog/products",
        {"name": "Admin Verified Product", "price": 250.0},
        headers={"Authorization": f"Bearer {admin_token}"},
    )
    assert status == 200, f"Expected 200 for admin creating product, got {status}"
    print("RBAC verified: user->403, admin->200")

    print("\n=== [Lab 2] Проверка балансировки Catalog (instance_id) ===")
    seen_instances = []
    for _ in range(4):
        status, _, res = request(
            "GET",
            "/catalog/products",
            headers={"Authorization": f"Bearer {user_token}"},
        )
        assert status == 200
        seen_instances.append(res["instance_id"])
    print("Catalog instances:", seen_instances)
    assert len(set(seen_instances)) >= 2, "Expected alternation between catalog-1 and catalog-2"

    print("\n=== [Lab 4 & Lab 6] Saga + Event Sourcing + CQRS + Analytics ===")
    status, _, order_ok = request(
        "POST",
        "/orders",
        {
            "userId": user_id,
            "items": [{"productId": "prod-1", "quantity": 2}, {"productId": "prod-2", "quantity": 1}],
            "totalAmount": 1500.0,
        },
        headers={"Authorization": f"Bearer {user_token}"},
    )
    assert status == 201, f"Create order failed: {status}"
    ok_id = order_ok["orderId"]

    status, _, order_fail = request(
        "POST",
        "/orders",
        {
            "userId": user_id,
            "items": [{"productId": "prod-1", "quantity": 1}],
            "totalAmount": -100.0,
        },
        headers={"Authorization": f"Bearer {user_token}"},
    )
    assert status == 201, f"Create failing order failed: {status}"
    fail_id = order_fail["orderId"]

    time.sleep(3)

    status, _, ok_read = request("GET", f"/orders/{ok_id}", headers={"Authorization": f"Bearer {user_token}"})
    assert status == 200 and ok_read["status"] in {"CONFIRMED", "PAID"}, f"Expected CONFIRMED, got {ok_read}"

    status, _, fail_read = request("GET", f"/orders/{fail_id}", headers={"Authorization": f"Bearer {user_token}"})
    assert status == 200 and fail_read["status"] == "CANCELLED", f"Expected CANCELLED compensation, got {fail_read}"
    print("Saga & CQRS verified: ok_order=", ok_read["status"], "fail_order=", fail_read["status"])

    status, _, analytics = request("GET", "/analytics/summary", headers={"Authorization": f"Bearer {user_token}"})
    assert status == 200 and analytics["totalOrders"] >= 2, f"Analytics failed: {analytics}"
    print("Analytics summary:", analytics)

    print("\n=== [Lab 3] Проверка GraphQL Gateway (DataLoader) ===")
    gql_query = {
        "query": """
        query GetUserOrders($userId: ID!) {
          ordersByUserId(userId: $userId) {
            id
            status
            createdAt
            items {
              quantity
              product {
                id
                name
                price
              }
            }
          }
        }
        """,
        "variables": {"userId": user_id},
    }
    status, _, gql_res = request("POST", "/graphql", gql_query)
    assert status == 200 and "data" in gql_res and len(gql_res["data"]["ordersByUserId"]) >= 2, gql_res
    print("GraphQL aggregation returned", len(gql_res["data"]["ordersByUserId"]), "orders")

    print("\n=== [Lab 5] Проверка gRPC + Circuit Breaker (CLOSED -> OPEN -> HALF-OPEN -> CLOSED) ===")
    status, _, cb_ok = request(
        "GET",
        f"/check-payment/{ok_id}?amount=1500",
        headers={"Authorization": f"Bearer {user_token}"},
    )
    assert status == 200 and cb_ok["status"] == "SUCCESS", cb_ok

    for _ in range(3):
        status, _, cb_err = request(
            "GET",
            f"/check-payment/{ok_id}?amount=1500&simulate_failure=true",
            headers={"Authorization": f"Bearer {user_token}"},
        )
        print("Simulated failure response:", status, cb_err)

    status, _, cb_open = request(
        "GET",
        f"/check-payment/{ok_id}?amount=1500",
        headers={"Authorization": f"Bearer {user_token}"},
    )
    assert status == 200 and cb_open["status"] == "PROCESSING", f"Expected fallback PROCESSING, got {cb_open}"
    print("Circuit Breaker OPEN fallback verified:", cb_open)

    print("Waiting 11s for Circuit Breaker reset_timeout -> HALF-OPEN -> CLOSED...")
    time.sleep(11)
    status, _, cb_recovered = request(
        "GET",
        f"/check-payment/{ok_id}?amount=1500",
        headers={"Authorization": f"Bearer {user_token}"},
    )
    assert status == 200 and cb_recovered["status"] == "SUCCESS" and cb_recovered["circuit_state"] == "closed", cb_recovered
    print("Circuit Breaker recovered to CLOSED:", cb_recovered)

    print("\nВсе проверки ЛР №2-7 успешно пройдены!")


if __name__ == "__main__":
    try:
        main()
    except AssertionError as exc:
        print("ASSERTION FAILED:", exc, file=sys.stderr)
        sys.exit(1)
