import pytest
from httpx import AsyncClient

from app.core.config import get_settings
from app.core.security import decode_access_token


@pytest.mark.asyncio
async def test_health_and_openapi_docs(client: AsyncClient) -> None:
    resp = await client.get("/health")
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "ok"

    head_resp = await client.head("/health")
    assert head_resp.status_code == 200

    docs_resp = await client.get("/docs")
    assert docs_resp.status_code == 200

    schema_resp = await client.get("/openapi.json")
    assert schema_resp.status_code == 200
    assert "/api/eval/actors" in schema_resp.json()["paths"]


@pytest.mark.asyncio
async def test_register_login_and_me_customer(client: AsyncClient) -> None:
    reg = await client.post(
        "/api/auth/register",
        json={
            "email": "alice@example.com",
            "password": "password123",
            "name": "Alice",
            "role": "customer",
            "lat": 12.9716,
            "lng": 77.5946,
        },
    )
    assert reg.status_code == 201
    data = reg.json()
    assert data["token_type"] == "bearer"
    token = data["access_token"]
    assert data["user"]["role"] == "customer"

    # Duplicate email returns unified 409 error envelope
    dup = await client.post(
        "/api/auth/register",
        json={
            "email": "alice@example.com",
            "password": "password123",
            "name": "Alice Again",
            "role": "customer",
        },
    )
    assert dup.status_code == 409
    assert dup.json()["error"]["code"] == "EMAIL_TAKEN"

    # Login works with valid credentials and fails uniformly with invalid credentials
    bad_login = await client.post(
        "/api/auth/login",
        json={"email": "alice@example.com", "password": "wrongpassword"},
    )
    assert bad_login.status_code == 401
    assert bad_login.json()["error"]["code"] == "INVALID_CREDENTIALS"

    login = await client.post(
        "/api/auth/login",
        json={"email": "alice@example.com", "password": "password123"},
    )
    assert login.status_code == 200

    # /me returns authenticated user
    me = await client.get("/api/auth/me", headers={"Authorization": f"Bearer {token}"})
    assert me.status_code == 200
    assert me.json()["email"] == "alice@example.com"

    # Customer is rejected from admin endpoint with unified 403 error envelope
    admin_resp = await client.get(
        "/api/auth/admin-check", headers={"Authorization": f"Bearer {token}"}
    )
    assert admin_resp.status_code == 403
    assert admin_resp.json()["error"]["code"] == "FORBIDDEN"


@pytest.mark.asyncio
async def test_admin_self_registration_blocked(client: AsyncClient) -> None:
    resp = await client.post(
        "/api/auth/register",
        json={
            "email": "sneaky@example.com",
            "password": "password123",
            "name": "Admin Wannabe",
            "role": "admin",
        },
    )
    assert resp.status_code == 403
    assert resp.json()["error"]["code"] == "ADMIN_REGISTRATION_FORBIDDEN"


@pytest.mark.asyncio
async def test_restaurant_requires_coordinates(client: AsyncClient) -> None:
    resp = await client.post(
        "/api/auth/register",
        json={
            "email": "kitchen@example.com",
            "password": "password123",
            "name": "Tomato Kitchen",
            "role": "restaurant",
        },
    )
    assert resp.status_code == 400
    assert resp.json()["error"]["code"] == "LOCATION_REQUIRED"


@pytest.mark.asyncio
async def test_unified_error_envelope_for_validation_and_missing_auth(client: AsyncClient) -> None:
    unauth = await client.get("/api/auth/me")
    assert unauth.status_code == 401
    assert set(unauth.json().keys()) == {"error"}
    assert unauth.json()["error"]["code"] == "UNAUTHORIZED"

    invalid = await client.post(
        "/api/auth/register",
        json={"email": "not-an-email", "password": "123", "name": ""},
    )
    assert invalid.status_code == 422
    err = invalid.json()["error"]
    assert err["code"] == "VALIDATION_ERROR"
    assert isinstance(err["details"], list)


@pytest.mark.asyncio
async def test_eval_actors_contract(client: AsyncClient) -> None:
    resp = await client.post(
        "/api/eval/actors",
        json={
            "riders": 3,
            "restaurants": 2,
            "customers": 4,
            "near": {"lat": 12.9716, "lng": 77.5946},
            "rider_capacity": 2,
        },
    )
    assert resp.status_code == 200
    body = resp.json()
    assert len(body["riders"]) == 3
    assert len(body["restaurants"]) == 2
    assert len(body["customers"]) == 4

    for rider in body["riders"]:
        assert set(rider.keys()) == {"id", "token", "capacity"}
        assert rider["capacity"] == 2
        claims = decode_access_token(rider["token"])
        assert claims["sub"] == rider["id"]
        assert claims["role"] == "rider"

    for rest in body["restaurants"]:
        assert set(rest.keys()) == {"id", "token"}
        claims = decode_access_token(rest["token"])
        assert claims["sub"] == rest["id"]
        assert claims["role"] == "restaurant"

    for cust in body["customers"]:
        assert set(cust.keys()) == {"id", "token"}
        claims = decode_access_token(cust["token"])
        assert claims["sub"] == cust["id"]
        assert claims["role"] == "customer"

    # Returned token works against authenticated endpoints
    me = await client.get(
        "/api/auth/me",
        headers={"Authorization": f"Bearer {body['riders'][0]['token']}"},
    )
    assert me.status_code == 200
    assert me.json()["id"] == body["riders"][0]["id"]
    assert me.json()["role"] == "rider"


@pytest.mark.asyncio
async def test_eval_actors_disabled_when_flag_false(
    client: AsyncClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ENABLE_EVAL_HOOKS", "false")
    get_settings.cache_clear()

    resp = await client.post(
        "/api/eval/actors",
        json={
            "riders": 1,
            "restaurants": 1,
            "customers": 1,
            "near": {"lat": 12.9716, "lng": 77.5946},
            "rider_capacity": 2,
        },
    )
    assert resp.status_code == 404
    assert resp.json()["error"]["code"] == "EVAL_HOOKS_DISABLED"
