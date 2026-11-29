import asyncio
import logging
import os
import httpx

logger = logging.getLogger("consul")


async def register_service(
    service_name: str,
    service_id: str,
    address: str,
    port: int,
    health_path: str = "/health",
) -> None:
    consul_host = os.environ.get("CONSUL_HOST", "consul")
    consul_port = os.environ.get("CONSUL_PORT", "8500")
    url = f"http://{consul_host}:{consul_port}/v1/agent/service/register"

    payload = {
        "Name": service_name,
        "ID": service_id,
        "Address": address,
        "Port": port,
        "Check": {
            "HTTP": f"http://{address}:{port}{health_path}",
            "Interval": "10s",
            "Timeout": "3s",
            "DeregisterCriticalServiceAfter": "1m",
        },
    }

    for attempt in range(1, 11):
        try:
            async with httpx.AsyncClient(timeout=3.0) as client:
                resp = await client.put(url, json=payload)
                if resp.status_code == 200:
                    logger.info("Registered in Consul: %s (%s:%s)", service_id, address, port)
                    return
                logger.warning("Consul register returned %s: %s", resp.status_code, resp.text)
        except Exception as exc:
            logger.warning("Consul register attempt %d failed: %s", attempt, exc)
        await asyncio.sleep(2)


async def deregister_service(service_id: str) -> None:
    consul_host = os.environ.get("CONSUL_HOST", "consul")
    consul_port = os.environ.get("CONSUL_PORT", "8500")
    url = f"http://{consul_host}:{consul_port}/v1/agent/service/deregister/{service_id}"

    try:
        async with httpx.AsyncClient(timeout=3.0) as client:
            resp = await client.put(url)
            if resp.status_code == 200:
                logger.info("Deregistered from Consul: %s", service_id)
            else:
                logger.warning("Consul deregister returned %s: %s", resp.status_code, resp.text)
    except Exception as exc:
        logger.warning("Consul deregister failed for %s: %s", service_id, exc)
