import json
import re
import sys
import traceback
from urllib.parse import parse_qs, urlsplit

from playwright.sync_api import sync_playwright


cfg = json.loads(input())
origin = cfg["origin"]
account = cfg["account"]
session = "__Host-session"
jwt = re.compile(r"eyJ[\w-]+\.[\w-]+\.[\w-]+")


def request(page, path, status, **options):
    got, body = page.evaluate(
        """async ([path, options]) => {
            const response = await fetch(path, options)
            return [response.status, await response.text()]
        }""",
        [path, options],
    )
    assert got == status
    assert not jwt.search(body)
    return json.loads(body) if body else {}


def run(page, action, arg):
    if action == "anonymous":
        page.goto(origin)
        request(page, "/auth/session", 401)
    elif action == "other":
        page.goto(arg)
        assert page.url.startswith(origin + "/other?")
        query = parse_qs(urlsplit(page.url).query)
        return {key: values[0] for key, values in query.items()}
    elif action in ("login", "silent"):
        page.goto(origin + "/auth/login")
        if action == "login":
            assert page.url.startswith(cfg["provider"] + "/realms/p15/")
            binding = next(c for c in page.context.cookies(origin) if c["name"] == "__Host-authorization")
            assert binding["secure"] and binding["httpOnly"] and binding["sameSite"] == "Lax"
            page.locator("#username").fill("alex")
            page.locator("#password").fill(cfg["password"])
            page.locator("#kc-login").click()
        page.wait_for_url(origin + "/")
        cookies = {c["name"]: c for c in page.context.cookies(origin)}
        c = cookies[session]
        assert c["secure"] and c["httpOnly"] and c["sameSite"] == "Strict"
        assert c["path"] == "/" and c["domain"] == "host.docker.internal"
        assert session not in page.evaluate("document.cookie")
        return {"cookie": c["value"]}
    elif action == "write":
        data = request(page, "/auth/session", 200)
        assert data["accountId"] == account
        headers = {"Content-Type": "application/json"}
        options = {"method": "POST", "headers": headers, "body": '{"value":5}'}
        request(page, "/v1/confirm", 403, **options)
        headers["X-CSRF-Token"] = data["csrfToken"]
        result = request(page, "/v1/confirm", 200, **options)
        assert result == {"accountId": account, "value": 5}
    elif action == "local":
        request(page, "/auth/logout", 204, method="POST")
        assert session not in [c["name"] for c in page.context.cookies(origin)]
        request(page, "/auth/session", 401)
    elif action in ("interrupt", "sso"):
        page.locator("#sso").click()
        page.locator("#kc-logout").wait_for()
        assert page.url.startswith(cfg["provider"] + "/realms/p15/")
        assert "id_token_hint" not in page.url
        assert session not in [c["name"] for c in page.context.cookies(origin)]
        if action == "sso":
            page.locator("#kc-logout").click()
            page.wait_for_url(origin + "/")
        else:
            assert page.goto(origin + "/auth/signed-out?state=wrong").status == 400
            page.goto(origin)
        request(page, "/auth/session", 401)
    else:
        raise ValueError()
    return {}


with sync_playwright() as pw:
    with pw.chromium.launch(channel="chrome", args=[
        "--no-proxy-server",
        "--host-resolver-rules=MAP host.docker.internal 127.0.0.1",
        "--ignore-certificate-errors-spki-list=" + cfg["pin"],
    ]) as chrome:
        pages = [chrome.new_page(), chrome.new_page()]
        seen = []
        for page in pages:
            page.set_default_timeout(10000)
            page.on("request", lambda r: seen.append(r.url))
        print(json.dumps({"version": chrome.version}), flush=True)
        for line in sys.stdin:
            device, action, arg = json.loads(line)
            page = pages[int(device)]
            try:
                reply = run(page, action, arg)
                assert not any(jwt.search(value) for value in seen + [page.content()])
            except Exception as err:
                frame = next(f for f in reversed(traceback.extract_tb(err.__traceback__)) if f.filename == __file__)
                reply = {"failure": f"{type(err).__name__} at browser.py:{frame.lineno}"}
            print(json.dumps(reply), flush=True)

