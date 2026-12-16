"""Verify a clean installation and its session persistence through the public API."""

import argparse
import time

import httpx

from acceptance import AcceptanceFailure, Platform, environment, require


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://127.0.0.1:8080")
    parser.add_argument("--initialize", action="store_true")
    args = parser.parse_args()
    with Platform(args.base_url) as platform:
        for attempt in range(30):
            try:
                state = platform.call("GET", "/api/auth/bootstrap")
                break
            except (httpx.HTTPError, AcceptanceFailure):
                if attempt == 29:
                    raise
                time.sleep(2)
        username = environment("WAREHOUSE_E2E_ADMIN_USERNAME")
        password = environment("WAREHOUSE_E2E_ADMIN_PASSWORD")
        if args.initialize:
            require(not state["initialized"], "目标环境已经初始化，不能作为空环境验收")
            platform.call("POST", "/api/auth/bootstrap", {
                "token": environment("WAREHOUSE_E2E_BOOTSTRAP_TOKEN"),
                "username": username,
                "password": password,
            })
        else:
            require(state["initialized"], "重启后管理员初始化状态丢失")
        platform.login(username, password)
        if args.initialize:
            for path in ("/api/admin/sources", "/api/admin/models", "/api/admin/datasets", "/api/admin/metrics", "/api/sessions"):
                require(platform.call("GET", path) == [], f"新环境 {path} 不为空")
            platform.call("POST", "/api/sessions", {"title": "空环境重启验收"})
            print("初始化及真实空状态检查通过。")
        else:
            require(any(item["title"] == "空环境重启验收" for item in platform.call("GET", "/api/sessions")),
                    "重启后会话未恢复")
            require(platform.call("GET", "/api/admin/datasets") == [], "重启后空数据集状态异常")
            print("重启后管理员和会话恢复通过。")


if __name__ == "__main__":
    main()
