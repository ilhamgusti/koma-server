#!/usr/bin/env python3
from __future__ import annotations

import argparse
import contextlib
import http.cookiejar
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path
from typing import IO

PREFIX = "suwayomi.tachidesk.config.server."
TERMINAL_SYNC = frozenset({"SUCCESS", "ERROR"})
TERMINAL_RESTORE = frozenset({"SUCCESS", "IDLE", "FAILURE"})


class E2EError(RuntimeError):
    pass


def alloc_port(used: set[int]) -> int:
    for _ in range(64):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.bind(("127.0.0.1", 0))
            port = int(s.getsockname()[1])
            if port not in used:
                used.add(port)
                return port
    raise E2EError("Failed to allocate loopback port")


def log_tail(path: Path, n: int = 50) -> str:
    if not path.exists():
        return "<no log>"
    lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
    return "\n".join(lines[-n:])


def check_eq(actual: object, expected: object, label: str) -> None:
    if actual != expected:
        raise E2EError(f"{label}: expected {expected!r}, got {actual!r}")


@dataclass
class ManagedProc:
    name: str
    log_path: Path
    proc: subprocess.Popen[bytes] | None = None
    log_file: IO[bytes] | None = None

    def spawn(self, cmd: list[str], env: dict[str, str] | None = None) -> None:
        self.log_file = self.log_path.open("ab" if self.log_path.exists() else "wb")
        self.proc = subprocess.Popen(
            cmd, env=env, stdout=self.log_file, stderr=subprocess.STDOUT
        )

    def ensure_alive(self) -> None:
        if self.proc is not None and self.proc.poll() is not None:
            tail = log_tail(self.log_path)
            raise E2EError(f"{self.name} exited ({self.proc.returncode}):\n{tail}")

    def stop(self) -> None:
        if self.proc is not None and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=5)
        self.proc = None
        if self.log_file is not None:
            self.log_file.close()
            self.log_file = None


@dataclass
class SyncYomi(ManagedProc):
    binary: Path = Path()
    data_dir: Path = Path()
    port: int = 0
    timeout: float = 45.0
    api_key: str = ""
    cookies: http.cookiejar.CookieJar = field(default_factory=http.cookiejar.CookieJar)

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def _opener(self) -> urllib.request.OpenerDirector:
        return urllib.request.build_opener(
            urllib.request.HTTPCookieProcessor(self.cookies)
        )

    def start(self, provision: bool = True) -> None:
        self.data_dir.mkdir(parents=True, exist_ok=True)
        cfg = (
            f'host = "127.0.0.1"\nport = {self.port}\nlogLevel = "DEBUG"\n'
            'sessionSecret = "e2e-session-secret"\n'
            'checkForUpdates = false\ndatabaseType = "sqlite"\n'
        )
        (self.data_dir / "config.toml").write_text(cfg, encoding="utf-8")
        self.spawn([str(self.binary), "--config", str(self.data_dir)])
        deadline = time.monotonic() + self.timeout
        opener = self._opener()
        url = f"{self.base_url}/api/healthz/liveness"
        while time.monotonic() < deadline:
            self.ensure_alive()
            try:
                with opener.open(url, timeout=3.0) as resp:
                    if resp.status < 500:
                        break
            except urllib.error.HTTPError as err:
                if err.code < 500:
                    break
            except OSError:
                pass
            time.sleep(0.2)
        else:
            raise E2EError(f"SyncYomi not ready:\n{log_tail(self.log_path)}")
        if provision:
            creds: dict[str, object] = {"username": "e2e", "password": "e2e-password"}
            self._post("/api/auth/onboard", creds)
            self._post("/api/auth/login", creds)
            raw_key = self._post("/api/keys", {"name": "e2e", "scopes": []})
            key = json.loads(raw_key).get("key")
            if not isinstance(key, str) or not key:
                raise E2EError("SyncYomi /api/keys returned empty key")
            self.api_key = key

    def restart(self) -> None:
        self.stop()
        self.start(provision=False)

    def _post(self, path: str, body: dict[str, object]) -> str:
        req = urllib.request.Request(
            f"{self.base_url}{path}",
            data=json.dumps(body).encode(),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with self._opener().open(req, timeout=15.0) as resp:
                return str(resp.read().decode("utf-8").strip())
        except urllib.error.HTTPError as err:
            detail = err.read().decode("utf-8", errors="replace")
            raise E2EError(f"SyncYomi POST {path} ({err.code}): {detail}") from err


@dataclass
class Koma(ManagedProc):
    binary: Path = Path()
    root_dir: Path = Path()
    port: int = 0
    timeout: float = 45.0

    @property
    def local_dir(self) -> Path:
        return self.root_dir / "local"

    def start(self) -> None:
        self.root_dir.mkdir(parents=True, exist_ok=True)
        env = dict(os.environ)
        env["JAVA_TOOL_OPTIONS"] = f"-D{PREFIX}rootDir={self.root_dir}"
        env["PORT"] = str(self.port)
        self.spawn(
            [
                str(self.binary),
                f"-D{PREFIX}rootDir={self.root_dir}",
                f"-D{PREFIX}ip=127.0.0.1",
                f"-D{PREFIX}port={self.port}",
                f"-D{PREFIX}initialOpenInBrowserEnabled=false",
                f"-D{PREFIX}webUIEnabled=false",
                f"-D{PREFIX}systemTrayEnabled=false",
                f"-D{PREFIX}kcefEnabled=false",
                f"-D{PREFIX}globalUpdateInterval=0.0",
                f"-D{PREFIX}backupInterval=0",
                f"-D{PREFIX}webUIUpdateCheckInterval=0.0",
            ],
            env=env,
        )
        deadline = time.monotonic() + self.timeout
        while time.monotonic() < deadline:
            self.ensure_alive()
            try:
                data = json.loads(self.gql("query { aboutServer { name } }"))
                if data["aboutServer"]["name"]:
                    return
            except (E2EError, OSError, KeyError, TypeError):
                pass
            time.sleep(0.2)
        raise E2EError(f"{self.name} not ready:\n{log_tail(self.log_path)}")

    def restart(self) -> None:
        self.stop()
        self.start()

    def _send(self, req: urllib.request.Request) -> str:
        try:
            with urllib.request.urlopen(req, timeout=30.0) as resp:
                raw = resp.read().decode("utf-8")
        except urllib.error.HTTPError as err:
            detail = err.read().decode("utf-8", errors="replace")
            raise E2EError(f"{self.name} HTTP {err.code}: {detail}") from err
        parsed = json.loads(raw)
        if parsed.get("errors") is not None:
            raise E2EError(f"{self.name} GQL errors: {json.dumps(parsed['errors'])}")
        return json.dumps(parsed["data"])

    def gql(self, query: str, variables: dict[str, object] | None = None) -> str:
        body: dict[str, object] = {"query": query}
        if variables is not None:
            body["variables"] = variables
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}/api/graphql",
            data=json.dumps(body).encode(),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        return self._send(req)

    def _wait_restore(self, rid: str) -> None:
        deadline = time.monotonic() + self.timeout
        q = "query($id: String!) { restoreStatus(id: $id) { state } }"
        while time.monotonic() < deadline:
            st = json.loads(self.gql(q, {"id": rid}))["restoreStatus"]
            if st is None:
                return
            state = str(st["state"])
            if state == "FAILURE":
                raise E2EError(f"{self.name} restore {rid} failed")
            if state in TERMINAL_RESTORE:
                return
            time.sleep(0.2)
        raise E2EError(f"{self.name} restore {rid} timed out")

    def sync(self, tag: str) -> None:
        q_st = (
            "query { lastSyncStatus { "
            "state startDate endDate backupRestoreId errorMessage } }"
        )
        prev = json.loads(self.gql(q_st))["lastSyncStatus"]
        prev_marker = None if prev is None else (prev["startDate"], prev["endDate"])
        q_go = (
            "mutation($id: String) { "
            "startSync(input: { clientMutationId: $id }) { result } }"
        )
        res = json.loads(self.gql(q_go, {"id": tag}))["startSync"]["result"]
        if res not in ("SUCCESS", "SYNC_IN_PROGRESS"):
            raise E2EError(f"{self.name} startSync({tag}) -> {res}")
        deadline = time.monotonic() + self.timeout
        while time.monotonic() < deadline:
            st = json.loads(self.gql(q_st))["lastSyncStatus"]
            if st is not None:
                state = str(st["state"])
                marker = (st["startDate"], st["endDate"])
                if state in TERMINAL_SYNC and (
                    prev_marker is None or marker != prev_marker
                ):
                    if state == "ERROR":
                        err = st.get("errorMessage")
                        raise E2EError(f"{self.name} sync({tag}) error: {err}")
                    rid = st.get("backupRestoreId")
                    if isinstance(rid, str) and rid:
                        self._wait_restore(rid)
                    return
            time.sleep(0.2)
        raise E2EError(f"{self.name} sync({tag}) timed out")

    def cats(self) -> dict[str, int]:
        nodes = json.loads(
            self.gql("query { categories { nodes { id name isDefaultCategory } } }")
        )["categories"]["nodes"]
        return {
            str(c["name"]): int(c["id"]) for c in nodes if not c["isDefaultCategory"]
        }

    def fetch_local(self) -> list[dict[str, object]]:
        out: list[dict[str, object]] = []
        page = 1
        q = (
            'mutation($p: Int!) { fetchSourceManga(input: { source: "0", '
            "type: POPULAR, page: $p }) { hasNextPage mangas { id title } } }"
        )
        while True:
            payload = json.loads(self.gql(q, {"p": page}))["fetchSourceManga"]
            out.extend(payload["mangas"])
            if not payload["hasNextPage"]:
                return out
            page += 1


def chapter_state(koma: Koma, title: str) -> dict[str, tuple[bool, bool, int]]:
    q = (
        "query { mangas(condition: { inLibrary: true }) { nodes { title "
        "chapters { nodes { name isRead isBookmarked lastPageRead } } } } }"
    )
    for m in json.loads(koma.gql(q))["mangas"]["nodes"]:
        if m["title"] == title:
            return {
                str(c["name"]): (
                    bool(c["isRead"]),
                    bool(c["isBookmarked"]),
                    int(c["lastPageRead"]),
                )
                for c in m["chapters"]["nodes"]
            }
    raise E2EError(f"{koma.name}: {title!r} missing from library")


def library_index(koma: Koma) -> dict[tuple[str, str], frozenset[str]]:
    q = (
        "query($after: Cursor) { mangas(condition: { inLibrary: true }, "
        "first: 100, after: $after) { totalCount "
        "pageInfo { hasNextPage endCursor } "
        "nodes { sourceId url categories { nodes { name } } } } }"
    )
    out: dict[tuple[str, str], frozenset[str]] = {}
    after: str | None = None
    total = 0
    while True:
        conn = json.loads(koma.gql(q, {"after": after}))["mangas"]
        total = int(conn["totalCount"])
        for m in conn["nodes"]:
            key = (str(m["sourceId"]), str(m["url"]))
            out[key] = frozenset(str(c["name"]) for c in m["categories"]["nodes"])
        info = conn["pageInfo"]
        if not info["hasNextPage"] or info["endCursor"] is None:
            break
        after = str(info["endCursor"])
    check_eq(len(out), total, f"{koma.name} paginated library count")
    return out


def configure_sync(node: Koma, sy: SyncYomi) -> None:
    q_set = (
        "mutation($s: PartialUserSettingsTypeInput!) { "
        "setUserSettings(input: { userSettings: $s }) { "
        "userSettings { syncYomiEnabled syncYomiHost syncYomiApiKey } } }"
    )
    saved = json.loads(
        node.gql(
            q_set,
            {
                "s": {
                    "syncYomiEnabled": True,
                    "syncYomiHost": sy.base_url,
                    "syncYomiApiKey": sy.api_key,
                    "syncDataManga": True,
                    "syncDataChapters": True,
                    "syncDataCategories": True,
                    "syncDataHistory": True,
                    "syncDataTracking": True,
                }
            },
        )
    )["setUserSettings"]["userSettings"]
    check_eq(saved["syncYomiEnabled"], True, f"{node.name} enabled")
    check_eq(saved["syncYomiHost"], sy.base_url, f"{node.name} host")


def run_suite(
    sy: SyncYomi, a: Koma, b: Koma, repo_root: Path, large_count: int
) -> None:
    for node in (a, b):
        cur = json.loads(node.gql("query { userSettings { syncYomiEnabled } }"))
        check_eq(cur["userSettings"]["syncYomiEnabled"], False, f"{node.name} default")
        res = json.loads(node.gql("mutation { startSync(input: {}) { result } }"))
        check_eq(res["startSync"]["result"], "SYNC_DISABLED", f"{node.name} disabled")
        configure_sync(node, sy)

    q_mkcat = (
        "mutation($n: String!) { createCategory(input: { name: $n }) "
        "{ category { id } } }"
    )
    for name in ("Action", "Sci-Fi"):
        a.gql(q_mkcat, {"n": name})
    a.sync("push-cats-a")
    b.sync("pull-cats-b")
    check_eq(set(b.cats()), {"Action", "Sci-Fi"}, "A->B categories")

    b.gql(q_mkcat, {"n": "Mystery"})
    b.sync("push-cat-b")
    a.sync("pull-cat-a")
    check_eq(set(a.cats()), {"Action", "Sci-Fi", "Mystery"}, "B->A categories")

    a.gql(
        "mutation($id: Int!) { deleteCategory(input: { categoryId: $id }) "
        "{ category { id } } }",
        {"id": a.cats()["Sci-Fi"]},
    )
    a.sync("push-del-a")
    b.sync("pull-del-b")
    check_eq(set(b.cats()), {"Action", "Mystery"}, "delete A->B")

    sy.restart()
    a.restart()
    b.restart()
    for node in (a, b):
        us = json.loads(
            node.gql("query { userSettings { syncYomiEnabled syncYomiHost } }")
        )["userSettings"]
        check_eq(us["syncYomiEnabled"], True, f"{node.name} restart enabled")
        check_eq(us["syncYomiHost"], sy.base_url, f"{node.name} restart host")
        check_eq(set(node.cats()), {"Action", "Mystery"}, f"{node.name} restart cats")

    b.gql(q_mkcat, {"n": "PostRestart"})
    b.sync("post-restart-b")
    a.sync("post-restart-a")
    check_eq(set(a.cats()), {"Action", "Mystery", "PostRestart"}, "post-restart sync")

    src_local = repo_root / "app-cases" / "fixtures" / "local"
    for node in (a, b):
        node.local_dir.mkdir(parents=True, exist_ok=True)
        for entry in sorted(src_local.iterdir()):
            if entry.is_dir() and not (node.local_dir / entry.name).exists():
                shutil.copytree(entry, node.local_dir / entry.name)

    fa_id = next(
        int(str(m["id"])) for m in a.fetch_local() if m["title"] == "Fixture A"
    )
    a.gql(
        "mutation($id: Int!) { updateManga(input: { id: $id, "
        "patch: { inLibrary: true } }) { manga { id } } }",
        {"id": fa_id},
    )
    chs_a = json.loads(
        a.gql(
            "mutation($id: Int!) { fetchChapters(input: { mangaId: $id }) "
            "{ chapters { id name } } }",
            {"id": fa_id},
        )
    )["fetchChapters"]["chapters"]
    a.sync("seed-conflict-a")
    b.sync("seed-conflict-b")

    ch_a = {str(c["name"]): int(c["id"]) for c in chs_a}
    q_lib_ch = (
        "query { mangas(condition: { inLibrary: true }) { nodes { title "
        "chapters { nodes { id name } } } } }"
    )
    ch_b = {
        str(c["name"]): int(c["id"])
        for m in json.loads(b.gql(q_lib_ch))["mangas"]["nodes"]
        if m["title"] == "Fixture A"
        for c in m["chapters"]["nodes"]
    }
    ch1, ch2 = sorted(ch_a)[:2]

    q_ren = (
        "mutation($id: Int!, $n: String!) { updateCategory("
        "input: { id: $id, patch: { name: $n } }) { category { id } } }"
    )
    q_ch = (
        "mutation($id: Int!, $p: UpdateChapterPatchInput!) { "
        "updateChapter(input: { id: $id, patch: $p }) { chapter { id } } }"
    )
    a.gql(q_ren, {"id": a.cats()["Action"], "n": "Action-A"})
    a.gql(q_ch, {"id": ch_a[ch1], "p": {"isRead": True, "lastPageRead": 5}})
    time.sleep(1.1)
    b.gql(q_ren, {"id": b.cats()["Action"], "n": "Action-B"})
    b.gql(q_ch, {"id": ch_b[ch2], "p": {"isRead": True, "lastPageRead": 3}})
    b.gql(q_ch, {"id": ch_b[ch1], "p": {"isBookmarked": True}})

    a.sync("conflict-a-1")
    b.sync("conflict-b-1")
    a.sync("conflict-a-2")

    cats_a, cats_b = set(a.cats()), set(b.cats())
    check_eq(cats_a, cats_b, "conflict categories")
    check_eq("Action-B" in cats_a, True, "conflict category winner Action-B")
    check_eq("Action-A" in cats_a, False, "conflict category loser Action-A")
    st_a, st_b = chapter_state(a, "Fixture A"), chapter_state(b, "Fixture A")
    check_eq(st_a, st_b, "conflict chapters")
    check_eq(st_a[ch1][0], False, "conflict ch1 winner unread")
    check_eq(st_a[ch1][1], True, "conflict ch1 winner bookmarked")
    check_eq(st_a[ch2][0], True, "conflict ch2 read")

    sample = src_local / "Fixture A" / "Chapter 1.cbz"
    titles: set[str] = set()
    for i in range(1, large_count + 1):
        title = f"Large Fixture {i:03d}"
        dest = a.local_dir / title
        dest.mkdir(parents=True, exist_ok=True)
        if not (dest / "Chapter 1.cbz").exists():
            shutil.copy2(sample, dest / "Chapter 1.cbz")
        titles.add(title)

    large_ids = [
        int(str(m["id"])) for m in a.fetch_local() if str(m["title"]) in titles
    ]
    check_eq(len(large_ids), large_count, "large local count")
    q_lib = (
        "mutation($ids: [Int!]!) { updateMangas(input: { ids: $ids, "
        "patch: { inLibrary: true } }) { mangas { id } } }"
    )
    for start in range(0, len(large_ids), 100):
        a.gql(q_lib, {"ids": large_ids[start : start + 100]})
    cids = [a.cats()["Mystery"], a.cats()["PostRestart"]]
    mid = len(large_ids) // 2
    q_assign = (
        "mutation($ids: [Int!]!, $cids: [Int!]!) { updateMangasCategories("
        "input: { ids: $ids, patch: { addToCategories: $cids } }) { mangas { id } } }"
    )
    for group, cid in ((large_ids[:mid], cids[0]), (large_ids[mid:], cids[1])):
        for start in range(0, len(group), 100):
            a.gql(q_assign, {"ids": group[start : start + 100], "cids": [cid]})

    a.sync("large-push-a")
    b.sync("large-pull-b")
    idx_a, idx_b = library_index(a), library_index(b)
    if len(idx_a) < large_count:
        raise E2EError(f"expected >= {large_count} manga on A, got {len(idx_a)}")
    check_eq(idx_b, idx_a, "large library parity")


def pick_bin(candidates: list[Path]) -> Path:
    return next((p for p in candidates if p.is_file()), candidates[0])


def main(argv: list[str] | None = None) -> int:
    repo = Path(__file__).resolve().parent.parent
    ext = ".exe" if os.name == "nt" else ""
    target = os.environ.get("CARGO_TARGET_DIR")
    roots = [Path(target)] if target is not None and target != "" else []
    roots.append(repo / "target")
    koma_cands = [
        r / p / f"koma-server{ext}" for r in roots for p in ("debug", "release")
    ]
    sy_cands = [
        repo.parent / "syncyomi" / f"syncyomi{ext}",
        repo.parent / "syncyomi" / "bin" / f"syncyomi{ext}",
    ]

    ap = argparse.ArgumentParser(description="Black-box SyncYomi + dual Koma E2E test")
    ap.add_argument("--koma-bin", type=Path, default=pick_bin(koma_cands))
    ap.add_argument("--syncyomi-bin", type=Path, default=pick_bin(sy_cands))
    ap.add_argument("--large-count", type=int, default=60)
    ap.add_argument("--timeout", type=float, default=45.0)
    ap.add_argument("--keep-temp", action="store_true")
    raw = ap.parse_args(sys.argv[1:] if argv is None else argv)

    koma_bin, sy_bin = Path(raw.koma_bin).resolve(), Path(raw.syncyomi_bin).resolve()
    large_count = int(raw.large_count)
    timeout = float(raw.timeout)
    keep = bool(raw.keep_temp)
    if not koma_bin.is_file():
        raise E2EError(f"Koma binary not found: {koma_bin}")
    if not sy_bin.is_file():
        raise E2EError(f"SyncYomi binary not found: {sy_bin}")
    if large_count < 2:
        raise E2EError("--large-count must be >= 2")

    tmp = Path(tempfile.mkdtemp(prefix="koma-syncyomi-e2e-"))
    used: set[int] = set()
    sy = SyncYomi(
        "SyncYomi",
        tmp / "sy.log",
        binary=sy_bin,
        data_dir=tmp / "sy",
        port=alloc_port(used),
        timeout=timeout,
    )
    a = Koma(
        "Koma A",
        tmp / "a.log",
        binary=koma_bin,
        root_dir=tmp / "a",
        port=alloc_port(used),
        timeout=timeout,
    )
    b = Koma(
        "Koma B",
        tmp / "b.log",
        binary=koma_bin,
        root_dir=tmp / "b",
        port=alloc_port(used),
        timeout=timeout,
    )

    with contextlib.ExitStack() as stack:
        if not keep:
            stack.callback(shutil.rmtree, tmp, True)
        for srv in (sy, a, b):
            stack.callback(srv.stop)
        try:
            sy.start(provision=True)
            a.start()
            b.start()
            run_suite(sy, a, b, repo, large_count)
        except BaseException:
            for srv in (sy, a, b):
                sys.stderr.write(f"\n--- {srv.name} ---\n{log_tail(srv.log_path)}\n")
            raise
    sys.stdout.write("SyncYomi E2E suite passed.\n")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except E2EError as err:
        sys.stderr.write(f"E2E FAILED: {err}\n")
        raise SystemExit(1) from err
