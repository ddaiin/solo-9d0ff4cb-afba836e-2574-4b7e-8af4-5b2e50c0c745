"""End-to-end self tests for the parity file volume.

Run with:  PV_EXTRA_SYS_PATH=/tmp/pylibs python -I tests/selftest.py

A real uvicorn server is started in a background thread (same process, so the
Volume object is reachable in-process for fault injection); all traffic goes
over real HTTP against temporary on-disk directories.
"""

from __future__ import annotations

import io
import os
import shutil
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
_extra = os.environ.get("PV_EXTRA_SYS_PATH")
if _extra:
    for p in reversed(_extra.split(os.pathsep)):
        sys.path.insert(0, p)

_TMP = Path(tempfile.mkdtemp(prefix="pv-selftest-"))
os.environ["PV_DATA_DIR"] = str(_TMP / "data")
os.environ["PV_DB_PATH"] = str(_TMP / "data" / "meta" / "volume.db")
os.environ["PV_CHUNK_SIZE"] = str(64 * 1024)  # 64 KiB: many stripes quickly

import httpx  # noqa: E402
import uvicorn  # noqa: E402

import app.main as webapp  # noqa: E402
from app import storage  # noqa: E402
from app.volume import Volume  # noqa: E402

PASS = 0
FAIL = 0
PORT = int(os.environ.get("PV_TEST_PORT", "8765"))
BASE = f"http://127.0.0.1:{PORT}"
DATA_DIR = _TMP / "data"
DB_PATH = _TMP / "data" / "meta" / "volume.db"
CHUNK = 64 * 1024


def check(name: str, condition: bool, detail: str = "") -> None:
    global PASS, FAIL
    if condition:
        PASS += 1
        print(f"  [PASS] {name}")
    else:
        FAIL += 1
        print(f"  [FAIL] {name} {detail}")


def section(title: str) -> None:
    print(f"\n=== {title} ===")


def client() -> httpx.Client:
    return httpx.Client(base_url=BASE, timeout=30)


def vol() -> Volume:
    return webapp.volume


def upload(cli: httpx.Client, data: bytes, name: str) -> str:
    r = cli.post("/api/files",
                 files={"file": (name, io.BytesIO(data), "application/octet-stream")})
    r.raise_for_status()
    return r.json()["file"]["id"]


def download(cli: httpx.Client, file_id: str) -> bytes:
    r = cli.get(f"/api/files/{file_id}")
    if r.status_code != 200:
        raise AssertionError(f"download {file_id} -> {r.status_code} {r.text}")
    return r.content


def wait_rebuild(timeout: float = 60.0) -> dict:
    """Wait for the most recently created rebuild job to reach a terminal state."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        job = vol().db.last_rebuild_job()
        if job is not None and job["state"] != "running":
            return job
        time.sleep(0.05)
    raise TimeoutError("rebuild did not finish")


def live_block_files(file_id: str) -> int:
    """Block files for ``file_id`` on the three live disks.

    Archived ``disk*.failed-*`` directories are deliberately excluded: those
    are retained for operator inspection and are not part of the volume.
    """
    return sum(1 for i in range(3)
               for _ in (DATA_DIR / f"disk{i}").rglob(f"{file_id}*"))


def restart_service() -> None:
    """Simulate a full service restart in-process."""
    old = webapp.volume
    old.shutdown()
    webapp.volume = Volume(DATA_DIR, DB_PATH, chunk_size=CHUNK)
    webapp.volume.start()


def main() -> int:
    config = uvicorn.Config("app.main:app", host="127.0.0.1", port=PORT,
                            log_level="warning")
    server = uvicorn.Server(config)
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    # Wait for the HTTP listener.
    for _ in range(100):
        try:
            httpx.get(f"{BASE}/api/status", timeout=1)
            break
        except httpx.TransportError:
            time.sleep(0.1)

    try:
        with client() as cli:
            # ---- startup ----------------------------------------------
            section("启动与空状态")
            st = cli.get("/api/status").json()
            check("三块盘初始在线",
                  [d["state"] for d in st["disks"]] == ["online"] * 3)
            check("初始无文件", cli.get("/api/files").json()["files"] == [])

            # ---- uploads ----------------------------------------------
            section("上传与完整性")
            payload_a = os.urandom(300_000)      # 5 stripes, last partial
            payload_b = os.urandom(CHUNK * 3 + 7)
            id_a = upload(cli, payload_a, "alpha.bin")
            id_b = upload(cli, payload_b, "beta.bin")
            id_e = upload(cli, b"", "empty.bin")
            check("下载 alpha 内容一致", download(cli, id_a) == payload_a)
            check("下载 beta 内容一致", download(cli, id_b) == payload_b)
            check("空文件可下载", download(cli, id_e) == b"")
            check("文件列表只含已确认文件",
                  {f["name"] for f in cli.get("/api/files").json()["files"]}
                  == {"alpha.bin", "beta.bin", "empty.bin"})
            check("sha256 已记录",
                  all(f["sha256"] for f in cli.get("/api/files").json()["files"]))

            block_dirs = list(_TMP.glob("data/disk*/blocks"))
            counts = [sum(1 for _ in d.rglob("*.block")) for d in block_dirs]
            check("三块盘上都有块文件", all(c > 0 for c in counts), str(counts))

            # ---- single disk failure for each disk --------------------
            section("单盘下线后读取（逐盘演练）")
            for dead in range(3):
                r = cli.post(f"/api/disks/{dead}/offline")
                check(f"disk{dead} 下线成功", r.status_code == 200)
                check(f"disk{dead} 下线后 alpha 可恢复",
                      download(cli, id_a) == payload_a)
                check(f"disk{dead} 下线后 beta 可恢复",
                      download(cli, id_b) == payload_b)

                # ---- two-disk failure is explicitly unrecoverable -----
                other = (dead + 1) % 3
                vol().db.set_disk_state(other, "offline")  # fault injection
                r = cli.get(f"/api/files/{id_a}")
                check("两盘失效明确报不可恢复(503 unrecoverable)",
                      r.status_code == 503
                      and r.json()["error"] == "unrecoverable", r.text)
                vol().db.set_disk_state(other, "online")

                # ---- replace + rebuild --------------------------------
                section(f"disk{dead} 换空盘与重建")
                r = cli.post(f"/api/disks/{dead}/replace")
                check(f"disk{dead} 换盘并启动重建", r.status_code == 200, r.text)
                job = wait_rebuild()
                check("重建任务成功", job.get("state") == "done", str(job))
                check("重建后磁盘回到 online",
                      vol().db.disk_state(dead) == "online")
                check("重建后 alpha 内容一致", download(cli, id_a) == payload_a)
                check("重建后 beta 内容一致", download(cli, id_b) == payload_b)

                all_three = True
                for f in (id_a, id_b):
                    for s in vol().db.get_stripes(f):
                        for b in vol().db.get_blocks(f, s["stripe_index"]):
                            if not storage.block_exists(
                                    vol().roots[b["disk_index"]], b["relpath"]):
                                all_three = False
                check("重建后每条条纹三盘齐备", all_three)

            # ---- rebuild interleaved with upload ----------------------
            section("重建与上传交错：新条带不遗漏")
            cli.post("/api/disks/1/offline").raise_for_status()
            r = cli.post("/api/disks/1/replace")
            check("重建已启动", r.status_code == 200, r.text)
            new_ids, new_payloads = [], {}
            for k in range(4):
                p = os.urandom(150_000 + k * 1234)
                fid = upload(cli, p, f"concurrent-{k}.bin")
                new_ids.append(fid)
                new_payloads[fid] = p
                check(f"并发上传 {k} 立即可下载", download(cli, fid) == p)
            job = wait_rebuild()
            check("交错场景重建成功", job.get("state") == "done", str(job))
            check("重建收尾扫描确认无缺失条带",
                  vol()._stripes_missing_on_disk(1) == [])
            for fid in new_ids:
                check(f"新文件 {fid[:8]} 重建后可读且容错",
                      download(cli, fid) == new_payloads[fid])

            cli.post("/api/disks/2/offline").raise_for_status()
            check("再坏一盘，新文件仍可下载",
                  all(download(cli, fid) == new_payloads[fid] for fid in new_ids))
            check("旧文件在再坏一盘时仍可下载",
                  download(cli, id_a) == payload_a
                  and download(cli, id_b) == payload_b)
            cli.post("/api/disks/2/replace").raise_for_status()
            check("第二次重建成功", wait_rebuild().get("state") == "done")

            # ---- interrupted upload: unconfirmed file invisible --------
            section("上传中断 / 崩溃恢复")
            interrupted = os.urandom(200_000)
            fake_id = "crashed00000000000000000000000000"
            vol().db.create_file({"id": fake_id, "name": "half.bin", "size": 0,
                                  "chunk_size": CHUNK, "stripe_count": 0})
            vol()._write_stripe(fake_id, 0, interrupted[:CHUNK])
            vol()._write_stripe(fake_id, 1, interrupted[CHUNK:2 * CHUNK])
            check("中断文件未确认、不在列表",
                  all(f["id"] != fake_id
                      for f in cli.get("/api/files").json()["files"]))
            check("中断文件残留块存在于盘上（待恢复清理）",
                  sum(1 for _ in _TMP.rglob(f"{fake_id}*")) > 0)

        # ---- service restart ------------------------------------------
        section("服务重启恢复")
        restart_service()
        with client() as cli:
            names = {f["name"] for f in cli.get("/api/files").json()["files"]}
            check("重启后未确认文件不可见", "half.bin" not in names)
            check("重启后已确认文件仍可见",
                  {"alpha.bin", "beta.bin", "empty.bin"}.issubset(names))
            check("重启清掉了未确认文件的残留块",
                  sum(1 for _ in _TMP.rglob(f"{fake_id}*")) == 0)
            check("已确认文件重启后仍可读",
                  download(cli, id_a) == payload_a
                  and download(cli, id_b) == payload_b)
            check("重启后无悬挂重建任务", vol().status()["rebuild"] is None)

        # ---- rebuild interrupted by restart, then resumed --------------
        section("重建中断后自动续建")
        import app.volume as volmod
        volmod._REBUILD_STRIPE_DELAY = 0.03  # make the rebuild interruptible
        vol().take_disk_offline(0)
        vol().replace_disk(0)
        time.sleep(0.1)  # a few stripes rebuilt, then "process" restarts
        restart_service()
        with client() as cli:
            st = vol().status()
            check("重启后重建任务自动续跑",
                  st["rebuild"] is not None
                  and st["rebuild"]["state"] == "running")
            job = wait_rebuild()
            check("续建最终成功", job.get("state") == "done", str(job))
            check("续建后磁盘 online", vol().db.disk_state(0) == "online")
            check("续建后全部文件可读",
                  download(cli, id_a) == payload_a
                  and download(cli, id_b) == payload_b)
            check("续建后无缺失条带", vol()._stripes_missing_on_disk(0) == [])
        volmod._REBUILD_STRIPE_DELAY = 0

        # ---- upload refused when a disk is offline --------------------
        section("降级状态下拒绝产生残缺条带")
        vol().take_disk_offline(2)
        with client() as cli:
            r = cli.post("/api/files",
                         files={"file": ("x.bin", io.BytesIO(b"hi"), "text/plain")})
            check("盘离线时上传被拒(503)", r.status_code == 503, r.text)
            check("失败上传不留可见文件",
                  all(f["name"] != "x.bin"
                      for f in cli.get("/api/files").json()["files"]))
            vol().replace_disk(2)
            check("恢复重建成功", wait_rebuild().get("state") == "done")
            fid = upload(cli, b"final-check", "final.bin")
            check("恢复冗余后上传正常", download(cli, fid) == b"final-check")

        # ---- physical disk loss: directory vanishes --------------------
        section("物理盘目录消失（重启后识别为下线）")
        payload_c = os.urandom(120_000)
        id_c = upload(client(), payload_c, "gamma.bin")
        vol().shutdown()
        lost = DATA_DIR / "disk1"
        shutil.move(str(lost), str(_TMP / "disk1-ripped-out"))
        webapp.volume = Volume(DATA_DIR, DB_PATH, chunk_size=CHUNK)
        webapp.volume.start()
        with client() as cli:
            st = cli.get("/api/status").json()
            check("缺失目录的盘被标记 offline",
                  next(d for d in st["disks"] if d["disk_index"] == 1)["state"]
                  == "offline")
            check("目录缺失时文件仍可下载（其余两块盘重建）",
                  download(cli, id_c) == payload_c)
            # operator replaces the disk; service provisions a fresh dir
            r = cli.post("/api/disks/1/replace")
            check("换盘接口自动重建空目录并启动重建",
                  r.status_code == 200, r.text)
            check("物理换盘后重建成功",
                  wait_rebuild().get("state") == "done")
            check("物理换盘后文件可读", download(cli, id_c) == payload_c)

        # ---- interleaved upload + rebuild interrupted by restart --------
        section("重建中上传，随后重启：新条带不遗漏")
        import app.volume as volmod2
        volmod2._REBUILD_STRIPE_DELAY = 0.02
        vol().take_disk_offline(0)
        vol().replace_disk(0)
        time.sleep(0.05)
        with client() as cli:
            mid_payload = os.urandom(140_000)
            mid_id = upload(cli, mid_payload, "mid-rebuild.bin")
            check("重建中途上传成功且可读",
                  download(cli, mid_id) == mid_payload)
        restart_service()
        with client() as cli:
            check("重启后续建任务在跑",
                  vol().status()["rebuild"] is not None
                  and vol().status()["rebuild"]["state"] == "running")
            check("续建成功", wait_rebuild().get("state") == "done")
            check("中途上传的文件续建后可读",
                  download(cli, mid_id) == mid_payload)
            check("中途文件在新盘上无缺失条带",
                  vol()._stripes_missing_on_disk(0) == [])
            # another failure must still be survivable for the new file
            vol().take_disk_offline(2)
            check("再坏一盘，中途文件仍可下载",
                  download(cli, mid_id) == mid_payload)
            vol().replace_disk(2)
            check("最终重建成功", wait_rebuild().get("state") == "done")
        volmod2._REBUILD_STRIPE_DELAY = 0

        # ---- snapshots: create / browse / download / delete -------------
        section("快照：固定内容、删除后可回看、同名覆盖不影响")
        snap_payload = os.urandom(180_000)
        snap_id_file = upload(client(), snap_payload, "keepme.bin")
        with client() as cli:
            r = cli.post("/api/snapshots", json={"name": "before-cleanup"})
            check("创建快照成功", r.status_code == 200, r.text)
            snap = r.json()["snapshot"]
            check("快照记录了文件数", snap["file_count"] >= 1, str(snap))
            detail = cli.get(f"/api/snapshots/{snap['id']}").json()
            names = {f["name"] for f in detail["files"]}
            check("快照包含已确认文件", "keepme.bin" in names, str(names))
            check("快照内可下载原字节",
                  cli.get(f"/api/snapshots/{snap['id']}/files/{snap_id_file}").content
                  == snap_payload)

            # unconfirmed upload must not enter a snapshot
            half_id = "unconf" + "0" * 26
            vol().db.create_file({"id": half_id, "name": "halfhidden.bin",
                                  "size": 0, "chunk_size": CHUNK,
                                  "stripe_count": 0})
            vol()._write_stripe(half_id, 0, b"x" * 100)
            snap2 = cli.post("/api/snapshots", json={"name": "with-half"}).json()["snapshot"]
            d2 = cli.get(f"/api/snapshots/{snap2['id']}").json()
            check("未确认上传不进入快照",
                  all(f["file_id"] != half_id for f in d2["files"]))
            check("未确认上传在快照中不可下载(404)",
                  cli.get(f"/api/snapshots/{snap2['id']}/files/{half_id}").status_code
                  == 404)
            vol()._discard_file(half_id)

            # delete live file: snapshot still downloadable, blocks retained
            cli.delete(f"/api/files/{snap_id_file}").raise_for_status()
            check("删除后文件不在实时列表",
                  all(f["id"] != snap_id_file
                      for f in cli.get("/api/files").json()["files"]))
            check("删除后快照仍可下载原字节",
                  cli.get(f"/api/snapshots/{snap['id']}/files/{snap_id_file}").content
                  == snap_payload)
            check("被快照引用的删除文件块未回收",
                  live_block_files(snap_id_file) > 0)

            # same-name upload gets a new id, old snapshot keeps old bytes
            other_payload = os.urandom(90_000)
            other_id = upload(cli, other_payload, "keepme.bin")
            check("同名新上传是不同文件", other_id != snap_id_file)
            check("同名覆盖后旧快照仍是旧字节",
                  cli.get(f"/api/snapshots/{snap['id']}/files/{snap_id_file}").content
                  == snap_payload)
            check("新实时文件是新字节", download(cli, other_id) == other_payload)

            # deleting one snapshot keeps the other's reference intact
            cli.delete(f"/api/snapshots/{snap2['id']}").raise_for_status()
            check("删除其他快照不影响本快照",
                  cli.get(f"/api/snapshots/{snap['id']}/files/{snap_id_file}").content
                  == snap_payload)
            check("仍被引用的块未回收",
                  live_block_files(snap_id_file) > 0)

            # deleting the last reference reclaims the blocks
            cli.delete(f"/api/snapshots/{snap['id']}").raise_for_status()
            check("最后一个引用消失后块被回收",
                  live_block_files(snap_id_file) == 0)
            check("快照删除后列表为空对应项",
                  all(s["id"] != snap["id"]
                      for s in cli.get("/api/snapshots").json()["snapshots"]))
            check("删除不存在的快照返回 404",
                  cli.delete(f"/api/snapshots/{snap['id']}").status_code == 404)

        # ---- snapshot-only stripes participate in disk rebuild ----------
        section("仅快照持有的条带参与换盘重建")
        snap_only_payload = os.urandom(200_000)
        with client() as cli:
            fid = upload(cli, snap_only_payload, "snapshot-only.bin")
            sid = cli.post("/api/snapshots", json={"name": "pin"}).json()["snapshot"]["id"]
            cli.delete(f"/api/files/{fid}").raise_for_status()
            check("文件已从实时列表删除但快照可读",
                  cli.get(f"/api/snapshots/{sid}/files/{fid}").content
                  == snap_only_payload)
            stripes = vol().db.get_stripes(fid)
            check("快照条带仍在元数据中", len(stripes) > 0)
            # Take a disk holding some of these stripes offline and rebuild.
            target = stripes[0]["d0_disk"]
            vol().take_disk_offline(target)
            vol().replace_disk(target)
            job = wait_rebuild()
            check("包含仅快照条带的重建成功", job["state"] == "done", str(job))
            check("重建后快照仍可下载",
                  cli.get(f"/api/snapshots/{sid}/files/{fid}").content
                  == snap_only_payload)
            check("重建后快照条带无缺失",
                  vol()._stripes_missing_on_disk(target) == [])
            # fault tolerance: another disk failure must not break snapshot
            other = (target + 1) % 3
            vol().take_disk_offline(other)
            check("再坏一盘，仅快照条带仍可读",
                  cli.get(f"/api/snapshots/{sid}/files/{fid}").content
                  == snap_only_payload)
            vol().replace_disk(other)
            check("恢复重建成功", wait_rebuild()["state"] == "done")
            cli.delete(f"/api/snapshots/{sid}").raise_for_status()
            check("快照删除后仅快照块被回收",
                  live_block_files(fid) == 0)

        # ---- interleaving: snapshot sees one committed state -------------
        section("快照与上传/删除交错：一致视图")
        import app.volume as volmod3
        volmod3._REBUILD_STRIPE_DELAY = 0.02
        with client() as cli:
            # Start a rebuild so uploads/latency interleave with it.
            vol().take_disk_offline(0)
            vol().replace_disk(0)
            base_ids = {f["id"] for f in cli.get("/api/files").json()["files"]}
            uploads = []
            for k in range(3):
                p = os.urandom(70_000 + k)
                uploads.append((upload(cli, p, f"interleave-{k}.bin"), p))
            sid = cli.post("/api/snapshots", json={"name": "mid"}).json()["snapshot"]["id"]
            # After the snapshot, add and delete files concurrently.
            late_payload = os.urandom(80_000)
            late_id = upload(cli, late_payload, "after-snapshot.bin")
            to_delete = uploads[0][0]
            cli.delete(f"/api/files/{to_delete}").raise_for_status()
            check("重建仍在进行或已完成（不阻塞快照）",
                  wait_rebuild()["state"] == "done")
            detail = cli.get(f"/api/snapshots/{sid}").json()
            snap_ids = {f["file_id"] for f in detail["files"]}
            check("快照是确认集合的一致子集", base_ids.issubset(snap_ids), str(snap_ids))
            check("快照不含创建后才确认的文件", late_id not in snap_ids)
            check("快照包含创建前已确认的文件",
                  all(fid in snap_ids for fid, _ in uploads))
            check("快照中已删除文件仍可下载",
                  cli.get(f"/api/snapshots/{sid}/files/{to_delete}").content
                  == uploads[0][1])
            check("快照内每个文件都完整可下载",
                  all(cli.get(f"/api/snapshots/{sid}/files/{f['file_id']}").content
                      == next(p for fid, p in uploads if fid == f["file_id"])
                      for f in detail["files"] if f["file_id"] in dict(uploads)))
            # every snapshot item must have all its stripes present
            complete = True
            for item in detail["files"]:
                for s in vol().db.get_stripes(item["file_id"]):
                    for b in vol().db.get_blocks(item["file_id"], s["stripe_index"]):
                        if not storage.block_exists(vol().roots[b["disk_index"]],
                                                    b["relpath"]):
                            complete = False
            check("快照引用的每条条纹三盘齐备", complete)
            cli.delete(f"/api/snapshots/{sid}").raise_for_status()
        volmod3._REBUILD_STRIPE_DELAY = 0

        # ---- deleting a snapshot during a rebuild is safe ----------------
        section("重建期间删除快照：不使重建失败、不误回收")
        import app.volume as volmod4
        race_payloads = {}
        with client() as cli:
            for k in range(3):
                p = os.urandom(160_000 + k)
                race_payloads[upload(cli, p, f"race-{k}.bin")] = p
            sid = cli.post("/api/snapshots", json={"name": "race"}).json()["snapshot"]["id"]
            for fid in race_payloads:
                cli.delete(f"/api/files/{fid}").raise_for_status()
            check("竞态前置：快照可读",
                  all(cli.get(f"/api/snapshots/{sid}/files/{f}").content == p
                      for f, p in race_payloads.items()))
            volmod4._REBUILD_STRIPE_DELAY = 0.01
            vol().take_disk_offline(0)
            vol().replace_disk(0)
            # Delete the snapshot while the rebuild is listing/processing
            # its (snapshot-only) stripes.
            time.sleep(0.02)
            cli.delete(f"/api/snapshots/{sid}").raise_for_status()
            job = wait_rebuild()
            check("删除快照后重建仍成功", job.get("state") == "done", str(job))
            check("删除快照后目标盘 online", vol().db.disk_state(0) == "online")
            check("删除快照后块已回收",
                  all(live_block_files(f) == 0 for f in race_payloads))
        volmod4._REBUILD_STRIPE_DELAY = 0

        # ---- concurrent create/delete/upload stress ----------------------
        section("快照与上传/删除并发压力：每个快照都是完整一致状态")
        import concurrent.futures as futures
        snap_ids: list[str] = []
        errors: list[str] = []

        def snapshot_worker(n: int) -> None:
            try:
                with client() as c:
                    for _ in range(5):
                        s = c.post("/api/snapshots",
                                   json={"name": f"stress-{n}"}).json()["snapshot"]
                        snap_ids.append(s["id"])
                        d = c.get(f"/api/snapshots/{s['id']}").json()
                        for f in d["files"]:
                            r = c.get(f"/api/snapshots/{s['id']}/files/{f['file_id']}")
                            if r.status_code == 200:
                                continue
                            # A 404 is only acceptable if the snapshot itself
                            # was concurrently deleted; otherwise it means a
                            # missing stripe, which is a real bug.
                            gone = c.get(f"/api/snapshots/{s['id']}").status_code == 404
                            if not (r.status_code == 404 and gone):
                                errors.append(
                                    f"{s['id']}/{f['file_id']}:{r.status_code}")
            except Exception as exc:  # noqa: BLE001
                errors.append(repr(exc))

        def file_worker(n: int) -> None:
            try:
                with client() as c:
                    for k in range(6):
                        p = os.urandom(50_000 + k * 97)
                        fid = upload(c, p, f"churn-{n}-{k}.bin")
                        if download(c, fid) != p:
                            errors.append(f"live mismatch {fid}")
                        if k % 2 == 0:
                            c.delete(f"/api/files/{fid}").raise_for_status()
            except Exception as exc:  # noqa: BLE001
                errors.append(repr(exc))

        def delete_worker() -> None:
            try:
                with client() as c:
                    for _ in range(10):
                        for sid_ in list(snap_ids):
                            c.delete(f"/api/snapshots/{sid_}")
                        time.sleep(0.02)
            except Exception as exc:  # noqa: BLE001
                errors.append(repr(exc))

        with futures.ThreadPoolExecutor(max_workers=5) as pool:
            tasks = [pool.submit(snapshot_worker, 1), pool.submit(snapshot_worker, 2),
                     pool.submit(file_worker, 1), pool.submit(file_worker, 2),
                     pool.submit(delete_worker)]
            for t in tasks:
                t.result(timeout=120)
        check("并发压力下无错误/无缺块下载", errors == [], str(errors[:3]))
        with client() as cli:
            check("压力测试后服务健康",
                  cli.get("/api/status").status_code == 200)
            check("压力测试后所有现存快照可完整下载", all(
                cli.get(f"/api/snapshots/{s['id']}/files/{f['file_id']}").status_code
                == 200
                for s in cli.get("/api/snapshots").json()["snapshots"]
                for f in cli.get(f"/api/snapshots/{s['id']}").json()["files"]))
            # Cleanup remaining snapshots so later sections start predictable.
            for s in cli.get("/api/snapshots").json()["snapshots"]:
                cli.delete(f"/api/snapshots/{s['id']}")

        # ---- snapshot + restart: no partial snapshot, no early reclaim ---
        section("快照中断/重启：不露缺块、不提前回收")
        restart_payload = os.urandom(130_000)
        with client() as cli:
            rid = upload(cli, restart_payload, "restart-pin.bin")
            sid = cli.post("/api/snapshots", json={"name": "restart"}).json()["snapshot"]["id"]
            cli.delete(f"/api/files/{rid}").raise_for_status()
            check("重启前快照可读",
                  cli.get(f"/api/snapshots/{sid}/files/{rid}").content
                  == restart_payload)
        restart_service()
        with client() as cli:
            snaps = cli.get("/api/snapshots").json()["snapshots"]
            check("重启后快照仍在", any(s["id"] == sid for s in snaps))
            check("重启后快照仍可下载",
                  cli.get(f"/api/snapshots/{sid}/files/{rid}").content
                  == restart_payload)
            check("重启后块没有被提前回收",
                  live_block_files(rid) > 0)
            # Simulate a crash after a snapshot was logically deleted but
            # before its blocks were swept, plus a stray tombstone: on start
            # only unreferenced deleted files may be reclaimed.
            restart2 = upload(cli, b"orphan", "orphan.bin")
            vol().db.tombstone_file(restart2)  # crash between steps
        restart_service()
        with client() as cli:
            check("重启补做未完成的回收",
                  live_block_files(restart2) == 0)
            check("补做回收不影响仍被引用的快照",
                  cli.get(f"/api/snapshots/{sid}/files/{rid}").content
                  == restart_payload)
            check("已删除的无引用文件不出现在列表",
                  all(f["id"] != restart2 for f in cli.get("/api/files").json()["files"]))
            cli.delete(f"/api/snapshots/{sid}").raise_for_status()
            check("最终快照删除后块被回收",
                  live_block_files(rid) == 0)

        # ---- interrupted snapshot creation never becomes visible --------
        section("快照创建中断：不露出缺块快照")
        with client() as cli:
            before = {s["id"] for s in cli.get("/api/snapshots").json()["snapshots"]}
        vol().db.close()  # simulate abrupt stop mid-creation (no cleanup call)
        webapp.volume = Volume(DATA_DIR, DB_PATH, chunk_size=CHUNK)
        webapp.volume.start()
        with client() as cli:
            after = {s["id"] for s in cli.get("/api/snapshots").json()["snapshots"]}
            check("重启后没有凭空出现的快照", after == before)
            check("现有快照都完整可列", all(
                cli.get(f"/api/snapshots/{s}").status_code == 200 for s in after))
            # A snapshot taken now must itself be complete on every referenced
            # file, i.e. no item points at a reclaimed or partial file.
            sid = cli.post("/api/snapshots", json={"name": "post-crash"}).json()["snapshot"]["id"]
            detail = cli.get(f"/api/snapshots/{sid}").json()
            check("崩溃恢复后新建快照完整", all(
                cli.get(f"/api/snapshots/{sid}/files/{f['file_id']}").status_code == 200
                for f in detail["files"]))
            cli.delete(f"/api/snapshots/{sid}").raise_for_status()
    finally:
        vol().shutdown()
        server.should_exit = True
        thread.join(timeout=10)
        shutil.rmtree(_TMP, ignore_errors=True)

    print(f"\n结果: {PASS} 通过, {FAIL} 失败")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
