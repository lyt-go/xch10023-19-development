"""Durable handoff queue. Each acquisition and acknowledgement is a single transaction.

Consumption progress only records the last sequence, so this module additionally
exposes an expectation ledger and a voucher-based backlog lookup. A backlog read
returns a snapshot of the scanned window and a cursor boundary; confirmations
that arrive while a caller is paging are traced against the snapshot instead of
silently moving entries between pages.
"""

from contextlib import contextmanager
import json
import os
from pathlib import Path
import re
import sqlite3
import time
from uuid import uuid4

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

router = APIRouter(prefix="/api/dispatch", tags=["投递"])

SCHEMA = (
    "CREATE TABLE IF NOT EXISTS deliveries ("
    "id INTEGER PRIMARY KEY, reference TEXT UNIQUE NOT NULL, message TEXT NOT NULL, "
    "worker TEXT, token TEXT, expires REAL, done INTEGER NOT NULL DEFAULT 0, "
    "node TEXT, seq INTEGER)",
    "CREATE TABLE IF NOT EXISTS backlog_expectations ("
    "node TEXT NOT NULL, seq INTEGER NOT NULL, reference TEXT NOT NULL, "
    "message TEXT, created REAL NOT NULL, PRIMARY KEY(node, seq))",
    "CREATE TABLE IF NOT EXISTS backlog_snapshots ("
    "token TEXT PRIMARY KEY, node TEXT NOT NULL, start_seq INTEGER NOT NULL, "
    "end_seq INTEGER NOT NULL, created REAL NOT NULL, items TEXT NOT NULL)",
    "CREATE TABLE IF NOT EXISTS dispatch_events ("
    "id INTEGER PRIMARY KEY, delivery_id INTEGER, node TEXT, seq INTEGER, "
    "kind TEXT NOT NULL, at REAL NOT NULL, detail TEXT)",
    "CREATE TABLE IF NOT EXISTS replay_approvals ("
    "id INTEGER PRIMARY KEY, voucher TEXT NOT NULL, node TEXT NOT NULL, seq INTEGER NOT NULL, "
    "state TEXT NOT NULL, reason TEXT, delivery_id INTEGER, at REAL NOT NULL, "
    "UNIQUE(voucher, seq))",
)

SEQUENCE_PATTERN = re.compile(r"^(.+?)-(\d+)$")

SEQUENCE_SPAN_MAX = 5000

UNSENT = "未发出"
RUNNING = "正在执行"
RECEIPTED = "已有回执"
STATES = (UNSENT, RUNNING, RECEIPTED)


class Delivery(BaseModel):
    reference: str = Field(min_length=1, max_length=100, pattern=r"\S")
    message: str = Field(min_length=1, max_length=2000, pattern=r"\S")
    node: str | None = Field(default=None, min_length=1, max_length=100, pattern=r"\S")
    sequence: int | None = Field(default=None, ge=0)


class Lease(BaseModel):
    worker: str = Field(min_length=1, max_length=100, pattern=r"\S")
    reference: str | None = Field(default=None, min_length=1, max_length=100)


class Receipt(BaseModel):
    token: str = Field(min_length=1, max_length=100)


class Expectation(BaseModel):
    node: str = Field(min_length=1, max_length=100, pattern=r"\S")
    sequence: int = Field(ge=0)
    reference: str | None = Field(default=None, min_length=1, max_length=100, pattern=r"\S")
    message: str | None = Field(default=None, max_length=2000)


class BacklogQuery(BaseModel):
    node: str = Field(min_length=1, max_length=100, pattern=r"\S")
    start: int | None = Field(default=None, ge=0)
    end: int | None = Field(default=None, ge=0)
    size: int = Field(default=20, ge=1, le=200)
    page: int = Field(default=1, ge=1)
    after: int | None = Field(default=None, ge=0, description="续读：上一页边界 after_key")
    voucher: str | None = Field(
        default=None,
        min_length=1,
        max_length=200,
        description="续读已有凭证时只按凭证结构翻页，不重新扫描台账",
    )


class ReplayApprovalRequest(BaseModel):
    voucher: str = Field(min_length=1, max_length=200)
    sequence: int = Field(ge=0)
    reason: str = Field(min_length=1, max_length=2000)


def split_reference(reference: str) -> tuple[str | None, int | None]:
    """Derive node and sequence from a reference such as ``C19-53``."""
    match = SEQUENCE_PATTERN.match(reference)
    if match is None:
        return None, None
    return match.group(1), int(match.group(2))


def classify(row, now: float | None = None) -> str:
    """Map a delivery row to 未发出 / 正在执行 / 已有回执."""
    if row is None:
        return UNSENT
    if row["done"]:
        return RECEIPTED
    now = time.time() if now is None else now
    if row["token"] and (row["expires"] or 0) > now:
        return RUNNING
    return UNSENT


def log_event(conn, *, kind: str, node=None, seq=None, delivery_id=None, detail=None):
    conn.execute(
        "INSERT INTO dispatch_events(delivery_id,node,seq,kind,at,detail) VALUES (?,?,?,?,?,?)",
        (delivery_id, node, seq, kind, time.time(),
         json.dumps(detail, ensure_ascii=False) if detail is not None else None),
    )


@contextmanager
def database():
    path = Path(os.environ.get("DISPATCH_DB", "runtime/dispatch.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            for statement in SCHEMA:
                conn.execute(statement)
            for column, kind in (("node", "TEXT"), ("seq", "INTEGER")):
                names = {row["name"] for row in conn.execute("PRAGMA table_info(deliveries)")}
                if column not in names:
                    conn.execute(f"ALTER TABLE deliveries ADD COLUMN {column} {kind}")
            conn.execute("CREATE INDEX IF NOT EXISTS deliveries_node_seq ON deliveries(node, seq)")
            conn.execute("BEGIN IMMEDIATE")
            yield conn
    finally:
        conn.close()


def public(row):
    state = (
        "已完成"
        if row["done"]
        else "执行中"
        if (row["expires"] or 0) > time.time()
        else "待领取"
    )
    return dict(
        id=row["id"],
        reference=row["reference"],
        message=row["message"],
        state=state,
        worker=row["worker"],
    )


@router.post("/jobs")
def enqueue(item: Delivery):
    node, seq = item.node, item.sequence
    parsed_node, parsed_seq = split_reference(item.reference)
    if node is None or seq is None:
        node = node if node is not None else parsed_node
        seq = seq if seq is not None else parsed_seq
    elif parsed_node is not None and (node, seq) != (parsed_node, parsed_seq):
        raise HTTPException(422, "编号与节点/序号不一致")
    with database() as conn:
        if node is not None and seq is not None:
            clash = conn.execute(
                "SELECT reference FROM deliveries WHERE node=? AND seq=? AND reference<>?",
                (node, seq, item.reference),
            ).fetchone()
            if clash is not None:
                raise HTTPException(409, f"节点 {node} 的编号 {seq} 已用于 {clash['reference']}")
        conn.execute(
            "INSERT INTO deliveries(reference,message,node,seq) VALUES (?,?,?,?) "
            "ON CONFLICT(reference) DO NOTHING",
            (item.reference, item.message, node, seq),
        )
        row = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (item.reference,)
        ).fetchone()
        if row["message"] != item.message:
            raise HTTPException(409, "该业务编号已用于另一条消息")
        log_event(conn, kind="登记投递", node=row["node"], seq=row["seq"],
                  delivery_id=row["id"], detail={"reference": row["reference"]})
        return public(row)


@router.get("/jobs")
def jobs():
    with database() as conn:
        return [
            public(row)
            for row in conn.execute(
                "SELECT * FROM deliveries ORDER BY id DESC LIMIT 100"
            )
        ]


@router.post("/claim")
def claim(item: Lease):
    with database() as conn:
        now = time.time()
        if item.reference is not None:
            row = conn.execute(
                "SELECT * FROM deliveries WHERE reference=?", (item.reference,)
            ).fetchone()
            if row is None:
                raise HTTPException(409, "该业务编号不存在")
            if row["done"] or classify(row, now) == RUNNING:
                raise HTTPException(409, "该业务编号已经结项或正在执行")
        else:
            row = conn.execute(
                "SELECT * FROM deliveries WHERE done=0 AND COALESCE(expires,0)<=? ORDER BY id LIMIT 1",
                (now,),
            ).fetchone()
            if row is None:
                raise HTTPException(409, "暂时没有可领取的投递")
        token = uuid4().hex
        conn.execute(
            "UPDATE deliveries SET worker=?,token=?,expires=? WHERE id=?",
            (item.worker, token, now + 60, row["id"]),
        )
        log_event(conn, kind="领取租约", node=row["node"], seq=row["seq"],
                  delivery_id=row["id"], detail={"worker": item.worker, "expires": now + 60})
        return dict(id=row["id"], token=token, expires=now + 60)


@router.post("/jobs/{job_id}/ack")
def acknowledge(job_id: int, receipt: Receipt):
    with database() as conn:
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        if row["token"] != receipt.token or (
            not row["done"] and row["expires"] <= time.time()
        ):
            raise HTTPException(409, "租约已失效，重新领取后确认")
        conn.execute("UPDATE deliveries SET done=1 WHERE id=?", (job_id,))
        log_event(conn, kind="完成回执", node=row["node"], seq=row["seq"],
                  delivery_id=job_id, detail={"worker": row["worker"]})
        return dict(
            id=job_id,
            state="已完成",
            eligible_for_replay=False,
            detail="该编号已有回执，已经结项，重放核准不会再次派发",
        )


def expect_reference(node: str, seq: int, reference: str | None = None) -> str:
    return reference or f"{node}-{seq}"


def scan(conn, node: str, start: int, end: int) -> list[int]:
    """Collect the backlog of a contiguous sequence interval.

    A number counts as due when it has a delivery row or a registered
    expectation. Among due numbers, anything without a receipt is backlog:
    an open delivery (未发出 / 正在执行), or a due number whose delivery never
    arrived (use ``POST /backlog/expectations`` to materialize a discovered
    gap). A receipted number is closed and never listed, and the node's last
    sequence is never treated as proof that everything below it completed.
    """
    known = {
        int(row["seq"])
        for row in conn.execute(
            "SELECT seq FROM deliveries WHERE node=? AND seq IS NOT NULL", (node,)
        )
    }
    known |= {
        int(row["seq"])
        for row in conn.execute(
            "SELECT seq FROM backlog_expectations WHERE node=?", (node,)
        )
    }
    gaps = []
    for seq in range(start, end + 1):
        row = conn.execute(
            "SELECT done FROM deliveries WHERE node=? AND seq=?", (node, seq)
        ).fetchone()
        if row is not None and row["done"]:
            continue
        if seq in known:
            gaps.append(seq)
    return gaps


def item_status(conn, node: str, seq: int) -> dict:
    row = conn.execute(
        "SELECT * FROM deliveries WHERE node=? AND seq=?", (node, seq)
    ).fetchone()
    expected = conn.execute(
        "SELECT reference FROM backlog_expectations WHERE node=? AND seq=?", (node, seq)
    ).fetchone()
    has_approval = conn.execute(
        "SELECT 1 FROM replay_approvals WHERE node=? AND seq=?", (node, seq)
    ).fetchone()
    reference = (
        row["reference"] if row is not None
        else expected["reference"] if expected is not None
        else expect_reference(node, seq)
    )
    return dict(
        seq=seq,
        reference=reference,
        state=classify(row),
        expected=bool(expected),
        has_original=row is not None,
        replayed=bool(has_approval),
        delivery_id=row["id"] if row is not None else None,
        signal_key=seq,
    )


def node_delivery_open(conn, node: str, seq: int) -> bool:
    """An approval may be dispatched only while the original has no receipt."""
    row = conn.execute(
        "SELECT * FROM deliveries WHERE node=? AND seq=?", (node, seq)
    ).fetchone()
    return row is not None and classify(row) == UNSENT


def item_closed_at(conn, node: str, seq: int) -> float | None:
    """Return when the sequence last received a receipt, if it ever did."""
    row = conn.execute(
        "SELECT MAX(at) FROM dispatch_events WHERE node=? AND seq=? AND kind='完成回执'",
        (node, seq),
    ).fetchone()
    return row[0] if row else None


def snapshot_item(conn, snapshot: dict, entry: dict, now: float) -> dict:
    """Render one snapshot entry, reading its current receipt state separately."""
    latest = conn.execute(
        "SELECT * FROM deliveries WHERE node=? AND seq=?", (snapshot["node"], entry["seq"])
    ).fetchone()
    replayed = conn.execute(
        "SELECT 1 FROM replay_approvals WHERE node=? AND seq=?",
        (snapshot["node"], entry["seq"]),
    ).fetchone()
    return dict(
        seq=entry["seq"],
        reference=entry["reference"],
        state=classify(latest, now),
        snapshot_state=entry["state"],
        latest_state=classify(latest, now),
        in_snapshot=True,
        has_original=entry.get("delivery_id") is not None,
        replayed=replayed is not None,
        expected=entry.get("expected", False),
        delivery_id=entry.get("delivery_id"),
        signal_key=entry["seq"],
    )


def build_boundary(voucher: str, node: str, page: int, size: int,
                   reviewed: list[dict], total: int, remaining: int,
                   cursor: int | None = None) -> dict:
    """Describe the cursor boundary of a signed snapshot read.

    ``before_key``/``after_key`` are snapshot keys, never live counters: the
    next read continues with ``after=<after_key>`` strictly after the last key
    already returned for this snapshot, so a confirmation that lands between
    two page reads can neither duplicate an entry nor hide a later one.
    """
    if reviewed:
        first, last = reviewed[0]["seq"], reviewed[-1]["seq"]
    else:
        # An empty page still reports the cursor it was read from, so a
        # caller never rewinds to the start of the signed window.
        first, last = None, cursor
    return dict(
        voucher=voucher,
        node=node,
        page=page,
        size=size,
        reviewed=len(reviewed),
        of_total=total,
        boundary=dict(before_key=first, after_key=last, position="snapshot_keys"),
        after=last,
        next_page=page + 1 if remaining else None,
        remaining=remaining,
    )


def slice_window(frozen: list[dict], page: int, size: int,
                 after: int | None) -> tuple[list[dict], int]:
    """Pick one page from the signed list and report what remains after it."""
    if after is not None:
        start = next(
            (index for index, entry in enumerate(frozen) if entry["seq"] > after),
            len(frozen),
        )
    else:
        start = (page - 1) * size
    window = frozen[start:start + size]
    return window, max(len(frozen) - start - len(window), 0)


@router.post("/demo/c19")
def seed_c19():
    """Seed the C19 ledger used in the backlog drill.

    51 and 55 were enqueued but never received receipts; 52, 54 and 56 were
    delivered and receipted; 53 is enqueued and open until a late confirmation
    arrives. The node's recorded 最后序号 is 56, which proves nothing about 51—55.
    """
    closed = (52, 54, 56)
    with database() as conn:
        for seq in range(51, 57):
            reference = f"C19-{seq}"
            conn.execute(
                "INSERT INTO deliveries(reference,message,node,seq) "
                "VALUES (?,?,?,?) ON CONFLICT(reference) DO NOTHING",
                (reference, f"C19 消息 {seq}", "C19", seq),
            )
            row = conn.execute(
                "SELECT id FROM deliveries WHERE reference=?", (reference,)
            ).fetchone()
            log_event(conn, kind="登记投递", node="C19", seq=seq,
                      delivery_id=row["id"], detail={"reference": reference, "seeded": True})
        for seq in closed:
            conn.execute(
                "UPDATE deliveries SET done=1 WHERE reference=?", (f"C19-{seq}",)
            )
        conn.execute(
            "UPDATE deliveries SET done=0, worker=NULL, token=NULL, expires=NULL "
            "WHERE reference IN ('C19-51','C19-53','C19-55')"
        )
        for seq in closed:
            row = conn.execute(
                "SELECT id FROM deliveries WHERE reference=?", (f"C19-{seq}",)
            ).fetchone()
            log_event(conn, kind="初始回执", node="C19", seq=seq,
                      delivery_id=row["id"], detail={"seeded": True})
        return dict(node="C19", open=[51, 53, 55], receipted=list(closed),
                    recorded_last_seq=56)


@router.post("/backlog/expectations")
def record_expectation(item: Expectation):
    with database() as conn:
        reference = expect_reference(item.node, item.sequence, item.reference)
        existing = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (reference,)
        ).fetchone()
        if existing is not None and (
            existing["node"] != item.node or existing["seq"] != item.sequence
        ):
            raise HTTPException(409, "该业务编号已用于另一条投递")
        conn.execute(
            "INSERT INTO backlog_expectations(node,seq,reference,message,created) "
            "VALUES (?,?,?,?,?) ON CONFLICT(node,seq) DO UPDATE SET reference=excluded.reference",
            (item.node, item.sequence, reference, item.message, time.time()),
        )
        log_event(conn, kind="登记待补", node=item.node, seq=item.sequence,
                  detail={"reference": reference})
        return dict(node=item.node, seq=item.sequence, reference=reference,
                    message=item.message, state=classify(existing))


@router.get("/backlog/expectations")
def list_expectations(node: str | None = None, state: str | None = None):
    if state is not None and state not in STATES:
        raise HTTPException(422, f"状态必须是 {'、'.join(STATES)} 之一")
    with database() as conn:
        rows = conn.execute(
            "SELECT node, seq FROM backlog_expectations WHERE node=? OR ? IS NULL "
            "ORDER BY node, seq", (node, node)
        ).fetchall()
        result = []
        for row in rows:
            entry = item_status(conn, row["node"], row["seq"])
            entry["node"] = row["node"]
            result.append(entry)
        if state is not None:
            result = [entry for entry in result if entry["state"] == state]
        return {"node": node, "count": len(result), "items": result}


def freeze_item(conn, node: str, seq: int) -> dict:
    entry = item_status(conn, node, seq)
    return dict(seq=seq, reference=entry["reference"], state=entry["state"],
                expected=entry["expected"], delivery_id=entry["delivery_id"])


@router.post("/backlog/query")
def query_backlog(item: BacklogQuery):
    """Sign a voucher for the open backlog inside a node's sequence interval.

    The voucher freezes every open entry scanned for the interval, so later
    page reads and replay approvals are answered from the signed window rather
    than from whatever the live ledger looks like at that moment.
    """
    if item.start is not None and item.end is not None and item.start > item.end:
        raise HTTPException(422, "起始编号不能大于截止编号")
    with database() as conn:
        now = time.time()
        if item.voucher:
            # 续读：只按凭证结构翻页，不重新扫描台账，避免把已确认的编号
            # 从下一页挤掉，或在两页之间重复出现。
            if item.node != load_snapshot(conn, item.voucher)["node"]:
                raise HTTPException(422, "凭证属于另一个节点")
            return read_from_snapshot(conn, item.voucher,
                                      item.page, item.size, item.after, now, item.node)
        start, end = item.start, item.end
        if start is None or end is None:
            bounds = conn.execute(
                "SELECT MIN(seq), MAX(seq) FROM ("
                "SELECT seq FROM deliveries WHERE node=? AND seq IS NOT NULL "
                "UNION ALL SELECT seq FROM backlog_expectations WHERE node=?)",
                (item.node, item.node),
            ).fetchone()
            if bounds[1] is None:
                raise HTTPException(404, "该节点没有可用于确定区间的登记编号")
            start = int(bounds[0]) if start is None else start
            end = int(bounds[1]) if end is None else end
        if end - start + 1 > SEQUENCE_SPAN_MAX:
            raise HTTPException(422, f"单次待补区间最多 {SEQUENCE_SPAN_MAX} 个编号")
        if start > end:
            raise HTTPException(422, "起始编号不能大于截止编号")
        scanned = scan(conn, item.node, start, end)
        frozen = [freeze_item(conn, item.node, seq) for seq in scanned]
        token = uuid4().hex
        snapshot = {
            "node": item.node,
            "start": start,
            "end": end,
            "page": item.page,
            "size": item.size,
            "items": frozen,
        }
        conn.execute(
            "INSERT INTO backlog_snapshots(token,node,start_seq,end_seq,created,items) "
            "VALUES (?,?,?,?,?,?)",
            (token, item.node, start, end, now, json.dumps(snapshot, ensure_ascii=False)),
        )
        window, remaining = slice_window(frozen, item.page, item.size, None)
        items = [snapshot_item(conn, snapshot, entry, now) for entry in window]
        log_event(conn, kind="待补查询", node=item.node,
                  detail={"voucher": token, "start": start, "end": end,
                          "page": item.page, "items": [entry["seq"] for entry in frozen]})
        return dict(
            voucher=token,
            node=item.node,
            start=start,
            end=end,
            page=item.page,
            size=item.size,
            total=len(frozen),
            items=items,
            boundary=build_boundary(token, item.node, item.page, item.size,
                                    items, len(frozen), remaining),
        )


def load_snapshot(conn, voucher: str) -> dict:
    row = conn.execute(
        "SELECT * FROM backlog_snapshots WHERE token=?", (voucher,)
    ).fetchone()
    if row is None:
        raise HTTPException(404, "待补区间凭证不存在或已过期")
    snapshot = json.loads(row["items"])
    snapshot["token"] = voucher
    snapshot["created"] = row["created"]
    return snapshot


@router.get("/backlog/query")
def query_backlog_get(node: str, start: int | None = None, end: int | None = None,
                      size: int = 20, page: int = 1, after: int | None = None,
                      voucher: str | None = None):
    """Read-only alias of the voucher lookup, for 值班人 quick scans."""
    return query_backlog(BacklogQuery(node=node, start=start, end=end, size=size,
                                      page=page, after=after, voucher=voucher))


def read_from_snapshot(conn, voucher: str, page: int, size: int,
                       after: int | None, now: float, node: str) -> dict:
    """Page through an already signed voucher; the frozen list is authoritative."""
    snapshot = load_snapshot(conn, voucher)
    if node != snapshot["node"]:
        raise HTTPException(422, "凭证属于另一个节点")
    frozen = snapshot["items"]
    window, remaining = slice_window(frozen, page, size, after)
    items = [snapshot_item(conn, snapshot, entry, now) for entry in window]
    log_event(conn, kind="凭证翻页", node=snapshot["node"],
              detail={"voucher": voucher, "page": page, "after": after,
                      "items": [e["seq"] for e in window]})
    return dict(
        voucher=voucher,
        node=snapshot["node"],
        start=snapshot["start"],
        end=snapshot["end"],
        page=page,
        size=size,
        after=after,
        total=len(frozen),
        items=items,
        boundary=build_boundary(voucher, snapshot["node"], page, size,
                                items, len(frozen), remaining, after),
    )


@router.get("/backlog/query/{voucher}")
def read_backlog(voucher: str, page: int = 1, size: int = 20,
                 after: int | None = None):
    """Continue reading the signed interval; paging never re-derives the list.

    Pass ``after`` (the previous boundary's ``after_key``) to continue strictly
    after the last snapshot key already handled. The signed window never moves,
    so a confirmation racing with the read cannot duplicate an entry across
    pages or hide one behind the cursor.
    """
    if page < 1 or not 1 <= size <= 200:
        raise HTTPException(422, "分页参数超出范围")
    with database() as conn:
        now = time.time()
        snapshot = load_snapshot(conn, voucher)
        return read_from_snapshot(conn, voucher, page, size, after, now,
                                  snapshot["node"])


@router.get("/backlog/query/{voucher}/trace/{seq}")
def trace_backlog(voucher: str, seq: int):
    """Explain why a sequence is in the signed list, even if it closed late."""
    with database() as conn:
        now = time.time()
        snapshot = load_snapshot(conn, voucher)
        entry = next((item for item in snapshot["items"] if item["seq"] == seq), None)
        if entry is None:
            raise HTTPException(404, f"编号 {seq} 不在该凭证的区间内")
        current = item_status(conn, snapshot["node"], seq)
        events = [
            dict(kind=row["kind"], at=row["at"],
                 detail=json.loads(row["detail"]) if row["detail"] else None)
            for row in conn.execute(
                "SELECT kind, at, detail FROM dispatch_events "
                "WHERE seq=? AND node=? ORDER BY id", (seq, snapshot["node"])
            )
        ]
        approval = conn.execute(
            "SELECT * FROM replay_approvals WHERE node=? AND seq=?",
            (snapshot["node"], seq),
        ).fetchone()
        closed_at = item_closed_at(conn, snapshot["node"], seq)
        signed_state = entry["state"]
        signature = snapshot["created"]
        explanation = (
            f"凭证签发时（{signed_state}）已扫描并冻结该编号，签发于 {signature:.3f}"
            + (f"，回执到达于 {closed_at:.3f}" if closed_at is not None else "，回执尚未到达")
            + "；凭证只保留编号与冻结时的状态，不随台账移动，所以翻页仍在原凭证内"
        )
        return dict(
            voucher=voucher,
            node=snapshot["node"],
            seq=seq,
            reference=entry["reference"],
            in_snapshot=True,
            snapshot_state=entry["state"],
            current_state=current["state"],
            snapshot_created=snapshot["created"],
            closed_at=closed_at,
            why_in_old_list=explanation,
            events=events,
            replay=dict(id=approval["id"], voucher=approval["voucher"],
                        state=approval["state"]) if approval else None,
        )


@router.post("/replay/approvals")
def approve_replay(item: ReplayApprovalRequest):
    """Approve a replay only for signed open entries inside the voucher interval."""
    with database() as conn:
        now = time.time()
        snapshot = load_snapshot(conn, item.voucher)
        entry = next((entry for entry in snapshot["items"] if entry["seq"] == item.sequence), None)
        if entry is None:
            closed = conn.execute(
                "SELECT done FROM deliveries WHERE node=? AND seq=?",
                (snapshot["node"], item.sequence),
            ).fetchone()
            if closed is not None and closed["done"]:
                raise HTTPException(409, "该编号已有回执，已经结项，不能核准重放")
            raise HTTPException(404, "该编号不在凭证的待补区间内，不能核准重放")
        current = item_status(conn, snapshot["node"], item.sequence)
        closed_at = item_closed_at(conn, snapshot["node"], item.sequence)
        if current["state"] == RECEIPTED:
            message = "该编号已有回执，已经结项，不能核准重放"
            if closed_at is not None and closed_at < snapshot["created"]:
                message += "（结项早于凭证签发，签发时本就未列入待补区间）"
            raise HTTPException(409, message)
        if current["state"] == RUNNING:
            raise HTTPException(409, "该编号正在执行原投递，等租约结果后再核准重放")
        if current["delivery_id"] is None:
            raise HTTPException(409, "该编号没有可补发的原投递，不能核准重放")
        # 同一编号只核准一次：新凭证不能拿旧凭证已确认的编号重复获批。
        previous = conn.execute(
            "SELECT * FROM replay_approvals WHERE node=? AND seq=?",
            (snapshot["node"], item.sequence),
        ).fetchone()
        if previous is not None:
            raise HTTPException(409, "该编号已核准过重放，不能重复派发")
        existing = conn.execute(
            "SELECT * FROM replay_approvals WHERE voucher=? AND seq=?",
            (item.voucher, item.sequence),
        ).fetchone()
        if existing is not None:
            raise HTTPException(409, "该编号已在本凭证下核准过重放")
        conn.execute(
            "INSERT INTO replay_approvals(voucher,node,seq,state,reason,delivery_id,at) "
            "VALUES (?,?,?,?,?,?,?)",
            (item.voucher, snapshot["node"], item.sequence, "已确认", item.reason,
             current["delivery_id"], now),
        )
        row = conn.execute(
            "SELECT * FROM replay_approvals WHERE voucher=? AND seq=?",
            (item.voucher, item.sequence),
        ).fetchone()
        log_event(conn, kind="核准重放", node=snapshot["node"], seq=item.sequence,
                  delivery_id=current["delivery_id"],
                  detail={"voucher": item.voucher, "reason": item.reason,
                          "closed_at_snapshot": closed_at})
        return dict(id=row["id"], voucher=row["voucher"], node=row["node"],
                    sequence=row["seq"], reference=current["reference"],
                    state=row["state"], reason=row["reason"],
                    snapshot_state=entry["state"], current_state=current["state"],
                    target_state="待领取", redispatch_allowed=True,
                    closed_at=closed_at, approved_at=row["at"])


@router.get("/replay/approvals")
def list_replay_approvals(voucher: str | None = None, node: str | None = None):
    with database() as conn:
        rows = conn.execute(
            "SELECT * FROM replay_approvals WHERE (voucher=? OR ? IS NULL) "
            "AND (node=? OR ? IS NULL) ORDER BY id",
            (voucher, voucher, node, node),
        ).fetchall()
        return [
            dict(id=row["id"], voucher=row["voucher"], node=row["node"],
                 sequence=row["seq"], state=row["state"], reason=row["reason"],
                 delivery_id=row["delivery_id"], approved_at=row["at"],
                 current_state=classify(conn.execute(
                     "SELECT * FROM deliveries WHERE node=? AND seq=?",
                     (row["node"], row["seq"])).fetchone()),
                 redispatch_allowed=node_delivery_open(conn, row["node"], row["seq"]))
            for row in rows
        ]
