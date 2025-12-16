import json
import asyncio
from datetime import datetime
from typing import Dict, List, Optional

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

app = FastAPI(title="AirBot Server v3")

# CORS: 편의상 전체 허용
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# ==================================================
# =============== 실시간 카메라 관련 ===============
# ==================================================

latest_frame: Optional[str] = None        # 로봇에서 받은 최신 Base64 영상 프레임
camera_clients: List[WebSocket] = []      # UI에서 영상 시청하는 WebSocket 목록


async def broadcast_frame(frame_b64: str):
    """UI로 연결된 모든 클라이언트에게 최신 프레임 방송"""
    dead = []
    for ws in camera_clients:
        try:
            await ws.send_text(frame_b64)
        except Exception:
            dead.append(ws)

    # 죽은 소켓 제거
    for ws in dead:
        if ws in camera_clients:
            camera_clients.remove(ws)


# ==================================================
# ================== 데이터 모델 ==================
# ==================================================

class SensorMapping(BaseModel):
    sensor_id: str
    world_x: float
    world_y: float


class SensorData(BaseModel):
    bms: Optional[float] = None
    dust: Optional[float] = None
    voc: Optional[float] = None
    sgp40: Optional[float] = None
    temperature: Optional[float] = None
    humidity: Optional[float] = None


class SensorState(BaseModel):
    sensor_id: str
    room_id: Optional[str] = None
    world_x: Optional[float] = None
    world_y: Optional[float] = None
    last_data: Optional[SensorData] = None
    air_quality_score: Optional[float] = None
    threshold: Optional[float] = None
    exceed: Optional[float] = None
    last_updated: Optional[datetime] = None


# ==================================================
# ================== 저장소 ========================
# ==================================================

SENSOR_MAPPINGS: Dict[str, SensorMapping] = {}
SENSOR_STATES: Dict[str, SensorState] = {}
SENSOR_THRESHOLDS: Dict[str, float] = {}
SENSOR_CONNECTIONS: Dict[str, WebSocket] = {}
robot_connections: List[WebSocket] = []

DEFAULT_THRESHOLD = 25.0

# ==================================================
# =============== 목적지 변환 함수 =================
# ==================================================

def room_to_target(room_id: str) -> int:
    if not room_id:
        return 0
    rid = room_id.lower()
    if rid in ["room1", "1", "room_1"]:
        return 1
    if rid in ["room2", "2", "room_2"]:
        return 2
    return 0


# ==================================================
# ================= 점수 계산 유틸 =================
# ==================================================

def coerce_float(value) -> Optional[float]:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def score_pm25(pm25: float | None) -> float:
    if pm25 is None:
        return 0.0
    if pm25 <= 15:
        return 0.0
    if pm25 <= 35:
        return 25.0 * (pm25 - 15.0) / 20.0
    if pm25 <= 75:
        return 25.0 + 50.0 * (pm25 - 35.0) / 40.0
    extra = 25.0 * (pm25 - 75.0) / 75.0
    return min(75.0 + extra, 100.0)


def score_voc_index(voc_index: float | None) -> float:
    if voc_index is None:
        return 0.0
    if voc_index <= 100:
        return 0.0
    if voc_index <= 200:
        return 25.0 * (voc_index - 100.0) / 100.0
    if voc_index <= 300:
        return 25.0 + 50.0 * (voc_index - 200.0) / 100.0
    extra = 25.0 * (voc_index - 300.0) / 200.0
    return min(75.0 + extra, 100.0)


def compute_air_quality(pm25: float | None, voc_index: float | None) -> float:
    return max(score_pm25(pm25), score_voc_index(voc_index))


# ==================================================
# ================= 로봇 알림 ======================
# ==================================================

async def notify_robots(event: dict):
    dead = []
    for ws in robot_connections:
        try:
            await ws.send_text(json.dumps(event))
        except Exception:
            dead.append(ws)

    for ws in dead:
        if ws in robot_connections:
            robot_connections.remove(ws)


# ==================================================
# ================= 상태 출력 ======================
# ==================================================

def print_status():
    print("\n============= SENSOR STATUS =============")
    for sid, st in SENSOR_STATES.items():
        last = st.last_data
        if last:
            print(f"- {sid} ({st.room_id}) PM={last.bms or last.dust}, VOC={last.voc or last.sgp40}, Score={st.air_quality_score}, EX={st.exceed}")
        else:
            print(f"- {sid} ({st.room_id}) 데이터 없음")
    print("========================================\n")


# ==================================================
# ================= REST API =======================
# ==================================================

@app.post("/api/sensor-mapping")
def save_sensor_mapping(mapping: SensorMapping):
    SENSOR_MAPPINGS[mapping.sensor_id] = mapping
    state = SENSOR_STATES.get(mapping.sensor_id)
    if state:
        state.world_x = mapping.world_x
        state.world_y = mapping.world_y
    return {"ok": True, "data": mapping}


@app.get("/api/sensor-mapping")
def list_sensor_mappings():
    return {"ok": True, "mappings": list(SENSOR_MAPPINGS.values())}


class ThresholdUpdate(BaseModel):
    sensor_id: str
    threshold: float


@app.post("/api/sensor-threshold")
async def update_sensor_threshold(payload: ThresholdUpdate):
    SENSOR_THRESHOLDS[payload.sensor_id] = payload.threshold

    ws = SENSOR_CONNECTIONS.get(payload.sensor_id)
    if ws:
        await ws.send_text(json.dumps({"type": "threshold_update", "threshold": payload.threshold}))

    state = SENSOR_STATES.get(payload.sensor_id)
    if state:
        state.threshold = payload.threshold

    return {"ok": True}


@app.get("/api/sensor-threshold")
def get_sensor_thresholds():
    return {"ok": True, "thresholds": SENSOR_THRESHOLDS}


@app.get("/api/sensors")
def get_sensor_states():
    return {"ok": True, "sensors": list(SENSOR_STATES.values())}


# ==================================================
# =============== 로봇 WebSocket ===================
# ==================================================

@app.websocket("/ws/robot")
async def robot_ws(websocket: WebSocket):
    """
    로봇(라즈베리파이)이 명령을 받기 위해 접속하는 소켓.
    notify_robots()가 보내는 JSON 이벤트를 여기서 받게 됨.
    """
    await websocket.accept()
    robot_connections.append(websocket)

    try:
        while True:
            msg = await websocket.receive_text()
            print("[Robot] says:", msg)
    except WebSocketDisconnect:
        pass
    finally:
        if websocket in robot_connections:
            robot_connections.remove(websocket)


# ==================================================
# =============== 수동 컨트롤 (키보드용) ============
# ==================================================

@app.websocket("/ws/control")
async def control_ws(websocket: WebSocket):
    """
    (선택) 키보드로 테스트할 때 쓰는 엔드포인트.
    클라이언트에서 'w','a','s','d',' ','y','n' 등을 보내면
    로봇에게 {"type":"manual","cmd": ...} JSON으로 브로드캐스트.
    """
    await websocket.accept()

    keymap = {"w": "w", "s": "s", "a": "a", "d": "d", " ": " ", "y": "y", "n": "n"}

    try:
        while True:
            key = await websocket.receive_text()
            if not key:
                continue
            key = key.lower()[0]

            if key == "q":
                break

            cmd = keymap.get(key)
            if cmd:
                await notify_robots({"type": "manual", "cmd": cmd})
    except WebSocketDisconnect:
        pass


# ==================================================
# =============== 수동 컨트롤 (UI용) ================
# ==================================================

@app.websocket("/ws/drive")
async def drive_ws(websocket: WebSocket):
    """
    UI에서 접속하는 수동 주행 WebSocket.
    버튼 클릭 시 'w','a','s','d',' ','y','n' 같은 단일 문자 전송 →
    로봇에게 {"type":"manual","cmd": ...} JSON 이벤트로 재전달.
    """
    await websocket.accept()
    print("[DRIVE] UI connected.")

    try:
        while True:
            msg = await websocket.receive_text()
            if not msg:
                continue

            # UI 쪽에서 단일 문자만 보내도록 설계
            cmd = msg[0]
            if cmd not in ("w", "a", "s", "d", " ", "y", "n"):
                print("[DRIVE] invalid cmd from UI:", repr(cmd))
                continue

            print(f"[DRIVE] cmd from UI: {repr(cmd)}")
            await notify_robots({"type": "manual", "cmd": cmd})

    except WebSocketDisconnect:
        print("[DRIVE] UI disconnected.")


# ==================================================
# ============= 카메라 업로드 WebSocket =============
# ==================================================

@app.websocket("/ws/camera-upload")
async def camera_upload_ws(websocket: WebSocket):
    """
    로봇이 카메라 프레임(Base64 JPEG)을 업로드하는 WebSocket.
    들어온 프레임은 latest_frame에 저장하고,
    /ws/camera로 접속한 모든 UI 클라이언트에게 broadcast.
    """
    global latest_frame
    await websocket.accept()
    print("[CAMERA] Robot camera connected.")

    try:
        while True:
            frame_b64 = await websocket.receive_text()
            latest_frame = frame_b64

            # UI에게 방송
            await broadcast_frame(latest_frame)

    except WebSocketDisconnect:
        print("[CAMERA] Robot camera disconnected.")


# ==================================================
# ================ UI 카메라 보기 ==================
# ==================================================

@app.websocket("/ws/camera")
async def camera_viewer_ws(websocket: WebSocket):
    """
    UI에서 보는 카메라 WebSocket.
    /ws/camera-upload로부터 들어오는 latest_frame을
    broadcast_frame()으로 받아서 전달.
    """
    await websocket.accept()
    camera_clients.append(websocket)

    # 최신 프레임 즉시 전달
    if latest_frame:
        await websocket.send_text(latest_frame)

    try:
        while True:
            # 간단 heartbeat (필요 없으면 생략 가능)
            await websocket.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        if websocket in camera_clients:
            camera_clients.remove(websocket)

# ==================================================
# =============== 센서 WebSocket ===================
# ==================================================

@app.websocket("/ws/{room_id}")
async def sensor_ws(room_id: str, websocket: WebSocket):
    await websocket.accept()
    fallback_id = room_id.upper()
    current_sensor_id = None

    try:
        while True:
            msg_text = await websocket.receive_text()
            msg = json.loads(msg_text)

            device_id = msg.get("device_id") or fallback_id
            data_dict = msg.get("data", {})

            sensor_id = str(device_id)
            current_sensor_id = sensor_id
            SENSOR_CONNECTIONS[sensor_id] = websocket

            sensor_data = SensorData(
                bms=coerce_float(data_dict.get("bms")),
                dust=coerce_float(data_dict.get("dust")),
                voc=coerce_float(data_dict.get("voc")),
                sgp40=coerce_float(data_dict.get("sgp40")),
                temperature=coerce_float(data_dict.get("temperature")),
                humidity=coerce_float(data_dict.get("humidity")),
            )

            threshold = coerce_float(msg.get("threshold")) or SENSOR_THRESHOLDS.get(sensor_id, DEFAULT_THRESHOLD)

            pm_val = sensor_data.bms or sensor_data.dust
            voc_val = sensor_data.voc or sensor_data.sgp40
            air_score = compute_air_quality(pm_val, voc_val)

            exceed = max(0.0, air_score - threshold)

            state = SENSOR_STATES.get(sensor_id)
            if not state:
                state = SensorState(sensor_id=sensor_id)
                SENSOR_STATES[sensor_id] = state

            state.room_id = room_id
            state.last_data = sensor_data
            state.air_quality_score = air_score
            state.threshold = threshold
            state.exceed = exceed
            state.last_updated = datetime.utcnow()

            mapping = SENSOR_MAPPINGS.get(sensor_id)
            if mapping:
                state.world_x = mapping.world_x
                state.world_y = mapping.world_y

            print_status()

            # 최악의 방 찾기
            worst = max(SENSOR_STATES.values(), key=lambda s: s.exceed or 0)

            if worst.exceed > 0:
                await notify_robots({
                    "type": "alert",
                    "target": room_to_target(worst.room_id)
                })

    except WebSocketDisconnect:
        pass
    finally:
        if current_sensor_id and SENSOR_CONNECTIONS.get(current_sensor_id) == websocket:
            del SENSOR_CONNECTIONS[current_sensor_id]


