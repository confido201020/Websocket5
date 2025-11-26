import asyncio
import websockets
import json
import random
import time
import logging
import math
import os

# Set up logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger('websockets')

# --- CONFIGURATION ---
PORT = int(os.environ.get("PORT", 8080))  # Use Render-assigned port if available
logger.info(f"[SERVER] Starting on port {PORT}...")

# --- STATE MANAGEMENT ---
CLIENTS = {
    'users': {},
    'admins': set()
}

CURRENT_ROUND = {
    'roundId': 0,
    'isActive': False,
    'crashPoint': 2.0,
    'startTime': None,
    'manualCrashOverride': None
}

TICK_TASK = None

# --- CORE FUNCTIONS ---
async def broadcast(data, exclude_ws=None):
    message = json.dumps(data)
    for admin_ws in set(CLIENTS['admins']):
        if admin_ws.open and admin_ws != exclude_ws:
            await admin_ws.send(message)
    for user_ws in set(CLIENTS['users'].values()):
        if user_ws.open and user_ws != exclude_ws:
            await user_ws.send(message)

async def game_tick():
    global CURRENT_ROUND
    while CURRENT_ROUND['isActive']:
        elapsed = (time.time() - CURRENT_ROUND['startTime'])
        current_m = math.exp(elapsed / 5) 

        if current_m >= CURRENT_ROUND['crashPoint']:
            logger.info(f"[ROUND] Auto-crash triggered at {current_m:.2f}x")
            await end_round(CURRENT_ROUND['crashPoint'])
            return

        multiplier = float(f"{current_m:.2f}")
        for admin_ws in set(CLIENTS['admins']):
            if admin_ws.open:
                await admin_ws.send(json.dumps({'type': 'gameTick', 'multiplier': multiplier}))

        await asyncio.sleep(0.5)

async def start_new_round():
    global CURRENT_ROUND, TICK_TASK

    CURRENT_ROUND['roundId'] += 1
    CURRENT_ROUND['isActive'] = True
    CURRENT_ROUND['startTime'] = time.time()

    if CURRENT_ROUND['manualCrashOverride']:
        CURRENT_ROUND['crashPoint'] = CURRENT_ROUND['manualCrashOverride']
        CURRENT_ROUND['manualCrashOverride'] = None
    else:
        CURRENT_ROUND['crashPoint'] = round(random.uniform(1.0, 10.0), 2)

    logger.info(f"\n[ROUND] New Round {CURRENT_ROUND['roundId']} started. Crash Point: {CURRENT_ROUND['crashPoint']}x")

    await broadcast({
        'type': 'roundStart',
        'roundId': CURRENT_ROUND['roundId'],
        'crashPoint': CURRENT_ROUND['crashPoint']
    })

    if TICK_TASK and not TICK_TASK.done():
        TICK_TASK.cancel()
    TICK_TASK = asyncio.create_task(game_tick())

async def end_round(final_multiplier):
    global CURRENT_ROUND, TICK_TASK

    if not CURRENT_ROUND['isActive']: return

    CURRENT_ROUND['isActive'] = False

    if TICK_TASK and not TICK_TASK.done():
        TICK_TASK.cancel()

    await broadcast({
        'type': 'roundEnd',
        'roundId': CURRENT_ROUND['roundId'],
        'multiplier': float(f"{final_multiplier:.2f}")
    })

    logger.info(f"[ROUND] Ended at {final_multiplier:.2f}x. Next round in 5s...")
    asyncio.create_task(asyncio.sleep(5, start_new_round()))

async def handler(websocket, path):
    client_type = 'unknown'
    username = None

    try:
        async for message in websocket:
            data = json.loads(message)

            if data['type'] == 'adminConnect':
                client_type = 'admin'
                CLIENTS['admins'].add(websocket)
                logger.info("[AUTH] Admin connected.")
                if not CURRENT_ROUND['isActive']:
                    await start_new_round()

            elif data['type'] == 'joinGame':
                client_type = 'user'
                username = data['username']
                CLIENTS['users'][username] = websocket
                logger.info(f"[AUTH] User '{username}' joined.")

            elif client_type == 'admin':
                if data['type'] == 'setCrashPoint':
                    CURRENT_ROUND['manualCrashOverride'] = data['multiplier']
                    logger.info(f"[ADMIN] Set NEXT crash point to {data['multiplier']}x")

                elif data['type'] == 'adminCrash' and CURRENT_ROUND['isActive']:
                    logger.info(f"[ADMIN] FORCED crash at {data['multiplier']:.2f}x.")
                    await end_round(data['multiplier'])

                elif data['type'] == 'adminPaymentAction':
                    logger.info(f"[ADMIN] {data['action'].upper()} {data['transactionType']} for {data['username']}.")
                    mock_new_balance = 1000.00 if data['transactionType'] == 'deposit' else 500.00
                    target_ws = CLIENTS['users'].get(data['username'])
                    if target_ws and target_ws.open:
                        await target_ws.send(json.dumps({
                            'type': 'adminBalanceUpdate',
                            'username': data['username'],
                            'newBalance': mock_new_balance
                        }))

            elif client_type == 'user':
                if data['type'] in ['newBet', 'cashout', 'paymentRequest']:
                    await broadcast(data, websocket)
                    logger.info(f"[GAME] User {username}: {data['type']}")

                elif data['type'] == 'leaveGame':
                    if username in CLIENTS['users']:
                        del CLIENTS['users'][username]
                        logger.info(f"[AUTH] User '{username}' left game.")

    except websockets.ConnectionClosedOK:
        pass
    except Exception as e:
        logger.error(f"[ERROR] Handler exception: {e}")

    finally:
        if client_type == 'admin':
            if websocket in CLIENTS['admins']:
                CLIENTS['admins'].remove(websocket)
                logger.info("[CONN] Admin disconnected.")
        elif client_type == 'user' and username in CLIENTS['users']:
            del CLIENTS['users'][username]
            logger.info(f"[CONN] User '{username}' disconnected.")

async def main():
    async with websockets.serve(handler, "0.0.0.0", PORT):
        logger.info("[SERVER] Server started. Press Ctrl+C to stop.")
        await asyncio.Future()  # Keep running

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("[SERVER] Server shut down gracefully.")