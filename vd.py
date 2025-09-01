import os
import json
import asyncio
from datetime import datetime, date
from contextlib import asynccontextmanager
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from redis.asyncio import Redis
from pymongo import MongoClient, DESCENDING
from dateutil import parser

# Configuration
MONGO_URI = "mongodb://localhost:27017/"
DB_NAME = "vwapcheck"
REDIS_URI = "redis://localhost:6379/1"

# Ask user for session date in terminal
session_date_input = input("Enter the session date (YYYY-MM-DD): ")
try:
    session_date = datetime.strptime(session_date_input, "%Y-%m-%d").date()
    print(f"Using session date: {session_date}")
except ValueError:
    print("Invalid date format. Using today's date.")
    session_date = date.today()

async def initialize_historical_data(session_date):
    """Initialize Redis with historical data at startup"""
    mongo = MongoDBManager()
    redis = Redis.from_url(REDIS_URI)
    stocks = [
        col.split('_')[-1].upper()
        for col in mongo.db.list_collection_names()
        if '5min_candles_' in col
    ]
    for stock in stocks:
        try:
            candles = mongo.get_all_candles_for_session(stock, session_date)
            if not candles:
                print(f"No candles found for {stock} on {session_date}")
                continue
            buy_history, sell_history = [], []
            buy_peak, sell_peak = 0, 0
            for candle in candles:
                candle['datetime'] = parse_datetime(candle['datetime'])
                is_buy = candle['close'] > candle['open']
                is_sell = candle['close'] < candle['open']
                volume = candle['volume']
                if is_buy:
                    buy_history.append(volume)
                    buy_peak = max(buy_peak, volume)
                elif is_sell:
                    sell_history.append(volume)
                    sell_peak = max(sell_peak, volume)
            buy_history = buy_history[-3:] if buy_history else []
            sell_history = sell_history[-3:] if sell_history else []
            latest_candle = candles[-1]
            await redis.hset(
                f"stock:{stock}",
                mapping={
                    "price": str(latest_candle['close']),
                    "time": latest_candle['datetime'].strftime('%H:%M'),
                    "open": str(latest_candle['open']),
                    "high": str(latest_candle['high']),
                    "low": str(latest_candle['low']),
                    "close": str(latest_candle['close']),
                    "buy_volume_history": json.dumps(buy_history),
                    "sell_volume_history": json.dumps(sell_history),
                    "buy_peak_volume": str(buy_peak),
                    "sell_peak_volume": str(sell_peak),
                    "buy_psd_decreasing": "False",
                    "sell_psd_decreasing": "False",
                    "buy_isd_decreasing": "False",
                    "sell_isd_decreasing": "False",
                    "buy_psd_signal": "False",
                    "sell_psd_signal": "False",
                    "buy_isd_signal": "False",
                    "sell_isd_signal": "False",
                    "buy_psd_consistency": "0",
                    "sell_psd_consistency": "0",
                    "buy_isd_consistency": "0",
                    "sell_isd_consistency": "0",
                }
            )
            print(f"Initialized {stock} with historical data: {len(candles)} candles")
        except Exception as e:
            print(f"Error initializing {stock}: {str(e)}")

async def optimized_polling(session_date):
    """Optimized polling that only checks for new data"""
    mongo = MongoDBManager()
    redis = Redis.from_url(REDIS_URI)
    last_candle_times = {}
    while True:
        try:
            stocks = [
                col.split('_')[-1].upper()
                for col in mongo.db.list_collection_names()
                if '5min_candles_' in col
            ]
            for stock in stocks:
                try:
                    latest_candle = mongo.get_latest_candle(stock, session_date)
                    if not latest_candle:
                        continue
                    latest_candle_time = parse_datetime(latest_candle['datetime'])
                    if stock not in last_candle_times or latest_candle_time > last_candle_times.get(stock, datetime.min):
                        last_candle_times[stock] = latest_candle_time
                        prev_candle = mongo.get_previous_candle(stock, latest_candle_time, session_date)
                        if prev_candle:
                            await process_candle_update(stock, latest_candle, prev_candle, redis)
                except Exception as e:
                    print(f"Error processing {stock}: {str(e)}")
                    continue
            await asyncio.sleep(0.02)
        except Exception as e:
            print(f"Error in polling loop: {str(e)}")
            await asyncio.sleep(1)

async def process_candle_update(stock, current_candle, prev_candle, redis):
    try:
        current_candle['datetime'] = parse_datetime(current_candle['datetime'])
        prev_candle['datetime'] = parse_datetime(prev_candle['datetime'])
        is_buy = current_candle['close'] > current_candle['open']
        is_sell = current_candle['close'] < current_candle['open']
        current_volume = current_candle['volume']

        # --- Load data from Redis ---
        buy_history = json.loads(await redis.hget(f"stock:{stock}", "buy_volume_history") or "[]")
        sell_history = json.loads(await redis.hget(f"stock:{stock}", "sell_volume_history") or "[]")
        buy_peak = float(await redis.hget(f"stock:{stock}", "buy_peak_volume") or 0)
        sell_peak = float(await redis.hget(f"stock:{stock}", "sell_peak_volume") or 0)
        buy_psd_decreasing = (await redis.hget(f"stock:{stock}", "buy_psd_decreasing") or b"False") == b"True"
        sell_psd_decreasing = (await redis.hget(f"stock:{stock}", "sell_psd_decreasing") or b"False") == b"True"
        buy_isd_decreasing = (await redis.hget(f"stock:{stock}", "buy_isd_decreasing") or b"False") == b"True"
        sell_isd_decreasing = (await redis.hget(f"stock:{stock}", "sell_isd_decreasing") or b"False") == b"True"

        # --- Update buy side ---
        if is_buy:
            buy_history.append(current_volume)
            buy_history = buy_history[-3:]

            if current_volume > buy_peak:
                await redis.hset(f"stock:{stock}", "buy_peak_volume", str(current_volume))
                await redis.hset(f"stock:{stock}", "buy_psd_decreasing", "False")
                await redis.hset(f"stock:{stock}", "buy_isd_decreasing", "False")
                await redis.hset(f"stock:{stock}", "buy_psd_consistency", "0")
                await redis.hset(f"stock:{stock}", "buy_isd_consistency", "0")
            else:
                if len(buy_history) >= 2 and buy_history[-2] > current_volume:
                    await redis.hset(f"stock:{stock}", "buy_psd_decreasing", "True")
                    buy_psd_consistency = int(await redis.hget(f"stock:{stock}", "buy_psd_consistency") or 0) + 1
                    await redis.hset(f"stock:{stock}", "buy_psd_consistency", str(buy_psd_consistency))
                else:
                    await redis.hset(f"stock:{stock}", "buy_psd_decreasing", "False")

                if current_volume < buy_peak:
                    await redis.hset(f"stock:{stock}", "buy_isd_decreasing", "True")
                    buy_isd_consistency = int(await redis.hget(f"stock:{stock}", "buy_isd_consistency") or 0) + 1
                    await redis.hset(f"stock:{stock}", "buy_isd_consistency", str(buy_isd_consistency))
                else:
                    await redis.hset(f"stock:{stock}", "buy_isd_decreasing", "False")

            if buy_psd_decreasing and len(buy_history) == 3:
                vol1, vol2, vol3 = buy_history
                if (vol1 > vol2) and (vol3 > vol1) and (vol3 > vol2):
                    await redis.hset(f"stock:{stock}", "buy_psd_signal", "True")
                else:
                    await redis.hset(f"stock:{stock}", "buy_psd_signal", "False")

            if buy_isd_decreasing and len(buy_history) == 3:
                vol1, vol2, vol3 = buy_history
                if (vol1 > vol2) and (vol3 > vol1) and (vol3 > vol2):
                    await redis.hset(f"stock:{stock}", "buy_isd_signal", "True")
                else:
                    await redis.hset(f"stock:{stock}", "buy_isd_signal", "False")

            await redis.hset(f"stock:{stock}", "buy_volume_history", json.dumps(buy_history))

        # --- Update sell side ---
        elif is_sell:
            sell_history.append(current_volume)
            sell_history = sell_history[-3:]

            if current_volume > sell_peak:
                await redis.hset(f"stock:{stock}", "sell_peak_volume", str(current_volume))
                await redis.hset(f"stock:{stock}", "sell_psd_decreasing", "False")
                await redis.hset(f"stock:{stock}", "sell_isd_decreasing", "False")
                await redis.hset(f"stock:{stock}", "sell_psd_consistency", "0")
                await redis.hset(f"stock:{stock}", "sell_isd_consistency", "0")
            else:
                if len(sell_history) >= 2 and sell_history[-2] > current_volume:
                    await redis.hset(f"stock:{stock}", "sell_psd_decreasing", "True")
                    sell_psd_consistency = int(await redis.hget(f"stock:{stock}", "sell_psd_consistency") or 0) + 1
                    await redis.hset(f"stock:{stock}", "sell_psd_consistency", str(sell_psd_consistency))
                else:
                    await redis.hset(f"stock:{stock}", "sell_psd_decreasing", "False")

                if current_volume < sell_peak:
                    await redis.hset(f"stock:{stock}", "sell_isd_decreasing", "True")
                    sell_isd_consistency = int(await redis.hget(f"stock:{stock}", "sell_isd_consistency") or 0) + 1
                    await redis.hset(f"stock:{stock}", "sell_isd_consistency", str(sell_isd_consistency))
                else:
                    await redis.hset(f"stock:{stock}", "sell_isd_decreasing", "False")

            if sell_psd_decreasing and len(sell_history) == 3:
                vol1, vol2, vol3 = sell_history
                if (vol1 > vol2) and (vol3 > vol1) and (vol3 > vol2):
                    await redis.hset(f"stock:{stock}", "sell_psd_signal", "True")
                else:
                    await redis.hset(f"stock:{stock}", "sell_psd_signal", "False")

            if sell_isd_decreasing and len(sell_history) == 3:
                vol1, vol2, vol3 = sell_history
                if (vol1 > vol2) and (vol3 > vol1) and (vol3 > vol2):
                    await redis.hset(f"stock:{stock}", "sell_isd_signal", "True")
                else:
                    await redis.hset(f"stock:{stock}", "sell_isd_signal", "False")

            await redis.hset(f"stock:{stock}", "sell_volume_history", json.dumps(sell_history))

        # --- Update latest candle data ---
        await redis.hset(
            f"stock:{stock}",
            mapping={
                "price": str(current_candle['close']),
                "time": current_candle['datetime'].strftime('%H:%M'),
                "open": str(current_candle['open']),
                "high": str(current_candle['high']),
                "low": str(current_candle['low']),
                "close": str(current_candle['close']),
            }
        )
    except Exception as e:
        print(f"Error processing {stock}: {str(e)}")

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup
    await initialize_historical_data(session_date)
    asyncio.create_task(optimized_polling(session_date))
    yield
    # Shutdown
    redis = Redis.from_url(REDIS_URI)
    await redis.close()

app = FastAPI(lifespan=lifespan)
templates = Jinja2Templates(directory="templates")

class MongoDBManager:
    def __init__(self):
        self.client = MongoClient(MONGO_URI)
        self.db = self.client[DB_NAME]
    def get_latest_candle(self, stock_code, session_date=None):
        query = {}
        if session_date:
            session_date_str = session_date.strftime("%Y-%m-%d")
            query = {"datetime": {"$regex": f"^{session_date_str}"}}
        return self.db[f"5min_candles_{stock_code.lower()}"].find_one(query, sort=[("datetime", DESCENDING)])
    def get_previous_candle(self, stock_code, current_datetime, session_date=None):
        query = {"datetime": {"$lt": current_datetime.strftime("%Y-%m-%dT%H:%M:%S")}}
        if session_date:
            session_date_str = session_date.strftime("%Y-%m-%d")
            query["datetime"]["$regex"] = f"^{session_date_str}"
        return self.db[f"5min_candles_{stock_code.lower()}"].find_one(query, sort=[("datetime", DESCENDING)])
    def get_all_candles_for_session(self, stock_code, session_date=None):
        query = {}
        if session_date:
            session_date_str = session_date.strftime("%Y-%m-%d")
            query = {"datetime": {"$regex": f"^{session_date_str}"}}
        return list(self.db[f"5min_candles_{stock_code.lower()}"].find(query).sort("datetime", 1))

def parse_datetime(dt):
    if isinstance(dt, str):
        return parser.parse(dt)
    return dt

@app.get("/stream")
async def stream(request: Request):
    async def event_stream():
        redis = Redis.from_url(REDIS_URI)
        while True:
            keys = await redis.keys("stock:*")
            data = {}
            for key in keys:
                stock = key.decode().split(":")[1]
                stock_data = await redis.hgetall(key)
                data[stock] = {
                    k.decode(): float(v.decode()) if k.decode() in ["price", "open", "high", "low", "close", "buy_peak_volume", "sell_peak_volume"]
                    else json.loads(v.decode()) if k.decode() in ["buy_volume_history", "sell_volume_history"]
                    else v.decode() == b"True"
                    for k, v in stock_data.items()
                }
            yield f"data: {json.dumps(data)}\n\n"
            await asyncio.sleep(0.05)
    return StreamingResponse(event_stream(), media_type="text/event-stream")

@app.get("/", response_class=HTMLResponse)
async def signals_dashboard(request: Request):
    redis = Redis.from_url(REDIS_URI)
    keys = await redis.keys("stock:*")
    stocks = []
    for key in keys:
        stock = key.decode().split(":")[1]
        data = await redis.hgetall(key)
        data_dict = {}
        for k, v in data.items():
            k_decoded = k.decode()
            if k_decoded in ["price", "open", "high", "low", "close", "buy_peak_volume", "sell_peak_volume"]:
                data_dict[k_decoded] = float(v.decode())
            elif k_decoded in ["buy_volume_history", "sell_volume_history"]:
                data_dict[k_decoded] = json.loads(v.decode())
            elif k_decoded.endswith("_consistency"):
                data_dict[k_decoded] = int(v.decode())
            elif k_decoded in ["buy_psd_decreasing", "sell_psd_decreasing", "buy_isd_decreasing", "sell_isd_decreasing",
                              "buy_psd_signal", "sell_psd_signal", "buy_isd_signal", "sell_isd_signal"]:
                data_dict[k_decoded] = v.decode() == b"True"
            else:
                data_dict[k_decoded] = v.decode()
        stocks.append({"stock": stock, "data": data_dict})
    return templates.TemplateResponse(
        "signals.html",
        {"request": request, "stocks": stocks, "session_date": session_date}
    )

@app.get("/ranking", response_class=HTMLResponse)
async def ranking_dashboard(request: Request):
    redis = Redis.from_url(REDIS_URI)
    keys = await redis.keys("stock:*")
    stocks = []
    for key in keys:
        stock = key.decode().split(":")[1]
        data = await redis.hgetall(key)
        data_dict = {}
        for k, v in data.items():
            k_decoded = k.decode()
            if k_decoded in ["price", "open", "high", "low", "close", "buy_peak_volume", "sell_peak_volume"]:
                data_dict[k_decoded] = float(v.decode())
            elif k_decoded in ["buy_volume_history", "sell_volume_history"]:
                data_dict[k_decoded] = json.loads(v.decode())
            elif k_decoded.endswith("_consistency"):
                data_dict[k_decoded] = int(v.decode())
            else:
                data_dict[k_decoded] = v.decode() == b"True"
        consistency_score = (
            data_dict.get("buy_psd_consistency", 0) +
            data_dict.get("sell_psd_consistency", 0) +
            data_dict.get("buy_isd_consistency", 0) +
            data_dict.get("sell_isd_consistency", 0)
        )
        stocks.append({
            "stock": stock,
            "data": data_dict,
            "consistency_score": consistency_score
        })
    sorted_stocks = sorted(stocks, key=lambda x: x["consistency_score"], reverse=True)
    ranked_stocks = [{"rank": idx + 1, **s} for idx, s in enumerate(sorted_stocks)]
    return templates.TemplateResponse(
        "ranking.html",
        {"request": request, "stocks": ranked_stocks, "session_date": session_date}
    )

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=5001)
