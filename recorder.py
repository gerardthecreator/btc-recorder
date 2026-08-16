#!/usr/bin/env python3
import asyncio, aiohttp, os, time, json, base64
from collections import deque
from datetime import datetime
import sys

try:
    import firebase_admin
    from firebase_admin import credentials, firestore
    creds_b64 = os.environ.get('FIREBASE_CREDENTIALS')
    if creds_b64:
        creds_json = base64.b64decode(creds_b64).decode('utf-8')
        cred = credentials.Certificate(json.loads(creds_json))
        firebase_admin.initialize_app(cred)
        db = firestore.client()
        print("✅ Firebase conectado")
        FIREBASE = True
    else:
        FIREBASE = False
        db = None
except:
    FIREBASE = False
    db = None

SYMBOL = 'BTCUSDT'
BATCH = 5

class Recorder:
    def __init__(self):
        self.ws_url = f'wss://stream.binance.com:9443/ws/{SYMBOL.lower()}@trade'
        self.price = 0
        self.last = 0
        self.second = 0
        self.buy = 0
        self.sell = 0
        self.total_buy = 0
        self.total_sell = 0
        self.count = 0
        self.running = True
        self.buffer = []
        print("🚀 BTC Recorder iniciado")
        print(f"🔥 Firebase: {'ACTIVADO' if FIREBASE else 'DESACTIVADO'}")

    async def handle(self, data):
        try:
            p = float(data['p'])
            q = float(data['q'])
            is_buyer = data['m']
            self.price = p
            vol = p * q
            now = int(time.time())
            
            if now != self.second and self.second != 0:
                await self.finish()
            
            if self.second == 0 or now != self.second:
                self.second = now
                self.buy = 0
                self.sell = 0
            
            if is_buyer:
                self.sell += vol
                self.total_sell += vol
            else:
                self.buy += vol
                self.total_buy += vol
            self.count += 1
        except Exception as e:
            print(f"⚠️ Error: {e}")

    async def finish(self):
        if self.second == 0: return
        record = {
            'timestamp': datetime.fromtimestamp(self.second).isoformat(),
            'price': round(self.price, 2),
            'buy_vol_usd': round(self.buy, 2),
            'sell_vol_usd': round(self.sell, 2),
            'delta_usd': round(self.buy - self.sell, 2),
            'ratio': round(self.buy / self.sell, 4) if self.sell > 0 else 0,
            'trade_count': self.count
        }
        self.buffer.append(record)
        if FIREBASE and db and len(self.buffer) >= BATCH:
            try:
                batch = db.batch()
                for r in self.buffer:
                    batch.set(db.collection('btc_records').document(), r)
                await asyncio.get_event_loop().run_in_executor(None, batch.commit)
                print(f"🔥 {len(self.buffer)} registros enviados")
                self.buffer = []
            except Exception as e:
                print(f"⚠️ Firebase: {e}")
        self.count = 0
        self.second = 0

    async def connect(self):
        print("🔌 Conectando a Binance...")
        while self.running:
            try:
                async with aiohttp.ClientSession() as session:
                    async with session.ws_connect(self.ws_url) as ws:
                        print("✅ Conectado")
                        async for msg in ws:
                            if not self.running: break
                            if msg.type == aiohttp.WSMsgType.TEXT:
                                await self.handle(msg.json())
            except Exception as e:
                print(f"⚠️ Error: {e}. Reconectando...")
                await asyncio.sleep(5)

    async def run(self):
        try:
            await self.connect()
        finally:
            if self.second != 0: await self.finish()
            if FIREBASE and db and self.buffer:
                try:
                    batch = db.batch()
                    for r in self.buffer:
                        batch.set(db.collection('btc_records').document(), r)
                    await asyncio.get_event_loop().run_in_executor(None, batch.commit)
                except: pass
            print("✅ Finalizado")

if __name__ == '__main__':
    r = Recorder()
    try:
        asyncio.run(r.run())
    except KeyboardInterrupt:
        print("\n⏹️ Detenido")
