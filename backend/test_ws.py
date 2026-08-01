import asyncio
import websockets
import json

async def test_ws():
    uri = "ws://127.0.0.1:8000/ws/test123"
    try:
        async with websockets.connect(uri) as websocket:
            print("Connected!")
            
            hello_msg = {
                "type": "hello",
                "siteId": "test-site",
                "userName": "Test User",
                "docId": "test123"
            }
            await websocket.send(json.dumps(hello_msg))
            print("Sent hello message")
            
            response = await asyncio.wait_for(websocket.recv(), timeout=10.0)
            print(f"Received: {response}")
            
            op_msg = {
                "type": "op",
                "siteId": "test-site",
                "docId": "test123",
                "clock": 1,
                "opType": "insert",
                "nodeId": "test-site:1",
                "char": "H",
                "visible": True,
                "leftId": None,
                "rightId": None,
                "position": 0
            }
            await websocket.send(json.dumps(op_msg))
            print("Sent operation")
            
            await asyncio.sleep(1)
            print("Test completed successfully!")
            
    except Exception as e:
        print(f"Error: {type(e).__name__}: {e}")

if __name__ == "__main__":
    asyncio.run(test_ws())
