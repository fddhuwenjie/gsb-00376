import asyncio
import json
import logging

logging.basicConfig(level=logging.DEBUG)

async def test_ws_detailed():
    uri = "ws://127.0.0.1:8000/ws/test123"
    
    import websockets
    
    try:
        print("Connecting...")
        async with websockets.connect(uri) as websocket:
            print("Connected!")
            
            hello_msg = {
                "type": "hello",
                "siteId": "test-site-2",
                "userName": "Test User 2",
                "docId": "test123"
            }
            
            print(f"Sending: {json.dumps(hello_msg)}")
            await websocket.send(json.dumps(hello_msg))
            print("Message sent, waiting for response...")
            
            try:
                while True:
                    response = await asyncio.wait_for(websocket.recv(), timeout=10.0)
                    print(f"Received: {response}")
            except asyncio.TimeoutError:
                print("Timeout - no response received")
                
    except Exception as e:
        print(f"Error: {type(e).__name__}: {e}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    asyncio.run(test_ws_detailed())
